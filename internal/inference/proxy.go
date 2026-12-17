package inference

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

const usagePrefix = "inference:usage:"

// Proxy serves chat completions and direct embeddings and meters usage per execution.
type Proxy struct {
	Bus        *Bus
	Limiter    QuotaLimiter
	HTTPClient *http.Client
	Models     *model.Registry
	Cache      *redis.Client
	Registry   *prometheus.Registry
}

func (p *Proxy) Handler() http.Handler {
	if p.Registry == nil {
		p.Registry = prometheus.NewRegistry()
	}
	if p.Limiter == nil && p.Cache != nil {
		p.Limiter = RedisQuotaLimiter{Client: p.Cache}
	}
	if p.HTTPClient == nil {
		p.HTTPClient = platform.Client(30 * time.Second)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/embeddings", p.embeddings)
	mux.HandleFunc("POST /v1/chat/completions", p.chat)
	mux.HandleFunc("GET /internal/executions/", p.usage)
	mux.Handle("GET /metrics", promhttp.HandlerFor(p.Registry, promhttp.HandlerOpts{}))
	return mux
}

func (p *Proxy) Ready(ctx context.Context) error {
	if p.Cache == nil {
		return nil
	}
	return p.Cache.Ping(ctx).Err()
}

func proxyError(w http.ResponseWriter, status int, code, message string) {
	platform.WriteJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}

func (p *Proxy) chat(w http.ResponseWriter, r *http.Request) {
	var req model.Request
	if err := platform.DecodeJSON(r, &req); err != nil {
		if errors.Is(err, platform.ErrBodyTooLarge) {
			platform.WriteDecodeError(w, err, err.Error())
			return
		}
		proxyError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	if req.Model == "" || len(req.Messages) == 0 {
		proxyError(w, http.StatusBadRequest, "invalid_request", "model and messages are required")
		return
	}
	if req.Stream {
		proxyError(w, http.StatusBadRequest, "invalid_request", "streaming is not supported")
		return
	}
	lane := cmp.Or(r.Header.Get("X-EvoHelix-Lane"), protocol.LaneEval)
	if lane != protocol.LaneEval && lane != protocol.LaneOnline {
		proxyError(w, http.StatusBadRequest, "invalid_lane", "X-EvoHelix-Lane must be eval or online")
		return
	}
	executionID := r.Header.Get("X-EvoHelix-Execution-ID")
	sessionKey := cmp.Or(r.Header.Get("X-EvoHelix-Session-ID"), executionID)
	if sessionKey == "" {
		sessionKey = uuid.NewString()
	}
	ctx := r.Context()
	if !p.checkBudget(w, r, executionID) {
		return
	}
	spec, ok := p.Models.Get(req.Model)
	if !ok {
		proxyError(w, http.StatusNotFound, "model_not_found", "unknown model "+req.Model)
		return
	}
	comp, err := p.Bus.SubmitSync(ctx, lane, sessionKey, req)
	if err != nil {
		status := http.StatusBadGateway
		if errors.Is(err, context.DeadlineExceeded) {
			status = http.StatusGatewayTimeout
		}
		proxyError(w, status, "inference_error", err.Error())
		return
	}
	if !p.recordUsage(w, ctx, executionID, spec, comp.Usage) {
		return
	}
	reason := comp.FinishReason
	if reason == "" {
		reason = "stop"
		if len(comp.ToolCalls) > 0 {
			reason = "tool_calls"
		}
	}
	platform.WriteJSON(w, http.StatusOK, map[string]any{
		"id": "chatcmpl-" + uuid.NewString(), "object": "chat.completion",
		"created": time.Now().Unix(), "model": comp.Model, "usage": comp.Usage,
		"choices": []map[string]any{{
			"index": 0, "finish_reason": reason,
			"message": model.Message{Role: "assistant", Content: comp.Content, ToolCalls: comp.ToolCalls},
		}},
	})
}

func (p *Proxy) usage(w http.ResponseWriter, r *http.Request) {
	executionID, ok := platform.TrimEscapedPath(r, "/internal/executions/", "/usage")
	if !ok {
		http.NotFound(w, r)
		return
	}
	usage := protocol.ExecutionUsage{ExecutionID: executionID}
	if p.Cache != nil {
		fields, err := p.Cache.HGetAll(r.Context(), usagePrefix+executionID).Result()
		if err != nil {
			proxyError(w, http.StatusBadGateway, "usage_error", err.Error())
			return
		}
		for name, dst := range map[string]*int64{
			"prompt_tokens": &usage.PromptTokens, "completion_tokens": &usage.CompletionTokens,
			"total_tokens": &usage.TotalTokens, "cost_micros": &usage.CostMicros, "llm_turns": &usage.LLMTurns,
		} {
			if raw, ok := fields[name]; ok {
				*dst, err = strconv.ParseInt(raw, 10, 64)
				if err != nil {
					proxyError(w, http.StatusBadGateway, "usage_error", err.Error())
					return
				}
			}
		}
	}
	platform.WriteJSON(w, http.StatusOK, usage)
}

func (p *Proxy) checkBudget(w http.ResponseWriter, r *http.Request, executionID string) bool {
	ctx := r.Context()
	meter := executionID != "" && p.Cache != nil
	key := usagePrefix + executionID
	if raw := r.Header.Get("X-EvoHelix-Max-Cost-Micros"); raw != "" {
		maxCost, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || maxCost <= 0 {
			proxyError(w, http.StatusBadRequest, "invalid_budget", "X-EvoHelix-Max-Cost-Micros must be a positive integer")
			return false
		}
		if meter {
			current, err := p.Cache.HGet(ctx, key, "cost_micros").Int64()
			if err != nil && !errors.Is(err, redis.Nil) {
				proxyError(w, http.StatusBadGateway, "usage_error", err.Error())
				return false
			}
			if current >= maxCost {
				proxyError(w, http.StatusTooManyRequests, "budget_exceeded", "execution budget exhausted")
				return false
			}
		}
	}
	return true
}

func (p *Proxy) recordUsage(w http.ResponseWriter, ctx context.Context, executionID string, spec model.Spec, usage model.Usage) bool {
	if executionID != "" && p.Cache != nil {
		key := usagePrefix + executionID
		pipe := p.Cache.Pipeline()
		pipe.HIncrBy(ctx, key, "prompt_tokens", int64(usage.PromptTokens))
		pipe.HIncrBy(ctx, key, "completion_tokens", int64(usage.CompletionTokens))
		pipe.HIncrBy(ctx, key, "total_tokens", int64(usage.TotalTokens))
		pipe.HIncrBy(ctx, key, "cost_micros", spec.CostMicros(usage))
		pipe.HIncrBy(ctx, key, "llm_turns", 1)
		pipe.Expire(ctx, key, 24*time.Hour)
		if _, err := pipe.Exec(ctx); err != nil {
			proxyError(w, http.StatusBadGateway, "usage_error", err.Error())
			return false
		}
	}
	return true
}

const maxEmbeddingQuotaWait = 5 * time.Second

func rateLimited(w http.ResponseWriter, wait time.Duration, message string) {
	if wait > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(int((wait-1)/time.Second)+1))
	}
	proxyError(w, 429, "rate_limit", message)
}

func (p *Proxy) reserveEmbedding(w http.ResponseWriter, ctx context.Context, spec model.Spec, tokens int) bool {
	until := time.Now().Add(maxEmbeddingQuotaWait)
	for attempt := 0; p.Limiter != nil; attempt++ {
		wait, err := p.Limiter.Reserve(ctx, spec.Provider, spec.ID, spec.Limits(), tokens)
		if err != nil {
			proxyError(w, 502, "quota_error", err.Error())
			return false
		}
		if wait <= 0 {
			return true
		}
		deadline, ok := ctx.Deadline()
		if attempt >= 3 || wait > time.Until(until) || (ok && wait >= time.Until(deadline)) {
			rateLimited(w, wait, "model RPM or TPM exhausted")
			return false
		}
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				proxyError(w, 504, "inference_error", ctx.Err().Error())
			}
			return false
		case <-time.After(wait):
		}
	}
	return true
}

func (p *Proxy) embeddings(w http.ResponseWriter, r *http.Request) {
	var req model.EmbeddingRequest
	if err := platform.DecodeJSON(r, &req); err != nil {
		if errors.Is(err, platform.ErrBodyTooLarge) {
			platform.WriteDecodeError(w, err, err.Error())
			return
		}
		proxyError(w, 400, "invalid_request", "supply model and 1..128 inputs")
		return
	}
	if req.Model == "" || len(req.Input) == 0 || len(req.Input) > model.MaxEmbeddingBatch {
		proxyError(w, 400, "invalid_request", "supply model and 1..128 inputs")
		return
	}
	spec, ok := p.Models.Get(req.Model)
	if !ok {
		proxyError(w, 404, "model_not_found", "unknown model "+req.Model)
		return
	}
	ctx := r.Context()
	id := r.Header.Get("X-EvoHelix-Execution-ID")
	if !p.checkBudget(w, r, id) || !p.reserveEmbedding(w, ctx, spec, model.ReserveEmbeddingTokens(req.Input)) {
		return
	}
	client, _ := p.Models.ClientFor(req.Model, p.HTTPClient)
	out, err := client.Embed(ctx, req)
	if err != nil {
		var upstream *model.HTTPError
		switch {
		case errors.As(err, &upstream) && upstream.Status == 429:
			rateLimited(w, upstream.RetryAfter, upstream.Message)
		case errors.Is(err, context.DeadlineExceeded):
			proxyError(w, 504, "inference_error", err.Error())
		default:
			proxyError(w, 502, "inference_error", err.Error())
		}
		return
	}
	if !p.recordUsage(w, ctx, id, spec, out.Usage) {
		return
	}
	out.Object = "list"
	platform.WriteJSON(w, 200, out)
}
