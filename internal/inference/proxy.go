package inference

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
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

// Proxy serves synchronous chat completions and meters usage per execution.
type Proxy struct {
	Bus      *Bus
	Models   *model.Registry
	Cache    *redis.Client
	Registry *prometheus.Registry
}

func (p *Proxy) Handler() http.Handler {
	if p.Registry == nil {
		p.Registry = prometheus.NewRegistry()
	}
	mux := http.NewServeMux()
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
	meter := executionID != "" && p.Cache != nil
	key := usagePrefix + executionID
	if raw := r.Header.Get("X-EvoHelix-Max-Cost-Micros"); raw != "" {
		maxCost, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || maxCost <= 0 {
			proxyError(w, http.StatusBadRequest, "invalid_budget", "X-EvoHelix-Max-Cost-Micros must be a positive integer")
			return
		}
		if meter {
			current, err := p.Cache.HGet(ctx, key, "cost_micros").Int64()
			if err != nil && !errors.Is(err, redis.Nil) {
				proxyError(w, http.StatusBadGateway, "usage_error", err.Error())
				return
			}
			if current >= maxCost {
				proxyError(w, http.StatusTooManyRequests, "budget_exceeded", "execution budget exhausted")
				return
			}
		}
	}
	spec, ok := p.Models.Get(req.Model)
	if !ok {
		proxyError(w, http.StatusNotFound, "model_not_found", "unknown model "+req.Model)
		return
	}
	comp, err := p.Bus.SubmitSync(ctx, lane, sessionKey, req)
	if err != nil {
		proxyError(w, http.StatusBadGateway, "inference_error", err.Error())
		return
	}
	if meter {
		pipe := p.Cache.Pipeline()
		pipe.HIncrBy(ctx, key, "prompt_tokens", int64(comp.Usage.PromptTokens))
		pipe.HIncrBy(ctx, key, "completion_tokens", int64(comp.Usage.CompletionTokens))
		pipe.HIncrBy(ctx, key, "total_tokens", int64(comp.Usage.TotalTokens))
		pipe.HIncrBy(ctx, key, "cost_micros", spec.CostMicros(comp.Usage))
		pipe.HIncrBy(ctx, key, "llm_turns", 1)
		pipe.Expire(ctx, key, 24*time.Hour)
		if _, err := pipe.Exec(ctx); err != nil {
			proxyError(w, http.StatusBadGateway, "usage_error", err.Error())
			return
		}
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
	path := strings.TrimPrefix(r.URL.EscapedPath(), "/internal/executions/")
	id := strings.TrimSuffix(path, "/usage")
	if id == path || id == "" {
		http.NotFound(w, r)
		return
	}
	executionID, err := url.PathUnescape(id)
	if err != nil {
		proxyError(w, http.StatusBadRequest, "invalid_execution_id", err.Error())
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
