package inference

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestProxyMetering(t *testing.T) {
	t.Setenv("MODELS_CONFIG", "")
	models, err := model.LoadRegistryFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	s, cache := newMuxRedis(t)
	const executionID = "task-1/2"
	usage := model.Usage{PromptTokens: 3, CompletionTokens: 1, TotalTokens: 4}
	call := model.ToolCall{ID: "call-1", Type: "function", Function: model.ToolFunctionCall{Name: "read", Arguments: "{}"}}
	turns := 0
	var b *Bus
	b = testBus(t, cache, func(rec *kgo.Record) error {
		turns++
		var req protocol.InferenceRequest
		if err := json.Unmarshal(rec.Value, &req); err != nil {
			return err
		}
		reply := protocol.InferenceReply{InferenceRequest: req, Usage: usage}
		if turns == 1 {
			if req.Lane != "eval" || req.SessionKey != executionID {
				return fmt.Errorf("unexpected defaults: %+v", req)
			}
			reply.ToolCalls = []model.ToolCall{call}
		} else {
			if req.Lane != "online" || req.SessionKey != "session" {
				return fmt.Errorf("unexpected headers: %+v", req)
			}
			reply.Output = "done"
		}
		return b.cacheSyncReply(context.Background(), reply)
	})
	b.models = models
	p := &Proxy{Bus: b, Models: models, Cache: cache}
	if err := p.Ready(context.Background()); err != nil {
		t.Fatal(err)
	}
	h := p.Handler()
	checkUsage := func(id string, want protocol.ExecutionUsage) {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/internal/executions/"+id+"/usage", nil))
		var got protocol.ExecutionUsage
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != 200 || got != want {
			t.Fatalf("usage: %d %s, want %+v, err=%v", w.Code, w.Body, want, err)
		}
	}
	checkUsage(executionID, protocol.ExecutionUsage{ExecutionID: executionID})
	for turn := 1; turn <= 3; turn++ {
		r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"gpt4o","messages":[{"role":"user","content":"read"}]}`))
		r.Header.Set("X-EvoHelix-Execution-ID", executionID)
		r.Header.Set("X-EvoHelix-Max-Cost-Micros", "36")
		if turn == 2 {
			r.Header.Set("X-EvoHelix-Lane", "online")
			r.Header.Set("X-EvoHelix-Session-ID", "session")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		var body struct {
			Model   string
			Choices []struct {
				Message      model.Message
				FinishReason string `json:"finish_reason"`
			}
			Usage model.Usage
			Error struct{ Code string }
		}
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if turn == 3 {
			if w.Code != http.StatusTooManyRequests || body.Error.Code != "budget_exceeded" || turns != 2 {
				t.Fatalf("budget: turns=%d status=%d body=%s", turns, w.Code, w.Body)
			}
			break
		}
		if w.Code != 200 || body.Model != "gpt4o" || body.Usage != usage || len(body.Choices) != 1 || body.Choices[0].Message.Role != "assistant" {
			t.Fatalf("completion: %d %s", w.Code, w.Body)
		}
		choice := body.Choices[0]
		if turn == 1 && (choice.FinishReason != "tool_calls" || len(choice.Message.ToolCalls) != 1 || choice.Message.ToolCalls[0] != call) {
			t.Fatalf("tool choice: %+v", choice)
		}
		if turn == 2 && (choice.FinishReason != "stop" || choice.Message.Content != "done") {
			t.Fatalf("text choice: %+v", choice)
		}
	}
	want := protocol.ExecutionUsage{ExecutionID: executionID, PromptTokens: 6, CompletionTokens: 2, TotalTokens: 8, CostMicros: 36, LLMTurns: 2}
	checkUsage(executionID, want)
	checkUsage("task-1%2F2", want)
	if ttl, _ := s.values.Load("ttl:inference:usage:" + executionID); ttl != "86400" {
		t.Fatalf("usage ttl = %v", ttl)
	}
}

func TestProxyModelPrices(t *testing.T) {
	for _, tc := range []struct {
		config, modelID string
		want            int64
	}{
		{"", "gpt4o", 25},
		{"", "vllm-qwen", 2},
		{`[{"id":"gpt4o","rpm":100,"tpm":1000,"input_price_per_million_micros":500000,"output_price_per_million_micros":3000000}]`, "gpt4o", 7},
	} {
		t.Setenv("MODELS_CONFIG", tc.config)
		models, err := model.LoadRegistryFromEnv()
		if err != nil {
			t.Fatal(err)
		}
		spec, _ := models.Get(tc.modelID)
		if got := spec.CostMicros(model.Usage{PromptTokens: 2, CompletionTokens: 2}); got != tc.want {
			t.Errorf("%s: cost=%d, want %d", tc.modelID, got, tc.want)
		}
	}
}

func TestProxyRequestErrors(t *testing.T) {
	b := testBus(t, nil, nil)
	h := (&Proxy{Bus: b, Models: b.models}).Handler()
	const valid = `{"model":"test","messages":[{"role":"user","content":"hello"}]}`
	for _, tc := range []struct {
		body, lane, budget string
		status             int
	}{
		{"{", "", "", 400},
		{`{"messages":[{}]}`, "", "", 400},
		{`{"model":"test"}`, "", "", 400},
		{`{"model":"test","messages":[{}],"stream":true}`, "", "", 400},
		{valid, "other", "", 400},
		{valid, "", "0", 400},
		{valid, "", "-2", 400},
		{valid, "", "x", 400},
		{`{"model":"unknown","messages":[{}]}`, "", "", 404},
	} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(tc.body))
		r.Header.Set("X-EvoHelix-Lane", tc.lane)
		r.Header.Set("X-EvoHelix-Max-Cost-Micros", tc.budget)
		h.ServeHTTP(w, r)
		var body struct {
			Error struct{ Code, Message string }
		}
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || w.Code != tc.status || body.Error.Code == "" || body.Error.Message == "" {
			t.Errorf("%+v: %d %s", tc, w.Code, w.Body)
		}
	}
}

func TestProxyRequestLimits(t *testing.T) {
	_, cache := newMuxRedis(t)
	b := testBus(t, cache, func(*kgo.Record) error { return context.DeadlineExceeded })
	h := (&Proxy{Bus: b, Models: b.models}).Handler()
	for _, tc := range []struct {
		body string
		want int
	}{
		{strings.Repeat(" ", (4<<20)+1), 413},
		{`{"model":"test","messages":[{"role":"user","content":"hi"}]}`, 504},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(tc.body)))
		if w.Code != tc.want {
			t.Errorf("status %d want %d: %s", w.Code, tc.want, w.Body)
		}
	}
}

func TestProxyBackendErrors(t *testing.T) {
	_, cache := newMuxRedis(t)
	_, meter := newMuxRedis(t)
	if err := meter.Close(); err != nil {
		t.Fatal(err)
	}
	publishes := 0
	var b *Bus
	b = testBus(t, cache, func(rec *kgo.Record) error {
		publishes++
		if publishes == 1 {
			return fmt.Errorf("Kafka unavailable")
		}
		var req protocol.InferenceRequest
		if err := json.Unmarshal(rec.Value, &req); err != nil {
			return err
		}
		return b.cacheSyncReply(context.Background(), protocol.InferenceReply{InferenceRequest: req})
	})
	p := &Proxy{Bus: b, Models: b.models, Cache: meter}
	if err := p.Ready(context.Background()); err == nil {
		t.Fatal("ready with unavailable Redis")
	}
	h := p.Handler()
	for _, tc := range []struct {
		budget, code string
		publishes    int
	}{
		{"10", "usage_error", 0},
		{"", "inference_error", 1},
		{"", "usage_error", 2},
	} {
		r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"test","messages":[{"role":"user","content":"go"}]}`))
		r.Header.Set("X-EvoHelix-Execution-ID", "task/2")
		r.Header.Set("X-EvoHelix-Max-Cost-Micros", tc.budget)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		var body struct{ Error struct{ Code string } }
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || w.Code != 502 || body.Error.Code != tc.code || publishes != tc.publishes {
			t.Fatalf("publishes=%d response=%d %s", publishes, w.Code, w.Body)
		}
	}
}
