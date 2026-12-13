package gateway

import (
	"context"
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/collector"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/prometheus/client_golang/prometheus"
)

func TestAgentRequestBoundary(t *testing.T) {
	h := (&Gateway{}).Handler()
	for _, tc := range []struct{ url, body string }{
		{"/v1/agent", `{"input":"hi"}`},
		{"/v1/agent", `{"session_id":"s"}`},
		{"/v1/agent?transport=queue", `{"input":"hi","session_id":"s","stream":true}`},
		{"/v1/agent?transport=queue", `{"input":"hi","session_id":"s"}`},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", tc.url, strings.NewReader(tc.body)))
		if w.Code != 400 {
			t.Fatalf("%s %s: %d", tc.url, tc.body, w.Code)
		}
	}
}

type eventRecorder struct{ event collector.Event }

func (c *eventRecorder) Begin(context.Context) collector.SpanCapture { return c }
func (c *eventRecorder) RegisterMetrics(prometheus.Registerer)       {}
func (c *eventRecorder) Close(context.Context) error                 { return nil }
func (c *eventRecorder) Field(string, []byte)                        {}
func (c *eventRecorder) Finish(e collector.Event)                    { c.event = e }

func TestAgentPassThrough(t *testing.T) {
	const raw = `{ "input":"hi","custom":[1,2],"tools":[{"name":"read"}],"model":"m" }`
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		if r.Method != "POST" || r.URL.Path != "/custom" || string(data) != raw || r.Header.Get("X-Session-ID") != "s" || r.Header.Get("X-Config-Model") != "m" || r.Header.Get("X-Replay-Mode") != "record" || r.Header.Get("X-Case-ID") != "c" {
			t.Errorf("upstream: %s %s %s %v", r.Method, r.URL, data, r.Header)
		}
		w.Header().Set("X-Tool-Calls", "2")
		w.Header().Set("X-Tool-Errors", "1")
		w.Header().Set("X-Error-Tool", "read")
		w.Header().Set("X-Error-Type", "tool_error")
		w.Header().Set("X-Tool-Records", base64.StdEncoding.EncodeToString([]byte(`[{"name":"read","status":503}]`)))
		w.WriteHeader(429)
		io.WriteString(w, "busy")
	}))
	defer up.Close()
	rec := &eventRecorder{}
	g := Gateway{UpstreamURL: up.URL + "/custom", Capture: rec}
	req := httptest.NewRequest("POST", "/v1/agent", strings.NewReader(raw))
	req.Header.Set("X-Session-ID", "s")
	req.Header.Set("X-Replay-Mode", "record")
	req.Header.Set("X-Case-ID", "c")
	w := httptest.NewRecorder()
	g.Handler().ServeHTTP(w, req)
	if w.Code != 429 || w.Body.String() != "busy" || w.Header().Get("X-Config-Version") != "stable" {
		t.Fatalf("response: %v", w)
	}
	e := rec.event
	if e.Status != "error" || e.ToolName != "read" || e.ErrorType != "tool_error" || len(e.Tools) != 1 || e.Tools[0].Status != 503 {
		t.Fatalf("event: %+v", e)
	}
}

func TestQueueMessages(t *testing.T) {
	g := Gateway{Queue: func(_ context.Context, session string, req model.Request) (model.Completion, error) {
		if session != "s" || req.Model != "gpt4o" || req.MaxTokens != 7 || len(req.Messages) != 1 || req.Messages[0].Content != "hello" {
			t.Fatalf("session %s: %+v", session, req)
		}
		return model.Completion{Content: "done"}, nil
	}}
	h := g.Handler()
	for _, body := range []string{`{"session_id":"s","messages":[{"role":"user","content":"hello"}],"max_tokens":7}`, `{"session_id":"s","input":"hello","max_tokens":7}`} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/agent?transport=queue", strings.NewReader(body)))
		if w.Code != 200 || !strings.Contains(w.Body.String(), "done") {
			t.Fatalf("response: %d %s", w.Code, w.Body)
		}
	}
}

func TestAgentRedirect(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/agent" {
			w.Header().Set("Location", "/login")
			w.WriteHeader(http.StatusTemporaryRedirect)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()
	g := Gateway{UpstreamURL: up.URL + "/agent"}
	req := httptest.NewRequest("POST", "/v1/agent", strings.NewReader(`{"input":"hi","session_id":"s"}`))
	w := httptest.NewRecorder()
	g.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusTemporaryRedirect || w.Header().Get("Location") != "/login" {
		t.Fatalf("upstream redirect: %d %v", w.Code, w.Header())
	}
}
