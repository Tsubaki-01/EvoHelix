package mockagent

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/runner"
)

func TestAgentInvoke(t *testing.T) {
	headers := map[string]string{
		"X-Recording-Set": "set", "X-Case-ID": "case", "X-Execution-ID": "task/2", "X-Replay-Mode": "replay",
		"X-Source-Trace": "source", "X-EvoHelix-Lane": "eval", "X-EvoHelix-Execution-ID": "task/2", "X-EvoHelix-Max-Cost-Micros": "35",
	}
	checkHeaders := func(r *http.Request) {
		for key, value := range headers {
			if r.Header.Get(key) != value {
				t.Errorf("missing %s: %v", key, r.Header)
			}
		}
	}
	var calls int
	tools := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		checkHeaders(r)
		if r.Method != "POST" || r.URL.Path != "/tools/read" || r.Header.Get("X-Occurrence") != strconv.Itoa(calls) {
			t.Errorf("tool request: %s %v", r.URL, r.Header)
		}
		calls++
		w.Header().Set("X-Replay-Source", "L1")
		if calls == 1 {
			w.WriteHeader(503)
		}
		io.WriteString(w, `{"ok":true}`)
	}))
	defer tools.Close()
	llm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		checkHeaders(r)
		var req model.Request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		if r.Method != "POST" || r.URL.Path != "/v1/chat/completions" || req.Model != "routed" || req.Stream || len(req.Messages) != 5 ||
			req.Messages[0].Content != "system" || req.Messages[1].Content != "before" ||
			req.Messages[2].Content != `read result: {"ok":true}` || req.Messages[4].Content != "question" {
			t.Errorf("model request = %s %+v", r.URL, req)
		}
		io.WriteString(w, `{"model":"routed","choices":[{"message":{"role":"assistant","content":"answer"}}]}`)
	}))
	defer llm.Close()
	server := httptest.NewServer((Agent{}).Handler())
	defer server.Close()
	call := protocol.ToolCall{Name: "read", Args: json.RawMessage(`{}`)}
	req := protocol.InvokeRequest{ExecutionID: "task/2", Mode: protocol.EvalModePrefixFork, Input: "question", ConfigModel: "routed",
		ConfigPayload: json.RawMessage(`{"system":"system"}`), PrefixHistory: []model.Message{{Role: "assistant", Content: "before"}},
		Tools: []protocol.ToolCall{call, call}, Endpoints: protocol.InvokeEndpoints{LLMBaseURL: llm.URL, ToolProxyURL: tools.URL}, InjectHeaders: headers}
	resp, err := (runner.HTTPRunner{Endpoint: server.URL, HTTP: server.Client()}).Invoke(context.Background(), req)
	if err != nil || resp.Status != "ok" || resp.Output != "answer" || resp.ToolCalls != 2 || resp.ToolErrors != 1 || resp.Sources["L1"] != 2 ||
		len(resp.Artifacts.Messages) < 5 || len(resp.Artifacts.Steps) != 2 || resp.Artifacts.Steps[0].Status != 503 ||
		resp.Artifacts.Steps[0].Error == "" || resp.Artifacts.Steps[1].ReplaySource != "L1" {
		t.Fatalf("response = %+v, %v", resp, err)
	}
}

func TestInvokeBoundary(t *testing.T) {
	h := (Agent{}).Handler()
	for _, tc := range []struct {
		path, body string
		status     int
	}{
		{"/v1/agent", `{"input":"hi"}`, 404},
		{"/v1/invoke", "{", 400},
		{"/v1/invoke", `{"input":"hi","config_payload":"invalid"}`, 400},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", tc.path, strings.NewReader(tc.body)))
		if w.Code != tc.status {
			t.Errorf("%s: %d %s", tc.path, w.Code, w.Body)
		}
	}
}
