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

func TestAgentOnline(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(strconv.FormatBool(stream), func(t *testing.T) {
			headers := map[string]string{"X-Replay-Mode": "record", "X-Recording-Set": "set", "X-Case-ID": "case", "X-Execution-ID": "run", "X-Source-Trace": "trace"}
			tools := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.EscapedPath() != "/tools/lookup%2Fone" {
					t.Error(r.URL)
				}
				if stream {
					for k, v := range headers {
						if r.Header.Get(k) != v {
							t.Errorf("lost %s", k)
						}
					}
				}
				http.Error(w, "tool failed", 503)
			}))
			defer tools.Close()
			llm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req model.Request
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil || r.URL.Path != "/v1/chat/completions" || req.Stream != stream || req.Model != "test" || len(req.Messages) != 2 || req.Messages[1].Content != "question" {
					t.Errorf("model request: %+v %v", req, err)
				}
				if stream {
					w.Header().Set("Content-Type", "text/event-stream")
					io.WriteString(w, "data: hello\n\ndata: [DONE]\n\n")
				} else {
					w.Header().Set("Content-Type", "application/json")
					io.WriteString(w, `{"choices":[{"message":{"content":"hello"}}]}`)
				}
			}))
			defer llm.Close()
			a := Agent{Model: model.Client{BaseURL: llm.URL + "/v1"}}
			body := map[string]any{"session_id": "s", "model": "test", "stream": stream, "tools": []protocol.ToolCall{{Name: "lookup/one", Args: json.RawMessage(`{}`)}}}
			if stream {
				a.ProxyBase = tools.URL
				body["messages"] = []model.Message{{Role: "user", Content: "question"}}
			} else {
				a.ToolBase = tools.URL
				body["input"] = "question"
			}
			raw, _ := json.Marshal(body)
			r := httptest.NewRequest("POST", "/v1/agent", strings.NewReader(string(raw)))
			if stream {
				for k, v := range headers {
					r.Header.Set(k, v)
				}
			}
			w := httptest.NewRecorder()
			a.Handler().ServeHTTP(w, r)
			if w.Code != 200 || w.Header().Get("X-Tool-Calls") != "1" || w.Header().Get("X-Tool-Errors") != "1" || !strings.Contains(w.Body.String(), "hello") {
				t.Fatalf("response %d %v %s", w.Code, w.Header(), w.Body)
			}
			if stream && (!w.Flushed || w.Header().Get("Content-Type") != "text/event-stream" || !strings.Contains(w.Body.String(), "[DONE]")) {
				t.Fatal(w)
			}
			if !stream && !json.Valid(w.Body.Bytes()) {
				t.Fatal(w.Body)
			}
		})
	}
}

func TestInvokeBoundary(t *testing.T) {
	h := (Agent{}).Handler()
	for _, tc := range []struct {
		path, body string
		status     int
	}{
		{"/v1/agent", `{"session_id":"s"}`, 400},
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
