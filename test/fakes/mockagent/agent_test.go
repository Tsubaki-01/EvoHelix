package mockagent

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
)

func TestAgentReplayAndStream(t *testing.T) {
	var calls int
	tools := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/tools/read" || r.Header.Get("X-Occurrence") != strconv.Itoa(calls) ||
			r.Header.Get("X-Recording-Set") != "set" || r.Header.Get("X-Case-ID") != "case" ||
			r.Header.Get("X-Execution-ID") != "exec" || r.Header.Get("X-Replay-Mode") != "record" ||
			r.Header.Get("X-Source-Trace") != "0123456789abcdef0123456789abcdef" {
			t.Errorf("tool request: %s %v", r.URL, r.Header)
		}
		calls++
		if calls == 1 {
			w.WriteHeader(503)
		}
		io.WriteString(w, `{"ok":true}`)
	}))
	defer tools.Close()
	const reply = "data: answer\n\ndata: [DONE]\n\n"
	llm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req model.Request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		if req.Model != "routed" || !req.Stream || len(req.Messages) != 4 || req.Messages[0].Content != "system" ||
			req.Messages[1].Content != `read result: {"ok":true}` || req.Messages[3].Content != "question" {
			t.Errorf("model request = %+v", req)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, reply)
	}))
	defer llm.Close()
	agent := Agent{Model: model.Client{BaseURL: llm.URL}, ProxyBase: tools.URL}
	req := httptest.NewRequest("POST", "/v1/agent", strings.NewReader(`{"input":"question","model":"ignored","stream":true,
        "tools":[{"name":"read","args":{}},{"name":"read","args":{}}]}`))
	req.Header.Set("traceparent", "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01")
	req.Header.Set("X-Replay-Mode", "record")
	req.Header.Set("X-Case-ID", "case")
	req.Header.Set("X-Execution-ID", "exec")
	req.Header.Set("X-Recording-Set", "set")
	req.Header.Set("X-Config-Model", "routed")
	req.Header.Set("X-Config-Payload", base64.StdEncoding.EncodeToString([]byte(`{"system":"system"}`)))
	w := httptest.NewRecorder()
	platform.Handler(agent.Handler()).ServeHTTP(w, req)
	h := w.Result().Header
	if w.Code != 200 || w.Body.String() != reply || h.Get("Content-Type") != "text/event-stream" ||
		h.Get("X-Tool-Calls") != "2" || h.Get("X-Tool-Errors") != "1" || h.Get("X-Error-Tool") != "read" || h.Get("X-Error-Type") != "tool_error" {
		t.Fatalf("response = %d %v %s", w.Code, h, w.Body)
	}
	records, err := base64.StdEncoding.DecodeString(h.Get("X-Tool-Records"))
	if err != nil || !strings.Contains(string(records), `"status":503`) || !strings.Contains(string(records), `"status":200`) {
		t.Fatalf("tool records: %s %v", records, err)
	}
}

func TestInvalidConfig(t *testing.T) {
	req := httptest.NewRequest("POST", "/v1/agent", strings.NewReader(`{"input":"hi"}`))
	req.Header.Set("X-Config-Payload", "!")
	w := httptest.NewRecorder()
	(Agent{}).Handler().ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("got %d", w.Code)
	}
}
