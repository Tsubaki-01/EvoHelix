package evolution

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
)

func TestMaskPII(t *testing.T) {
	for _, tc := range []struct{ input, want string }{
		{"phone +86 13800138000", "phone [phone]"},
		{"sk-test_ABC123", "[redacted]"},
		{"eyJhbGciOiJIUzI1NiJ9.e30.signature", "[redacted]"},
		{"Bearer abc.123", "Bearer [redacted]"},
		{"Order ABC-42 is ready", "Order ABC-42 is ready"},
	} {
		if got := maskPII(tc.input); got != tc.want {
			t.Errorf("maskPII(%q) = %q, want %q", tc.input, got, tc.want)
		}
	}
}

func TestTrainingSplit(t *testing.T) {
	if normalizedIdentity("  Check\tORDER\n42 ") != normalizedIdentity("check order 42") {
		t.Error("equivalent inputs have different identities")
	}
	training := 0
	for i := 0; i < 1000; i++ {
		input := fmt.Sprintf("check order %d", i)
		train := isTrainingSplit(input)
		if train != isTrainingSplit(input) || train != isTrainingSplit(fmt.Sprintf(" CHECK\tOrder %d ", i)) {
			t.Fatalf("split changed for %q", input)
		}
		if train {
			training++
		}
	}
	if training < 160 || training > 240 {
		t.Fatalf("training examples = %d/1000", training)
	}
}

func TestFewShotStrategy(t *testing.T) {
	original := protocol.AgentConfigPayload{System: "base", FewShot: []model.Message{{Role: "user", Content: "previous"}}}
	base, err := protocol.EncodeAgentConfig("model-a", original, map[string]string{"version": "v1"})
	if err != nil {
		t.Fatal(err)
	}
	before := string(base.Payload)
	examples := []Example{{Input: "call 13800138000", Answer: "fixed", Trace: "t1"}}
	proposal, err := (FewShotStrategy{}).Generate(context.Background(), base, examples)
	if err != nil {
		t.Fatal(err)
	}
	if string(base.Payload) != before || proposal.Config.Model != "model-a" || proposal.Config.Meta["version"] != "v1" || !slices.Equal(proposal.Sources, []string{"t1"}) {
		t.Fatalf("base=%+v proposal=%+v", base, proposal)
	}
	cfg, err := protocol.DecodeAgentConfig(proposal.Config)
	if err != nil {
		t.Fatal(err)
	}
	want := []model.Message{{Role: "user", Content: "previous"}, {Role: "user", Content: "call [phone]"}, {Role: "assistant", Content: "fixed"}}
	if cfg.System != "base" || !reflect.DeepEqual(cfg.FewShot, want) {
		t.Fatalf("payload = %+v", cfg)
	}
}

func TestLLMPromptDiffStrategy(t *testing.T) {
	base, err := protocol.EncodeAgentConfig("original", protocol.AgentConfigPayload{System: "base", MaxTurns: 3}, map[string]string{"version": "v1"})
	if err != nil {
		t.Fatal(err)
	}
	for _, code := range []int{200, 503} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req model.Request
				if r.Method != "POST" || r.URL.Path != "/v1/chat/completions" || json.NewDecoder(r.Body).Decode(&req) != nil ||
					req.Model != "reviser" || len(req.Messages) != 2 || !strings.HasPrefix(req.Messages[0].Content, "EVOHELIX_EVOLVE:") ||
					!strings.Contains(req.Messages[1].Content, "fixed") {
					t.Errorf("model request = %s %s %+v", r.Method, r.URL, req)
				}
				w.WriteHeader(code)
				if code == 200 {
					io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":" revised "}}]}`)
				} else {
					io.WriteString(w, `{"error":{"message":"unavailable"}}`)
				}
			}))
			defer srv.Close()
			strategy := LLMPromptDiffStrategy{Client: model.Client{BaseURL: srv.URL + "/v1", HTTP: srv.Client()}, Model: "reviser"}
			proposal, err := strategy.Generate(context.Background(), base, []Example{{Input: "question", Answer: "fixed", Trace: "t"}})
			if code != 200 {
				var failure *model.HTTPError
				if !errors.As(err, &failure) || failure.Status != code {
					t.Fatalf("model error = %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			cfg, err := protocol.DecodeAgentConfig(proposal.Config)
			if err != nil || cfg.System != "revised" || cfg.MaxTurns != 3 || proposal.Config.Model != "original" || proposal.Config.Meta["version"] != "v1" {
				t.Fatalf("proposal=%+v payload=%+v err=%v", proposal, cfg, err)
			}
		})
	}
}

func TestEvolutionHandler(t *testing.T) {
	const report = `{"leads":[{"source_trace_id":"t"}]}`
	for _, tc := range []struct {
		name, method, path, body string
		status                   int
	}{
		{"leads present", "GET", "/evolution/leads", "", 200},
		{"leads missing", "GET", "/evolution/leads", "", 404},
		{"malformed plan", "POST", "/evolution/generate", "{", 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objects := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" || r.URL.Path != "/evohelix/evolution/leads/latest.json" || tc.status == 400 {
					t.Errorf("unexpected object request: %s %s", r.Method, r.URL)
				}
				if tc.status == 404 {
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusNotFound)
					io.WriteString(w, `<Error><Code>NoSuchKey</Code></Error>`)
					return
				}
				w.Header().Set("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT")
				w.Header().Set("ETag", `"leads"`)
				io.WriteString(w, report)
			}))
			defer objects.Close()
			store, err := storage.OpenObjects(storage.MinIOConfig{Addr: objects.Listener.Addr().String(), Bucket: "evohelix", User: "test", Password: "test-secret"})
			if err != nil {
				t.Fatal(err)
			}
			mux := http.NewServeMux()
			(Service{Objects: store}).Handle(mux)
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
			if w.Code != tc.status || tc.status == 200 && w.Body.String() != report {
				t.Fatalf("response = %d %s", w.Code, w.Body)
			}
		})
	}
}
