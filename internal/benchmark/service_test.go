package benchmark

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
)

type memoryObjects map[string][]byte

func (m memoryObjects) Get(_ context.Context, key string) ([]byte, error) {
	b, ok := m[key]
	if !ok {
		return nil, storage.ErrNotFound
	}
	return b, nil
}
func (m memoryObjects) Create(ctx context.Context, key string, b []byte) error {
	if _, ok := m[key]; ok {
		return storage.ErrExists
	}
	return m.Put(ctx, key, b)
}
func (m memoryObjects) Put(_ context.Context, key string, b []byte) error {
	m[key] = b
	return nil
}
func (m memoryObjects) List(_ context.Context, prefix string) ([]string, error) {
	var keys []string
	for k := range m {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	return keys, nil
}

func call(t *testing.T, h http.Handler, method, path, body string, status int) string {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
	if w.Code != status {
		t.Fatalf("%s %s: got %d, want %d: %s", method, path, w.Code, status, w.Body)
	}
	return w.Body.String()
}

func TestInvalidObjectIDs(t *testing.T) {
	objects := memoryObjects{}
	s := &Service{Objects: objects}
	ctx := context.Background()
	for _, id := range []string{"", "../experiments/evil", "a/b", `a\b`, "a..b", "a b", "a\tb", "\x00", "\x1f", "\x7f"} {
		var invalid invalidInput
		if _, err := s.UpsertTriage(ctx, protocol.TriageItem{ID: id, TraceID: "t"}); !errors.As(err, &invalid) {
			t.Errorf("upsert %q: %v", id, err)
		}
		if _, err := s.DecideTriage(ctx, id, "approved", nil); !errors.As(err, &invalid) {
			t.Errorf("decide %q: %v", id, err)
		}
		if _, err := experimentKey(id); !errors.As(err, &invalid) {
			t.Errorf("experiment %q: %v", id, err)
		}
	}
	call(t, s.Handler(), "POST", "/v2/triage", `{"id":"","trace_id":"t"}`, 400)
	if len(objects) != 0 {
		t.Fatal("invalid IDs persisted")
	}
}

func TestTriage(t *testing.T) {
	objects := memoryObjects{}
	s := &Service{Objects: objects}
	h := s.Handler()
	body := call(t, h, "POST", "/v2/triage", `{"trace_id":"t","input":"a@example.org","correction_text":"13800138000"}`, 200)
	var item protocol.TriageItem
	if json.Unmarshal([]byte(body), &item) != nil || item.ID == "" || item.Status != "pending" || item.Input != "[email]" || item.CorrectionText != "[phone]" || item.CreatedAt.IsZero() || item.UpdatedAt.IsZero() || objects["benchmark/triage/"+item.ID+".json"] == nil {
		t.Fatal(body)
	}
	item.Input = "updated"
	got, err := s.UpsertTriage(context.Background(), item)
	if err != nil || !got.CreatedAt.Equal(item.CreatedAt) || got.UpdatedAt.Before(item.UpdatedAt) {
		t.Fatal(got, err)
	}
	path := "/v2/triage/" + item.ID + "/decision"
	call(t, h, "POST", path, `{"status":"unknown"}`, 400)
	call(t, h, "POST", "/v2/triage/missing/decision", `{"status":"rejected"}`, 404)
	call(t, h, "POST", path, `{"status":"approved","oracle":{"expected":"yes"}}`, 200)
	body = call(t, h, "GET", "/v2/triage?status=approved", "", 200)
	var items []protocol.TriageItem
	if json.Unmarshal([]byte(body), &items) != nil || len(items) != 1 || items[0].Input != "updated" || items[0].Oracle == nil || items[0].Oracle.Expected != "yes" {
		t.Fatal(body)
	}
	if body := call(t, h, "GET", "/v2/triage?status=pending", "", 200); strings.TrimSpace(body) != "[]" {
		t.Fatal(body)
	}
	objects["benchmark/triage/x.json"] = []byte("{")
	if _, err := s.ListTriage(context.Background(), ""); err == nil {
		t.Fatal("accepted invalid object")
	}
	for _, p := range []string{"/v2/benchmark/mine", "/v2/triage", path, "/v2/datasets/draft-rubrics"} {
		call(t, h, "POST", p, "{", 400)
	}
}

func TestJobDiagnostics(t *testing.T) {
	scheduler := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			t.Error(r.Method)
		}
		switch r.URL.Path {
		case "/v2/jobs/sealed":
			w.WriteHeader(403)
		case "/v2/jobs/visible":
			io.WriteString(w, `{"job_id":"visible","dataset_version":"d","config_version":"v","results":[
          {"passed":true,"artifacts_ref":"unread"},
          {"passed":false,"safety_veto":true,"artifacts_ref":"a","rubric_results":[{"id":"r","level":"veto","passed":false,"evidence":"  verbatim 'quote'  "},{"id":"success","passed":true}],"write_checks":[{"tool":"write","reason":"bad args"}]},
          {"passed":false,"artifacts_ref":"b","rubric_results":[{"id":"r","level":"veto","evidence":"again"},{"id":"x","level":"important","evidence":"x"}],"write_checks":[{"tool":"write","reason":"missing"},{"tool":"read","passed":true}]}
       ]}`)
		default:
			w.WriteHeader(404)
		}
	}))
	defer scheduler.Close()
	objects := memoryObjects{"a": []byte(`{"steps":[{"kind":"tool","tool":"read","status":500},{"kind":"tool","tool":"ok","status":200}]}`), "b": []byte(`{"steps":[{"kind":"tool","tool":"read","error":"timeout"},{"kind":"model","error":"oops"}]}`)}
	s := &Service{Scheduler: HTTPSchedulerClient{BaseURL: scheduler.URL, Client: scheduler.Client()}, Objects: objects}
	h := s.Handler()
	call(t, h, "GET", "/v2/jobs/sealed/diagnostics", "", 403)
	call(t, h, "GET", "/v2/jobs/missing/diagnostics", "", 404)
	body := call(t, h, "GET", "/v2/jobs/visible/diagnostics", "", 200)
	var d protocol.JobDiagnostics
	if json.Unmarshal([]byte(body), &d) != nil || d.JobID != "visible" || d.DatasetVersion != "d" || d.ConfigVersion != "v" || d.TotalTrials != 3 || d.FailedTrials != 2 || d.SafetyVetos != 1 || d.PassRate != 1.0/3 {
		t.Fatal(body)
	}
	if len(d.TopFailedRubrics) != 2 || d.TopFailedRubrics[0].ID != "r" || d.TopFailedRubrics[0].FailCount != 2 || d.TopFailedRubrics[0].SampleEvidences[0] != "  verbatim 'quote'  " || len(d.TopWriteFailures) != 1 || d.TopWriteFailures[0].FailCount != 2 || d.TopWriteFailures[0].SampleReasons[1] != "missing" || len(d.TopToolErrors) != 1 || d.TopToolErrors[0].Tool != "read" || d.TopToolErrors[0].ErrorCount != 2 || len(d.SampleFailureArtifacts) != 2 {
		t.Fatal(body)
	}
	objects["a"] = []byte("{")
	for range 2 {
		d, err := s.Diagnostics(context.Background(), "visible")
		if err != nil || d.FailedTrials != 2 || len(d.TopToolErrors) != 1 || d.TopToolErrors[0].ErrorCount != 1 {
			t.Fatal(d, err)
		}
		delete(objects, "a")
	}
}

func TestTriageOracleAndOrder(t *testing.T) {
	ctx := context.Background()
	s := &Service{Objects: memoryObjects{}}
	for _, id := range []string{"b", "a", "c"} {
		at := time.Unix(1, 0)
		if id == "c" {
			at = time.Unix(2, 0)
		}
		if _, err := s.saveTriage(ctx, triagePrefix+id+".json", protocol.TriageItem{ID: id, TraceID: id, CreatedAt: at}); err != nil {
			t.Fatal(err)
		}
	}
	items, err := s.ListTriage(ctx, "")
	if err != nil || len(items) != 3 || items[0].ID != "c" || items[1].ID != "a" || items[2].ID != "b" {
		t.Fatal(items, err)
	}
	o := &protocol.Oracle{Expected: "user@demo.org", Rubric: "13800138000", RubricItems: []protocol.RubricItem{{ID: "q", Level: "bad", Description: "user@demo.org"}}}
	if _, err := s.DecideTriage(ctx, "a", "approved", o); err == nil {
		t.Fatal("accepted invalid rubric")
	}
	o.RubricItems[0].Level = "essential"
	item, err := s.DecideTriage(ctx, "a", "approved", o)
	if err != nil || item.Oracle.Expected != "[email]" || item.Oracle.Rubric != "[phone]" || item.Oracle.RubricItems[0].Description != "[email]" || o.RubricItems[0].Description != "user@demo.org" {
		t.Fatal(item, err)
	}
}

func TestDraftWithoutJudge(t *testing.T) {
	s := &Service{}
	_, err := s.DraftRubrics(context.Background(), protocol.DraftRubricsRequest{JudgeModel: "judge", Cases: []protocol.EvalCase{{ID: "a"}}})
	if err == nil || !strings.Contains(err.Error(), "judge") {
		t.Fatal(err)
	}
}

func TestDraftRubrics(t *testing.T) {
	const good = `{"items":[{"id":"r","level":"essential","description":"correct amount"}]}`
	for _, draft := range []string{good, "invalid", `{"items":[]}`, `{"items":[{"id":"r","level":"wrong","description":"x"}]}`, `{"items":[{"id":"dup","level":"pitfall","description":"x"},{"id":"dup","level":"veto","description":"y"}]}`} {
		t.Run(draft, func(t *testing.T) {
			calls := 0
			judge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				var req model.Request
				if r.URL.Path != "/v1/chat/completions" || r.Header.Get("X-EvoHelix-Lane") != "eval" || json.NewDecoder(r.Body).Decode(&req) != nil || req.ResponseFormat["type"] != "json_object" || req.Model != "judge" || len(req.Messages) != 2 || !strings.Contains(req.Messages[1].Content, "orders") {
					t.Error(r.URL, r.Header, req)
				}
				json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"message": model.Message{Content: "```\n" + draft + "\n```"}}}})
			}))
			defer judge.Close()
			s := &Service{Judge: &model.Client{BaseURL: judge.URL + "/v1", HTTP: judge.Client()}}
			const input = `{"domain_hint":"orders","judge_model":"judge","cases":[{"case_id":"a","input":"1","oracle":{"expected":"ok"}},{"case_id":"b","input":"2"}]}`
			if draft != good {
				var req protocol.DraftRubricsRequest
				if err := json.Unmarshal([]byte(input), &req); err != nil {
					t.Fatal(err)
				}
				if _, err := s.DraftRubrics(context.Background(), req); err == nil || calls != 1 {
					t.Fatal(err, calls)
				}
				return
			}
			body := call(t, s.Handler(), "POST", "/v2/datasets/draft-rubrics", input, 200)
			var resp protocol.DraftRubricsResponse
			if json.Unmarshal([]byte(body), &resp) != nil || calls != 2 || len(resp.Cases) != 2 || resp.Cases[0].Oracle.Expected != "ok" || resp.Cases[0].Oracle.Model != "judge" || len(resp.Cases[1].Oracle.RubricItems) != 1 {
				t.Fatal(body, calls)
			}
		})
	}
}

func TestOnlineMetrics(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()
	e := NewOnlineEvaluator(nil, storage.NewClickHouse(storage.ClickHouseConfig{URL: srv.URL}, srv.Client()), nil, OnlineEvalConfig{SampleRate: 1})
	if err := e.ProcessBatch(context.Background(), []*kgo.Record{{Value: []byte(`{"trace_id":"id","event_type":"request_finished"}`)}}); err != nil {
		t.Fatal(err)
	}
	s := &Service{OnlineEval: e, Registry: prometheus.NewRegistry()}
	s.Handler()
	if metrics := call(t, s.Handler(), "GET", "/metrics", "", 200); !strings.Contains(metrics, "evohelix_online_eval_samples_total") {
		t.Fatal(metrics)
	}
}

func TestPeriodicScanVersion(t *testing.T) {
	req := periodicMineRequest(time.Minute, "p", "s")
	if _, err := time.Parse("auto-20060102T150405Z", req.DatasetVersion); err != nil {
		t.Fatal(err)
	}
}
