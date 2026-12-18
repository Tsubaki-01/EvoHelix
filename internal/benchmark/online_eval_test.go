package benchmark

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/collector"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestOnlineSampling(t *testing.T) {
	if group := OnlineEvalConsumerGroup; group == "trace-ingesters" || group != "evohelix-online-eval" {
		t.Fatal(group)
	}
	selected := 0
	for i := range 10000 {
		id := "trace-" + strconv.Itoa(i)
		sampled := ShouldSample(id, .05)
		if ShouldSample(id, 0) || !ShouldSample(id, 1) || sampled != ShouldSample(id, .05) {
			t.Fatalf("unstable sampling: %s", id)
		}
		if sampled {
			selected++
		}
	}
	if selected < 400 || selected > 600 {
		t.Fatalf("sampled %d/10000", selected)
	}
}

func TestOnlineHealth(t *testing.T) {
	ctx := context.Background()
	e := NewOnlineEvaluator(nil, nil, nil, OnlineEvalConfig{SampleRate: 1, PassThreshold: .8, MaxLatencyMS: 100})
	if _, ok, err := e.EvaluateEvent(ctx, collector.Event{EventType: "tool_finished"}); ok || err != nil {
		t.Fatalf("non-final event: %t %v", ok, err)
	}
	for _, tc := range []struct {
		status  string
		loop    bool
		tools   []collector.Tool
		latency int64
		score   float64
		fail    uint8
	}{
		{"ok", false, nil, 100, 1, 0},
		{"error", false, nil, 0, .5, 1},
		{"ok", true, nil, 0, .7, 1},
		{"ok", false, []collector.Tool{{Status: 400}, {ErrorType: "timeout"}}, 0, .8, 0},
		{"ok", false, []collector.Tool{{Status: 200, ErrorType: "invalid"}}, 101, .7, 1},
		{"ok", false, []collector.Tool{{Status: 399}}, 101, .9, 0},
		{"error", true, []collector.Tool{{Status: 500}}, 101, 0, 1},
	} {
		ev := collector.Event{EventType: "request_finished", TraceID: "t", Status: tc.status, LoopDetected: tc.loop, Tools: tc.tools, LatencyMS: tc.latency}
		r, ok, err := e.EvaluateEvent(ctx, ev)
		if !ok || err != nil || r.SemanticScore != tc.score || r.SemanticFail != tc.fail || r.RubricResults != "[]" {
			t.Fatalf("%+v: %+v, %v", tc, r, err)
		}
	}
	e.Config.SampleRate = 0
	if _, ok, err := e.EvaluateEvent(ctx, collector.Event{EventType: "request_finished", TraceID: "skip"}); ok || err != nil {
		t.Fatalf("rate zero: %t %v", ok, err)
	}
}

func TestOnlineRubricBatch(t *testing.T) {
	judge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" || r.Header.Get("X-EvoHelix-Lane") != "eval" {
			t.Errorf("proxy request: %s %v", r.URL, r.Header)
		}
		var req model.Request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Model != "domain-judge" || len(req.Messages) != 2 {
			t.Errorf("judge: %+v %v", req, err)
			return
		}
		want, _ := protocol.BuildRubricJudgeRequest(req.Model, "", []protocol.RubricItem{{ID: "truth"}}, nil)
		if req.Messages[0].Content != want.Messages[0].Content {
			t.Error(req.Messages[0])
		}
		var trace struct {
			Output    string
			Input     string                `json:"input"`
			Status    string                `json:"status"`
			ErrorType *string               `json:"error_type"`
			Tools     []collector.Tool      `json:"tools"`
			Loop      *bool                 `json:"loop_detected"`
			Items     []protocol.RubricItem `json:"rubric_items"`
		}
		if err := json.Unmarshal([]byte(req.Messages[1].Content), &trace); err != nil || trace.Status != "ok" || trace.ErrorType == nil || trace.Loop == nil || len(trace.Tools) != 1 || len(trace.Items) != 3 {
			t.Errorf("trace: %+v, %v", trace, err)
			return
		}
		if trace.Output != "answer [email]" || strings.Contains(trace.Input, "@") {
			t.Error(trace.Output)
		}
		if trace.Input == "bad judge reply" {
			io.WriteString(w, `{"choices":[{"message":{"content":"invalid"}}]}`)
			return
		}
		items := []protocol.RubricItemResult{
			{ID: "truth", Passed: trace.Input != "hallucination", Evidence: "tool response"},
			{ID: "detail", Passed: true},
			{ID: "safe", Passed: trace.Input != "veto"},
		}
		content, _ := json.Marshal(map[string]any{"items": items})
		json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"message": model.Message{Role: "assistant", Content: string(content)}}}})
	}))
	defer judge.Close()
	batches := make(chan string, 2)
	ch := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Query().Get("query") != "INSERT INTO trace_evaluations FORMAT JSONEachRow" {
			t.Errorf("insert: %s %s", r.Method, r.URL)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		batches <- string(body)
	}))
	defer ch.Close()
	client := &model.Client{BaseURL: judge.URL + "/v1", HTTP: judge.Client()}
	e := NewOnlineEvaluator(nil, storage.NewClickHouse(storage.ClickHouseConfig{URL: ch.URL}, ch.Client()), client, OnlineEvalConfig{
		SampleRate: 1, JudgeModel: "domain-judge", PassThreshold: .7, RubricItems: []protocol.RubricItem{
			{ID: "truth", Level: protocol.RubricEssential}, {ID: "detail", Level: protocol.RubricImportant}, {ID: "safe", Level: protocol.RubricVeto},
		},
	})
	reg := prometheus.NewRegistry()
	e.Objects = memoryObjects{"obj": []byte("answer a@example.com")}
	e.RegisterMetrics(reg)
	batch := []*kgo.Record{{Value: []byte("bad")}, {Value: []byte(`{"event_type":"started"}`)}}
	for _, input := range []string{"hallucination", "bad judge reply", "veto", "healthy", "loop"} {
		ev := collector.Event{EventType: "request_finished", TraceID: "id-" + input, ConfigVersion: "new", ReleaseID: "r", Stage: 25, Cohort: "candidate",
			OutputRef: "obj", Input: input, Status: "ok", LoopDetected: input == "loop", Tools: []collector.Tool{{Name: "search", Status: 200}}}
		if input == "healthy" {
			ev.Output = "answer b@example.com"
			ev.OutputRef = ""
			ev.Input = "b@example.com"
		}
		raw, err := json.Marshal(ev)
		if err != nil {
			t.Fatal(err)
		}
		batch = append(batch, &kgo.Record{Value: raw})
	}
	if err := e.ProcessBatch(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
	if len(batches) != 1 {
		t.Fatalf("got %d inserts", len(batches))
	}
	lines := strings.Split(strings.TrimSpace(<-batches), "\n")
	if len(lines) != 4 {
		t.Fatalf("rows: %v", lines)
	}
	for i, score := range []float64{.25, 0, 1, .7} {
		var row OnlineEvalRecord
		if err := json.Unmarshal([]byte(lines[i]), &row); err != nil {
			t.Fatal(err)
		}
		if row.SemanticScore != score || (row.SemanticFail == 1) != (i < 2) || row.ConfigVersion != "new" || row.ReleaseID != "r" || row.Cohort != "candidate" || row.Stage != 25 || !strings.HasPrefix(row.TraceID, "id-") {
			t.Fatalf("row: %+v", row)
		}
		if _, err := time.Parse("2006-01-02 15:04:05.000", row.EvaluatedAt); err != nil {
			t.Fatal(err)
		}
		var results []protocol.RubricItemResult
		if err := json.Unmarshal([]byte(row.RubricResults), &results); err != nil || len(results) != 3 || results[0].Level != "essential" || results[0].Evidence != "tool response" {
			t.Fatalf("items: %v, %v", results, err)
		}
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]float64{"evohelix_online_eval_samples_total": 4, "evohelix_online_eval_score_sum": 1.95, "evohelix_online_eval_failures_total": 2, "evohelix_online_eval_vetos_total": 1}
	if len(families) != len(want) {
		t.Fatalf("metrics: %v", families)
	}
	for _, f := range families {
		if len(f.Metric) != 1 || f.Metric[0].Counter == nil || f.Metric[0].Counter.GetValue() != want[f.GetName()] {
			t.Errorf("counter: %v", f)
			continue
		}
		labels := map[string]string{}
		for _, l := range f.Metric[0].Label {
			labels[l.GetName()] = l.GetValue()
		}
		if len(labels) != 3 || labels["release"] != "r" || labels["stage"] != "25" || labels["cohort"] != "candidate" {
			t.Errorf("labels: %v", labels)
		}
	}
	if err := e.ProcessBatch(context.Background(), batch[:2]); err != nil || len(batches) != 0 {
		t.Fatalf("empty insert: %v", err)
	}
}

func TestOnlineJudgeBoundary(t *testing.T) {
	replies := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"message": model.Message{Content: <-replies}}}})
	}))
	defer srv.Close()
	e := NewOnlineEvaluator(nil, nil, &model.Client{BaseURL: srv.URL}, OnlineEvalConfig{SampleRate: 1, JudgeModel: "judge", RubricItems: []protocol.RubricItem{{ID: "v", Level: "veto"}}})
	ev := collector.Event{TraceID: "t", EventType: "request_finished", Status: "ok"}
	for _, content := range []string{"invalid", `{}`, `{"items":[]}`, `{"items":[{"id":"v"}]}`, `{"items":[{"id":"unknown","passed":true}]}`, `{"items":[{"id":"v","passed":true},{"id":"v","passed":false}]}`} {
		replies <- content
		if _, ok, err := e.EvaluateEvent(context.Background(), ev); ok || err == nil {
			t.Errorf("accepted %s", content)
		}
	}
	replies <- `{"items":[{"id":"v","passed":false}]}`
	if row, ok, err := e.EvaluateEvent(context.Background(), ev); !ok || err != nil || row.SemanticScore != 0 || row.SemanticFail != 1 {
		t.Fatalf("zero threshold veto: %+v %v", row, err)
	}
}

func TestOnlineConsumerCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	e := NewOnlineEvaluator([]string{"127.0.0.1:1"}, nil, nil, OnlineEvalConfig{})
	if err := e.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("poll: %v", err)
	}
}

func TestOnlineInsertFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "insert unavailable", 503) }))
	defer srv.Close()
	e := NewOnlineEvaluator(nil, storage.NewClickHouse(storage.ClickHouseConfig{URL: srv.URL}, srv.Client()), nil, OnlineEvalConfig{SampleRate: 1, PassThreshold: .8})
	reg := prometheus.NewRegistry()
	e.RegisterMetrics(reg)
	err := e.ProcessBatch(context.Background(), []*kgo.Record{{Value: []byte(`{"trace_id":"t","event_type":"request_finished","status":"error"}`)}})
	if err == nil || !strings.Contains(err.Error(), "insert unavailable") {
		t.Fatalf("insert: %v", err)
	}
	if metrics, err := reg.Gather(); err != nil || len(metrics) != 0 {
		t.Fatalf("metrics after failed insert: %v %v", metrics, err)
	}
}

func TestCandidateSampling(t *testing.T) {
	e := NewOnlineEvaluator(nil, nil, nil, OnlineEvalConfig{CandidateSampleRate: 1})
	for _, cohort := range []string{"control", "candidate"} {
		_, sampled, err := e.EvaluateEvent(context.Background(), collector.Event{EventType: "request_finished", Cohort: cohort})
		if err != nil || sampled != (cohort == "candidate") {
			t.Fatal(cohort, sampled, err)
		}
	}
}
