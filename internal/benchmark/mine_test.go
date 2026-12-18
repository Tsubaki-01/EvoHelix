package benchmark

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/Tsubaki-01/EvoHelix/test/fakes/mockoptimizer"
)

func TestMaskPII(t *testing.T) {
	for in, want := range map[string]string{
		"phone +86 13800138000":                             "phone [phone]",
		"+8613800138000 and 138-0013-8000":                  "[phone] and [phone]",
		"证件11010519491231002X 110105194912310021":           "证件[id_number] [id_number]",
		"a+b@example.co.uk":                                 "[email]",
		"sk-test_ABC123 eyJhbGciOiJIUzI1NiJ9.e30.signature": "[redacted] [redacted]",
		"Bearer abc.123":                                    "Bearer [redacted]",
		`{"password":"secret word","token":"abc"}`:          `{"password":"[redacted]","token":"[redacted]"}`,
		"api_key=123 secret:foo access-token=bar":           "api_key=[redacted] secret:[redacted] access-token=[redacted]",
		"Order ABC-42 is ready":                             "Order ABC-42 is ready",
	} {
		if got := MaskPII(in); got != want {
			t.Errorf("MaskPII(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestTrainingSplit(t *testing.T) {
	for i := range 1000 {
		input := fmt.Sprintf("order %d [email]", i)
		want := crc32.ChecksumIEEE([]byte(input))%5 == 0
		if IsTrainingSplit(fmt.Sprintf("   ORDER\t%d   person@mail.com", i)) != want {
			t.Fatal(input)
		}
	}
}

func clickHouseRows(t *testing.T, rows string) *storage.ClickHouse {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		for _, clause := range []string{"FROM traces", "FROM trace_evaluations", "argMax(rubric_results, evaluated_at)", "semantic_fail = 1", "evaluated_at >=", "loop_detected = 1", "event_type = 'feedback'", "signal_type != ''", "signal_value <= 0", "correction_text", "latency_ms >=", "JSONExtractArrayRaw(tools)", "FORMAT JSONEachRow"} {
			if !strings.Contains(string(q), clause) {
				t.Errorf("missing %s in %s", clause, q)
			}
		}
		io.WriteString(w, rows)
	}))
	t.Cleanup(srv.Close)
	return storage.NewClickHouse(storage.ClickHouseConfig{URL: srv.URL}, srv.Client())
}

func TestScanBadcases(t *testing.T) {
	ck := clickHouseRows(t, `{"trace_id":"late","event_type":"request_finished","input":"original","error_type":"old","recent":0}
{"trace_id":"late","event_type":"feedback","signal_type":"LIKE","error_type":"LIKE","recent":1}
{"trace_id":"up","event_type":"feedback","signal_value":1,"recent":1}
{"trace_id":"late","event_type":"feedback","signal_type":"correction","correction_text":"try again","recent":1}
{"trace_id":"tool","event_type":"request_finished","tools":"[{\"name\":\"read\",\"status\":502},{\"name\":\"write\",\"error_type\":\"timeout\"}]","recent":1}
{"trace_id":"slow","event_type":"request_finished","slow":1,"recent":1}
{"trace_id":"loop","event_type":"request_finished","loop_detected":1,"recent":1}
{"trace_id":"judge","event_type":"request_finished","semantic_fail":1,"recent":0}
{"trace_id":"bad","event_type":"request_finished","status":"error","recent":1}
{"trace_id":"good","event_type":"request_finished","status":"ok","recent":1}`)
	rows, err := ScanBadcases(context.Background(), ck, 60, 100)
	if err != nil || len(rows) != 7 {
		t.Fatal(rows, err)
	}
	if rows[0].Input != "original" || rows[0].CorrectionText != "try again" || rows[0].SignalType != "correction" {
		t.Fatal(rows[0])
	}
	var got []string
	for _, b := range rows {
		got = append(got, b.ErrorType+"/"+b.ToolName)
	}
	if !slices.Equal(got, []string{"feedback/", "tool_error/read", "timeout/write", "slow/", "loop_detected/", "semantic_fail/", "request_error/"}) {
		t.Fatal(got)
	}
	for _, bad := range []string{"{", `{"trace_id":"bad","event_type":"request_finished","tools":"invalid","recent":1}`} {
		if _, err := ScanBadcases(context.Background(), clickHouseRows(t, bad), 60, 100); err == nil {
			t.Fatal("accepted", bad)
		}
	}
}

type countedInputs struct {
	memoryObjects
	reads int
}

func (m *countedInputs) Get(ctx context.Context, key string) ([]byte, error) {
	m.reads++
	return m.memoryObjects.Get(ctx, key)
}

func TestMineReadsInputOnce(t *testing.T) {
	objects := &countedInputs{memoryObjects: memoryObjects{"obj": []byte("user@demo.org")}}
	s := Service{Objects: objects, ClickHouse: clickHouseRows(t, `{"trace_id":"a","event_type":"request_finished","input_ref":"obj","semantic_fail":1,"recent":1,"error_type":"timeout"}`)}
	report, err := s.Mine(context.Background(), protocol.MineRequest{})
	if err != nil || report.TotalScanned != 2 || objects.reads != 1 || report.Clusters[0].RepresentativeInput != "[email]" {
		t.Fatal(report, objects.reads, err)
	}
	s.EmbeddingModel = "embed"
	if _, err := s.Mine(context.Background(), protocol.MineRequest{}); err == nil || err.Error() != "embedding client not configured" {
		t.Fatal(err)
	}
}

func TestMineFreezeAndTrigger(t *testing.T) {
	var rows strings.Builder
	req := protocol.MineRequest{WindowSeconds: 120, ParentVersion: "base", DatasetVersion: "visible", JudgeVersion: "j1", SealedDatasetRef: "holdout", Annotations: map[string]protocol.CaseAnnotation{}}
	var training, eval []string
	for i := range 100 {
		id := fmt.Sprintf("trace-%d", i)
		input := fmt.Sprintf("order %d a@example.com", i)
		fmt.Fprintf(&rows, `{"trace_id":%q,"event_type":"request_finished","input":%q,"error_type":"timeout","tool_name":"read","recent":1}`+"\n", id, input)
		req.Annotations[id] = protocol.CaseAnnotation{CaseID: "case-" + id, Oracle: protocol.Oracle{Expected: "ok"}}
		if IsTrainingSplit(input) {
			training = append(training, id)
		} else {
			eval = append(eval, id)
		}
	}
	rows.WriteString(`{"trace_id":"trace-0","event_type":"request_finished","input":"order 0 a@example.com","semantic_fail":1,"recent":1}
{"trace_id":"new","event_type":"feedback","signal_type":"fix","input":"call 13800138000","correction_text":"use b@example.com","recent":1}`)
	frozen := make(chan protocol.Dataset, 1)
	scheduler := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "PUT" || r.URL.Path != "/v2/datasets/visible" {
			t.Errorf("scheduler: %s %s", r.Method, r.URL)
		}
		var d protocol.Dataset
		if err := json.NewDecoder(r.Body).Decode(&d); err != nil {
			t.Error(err)
		}
		frozen <- d
	}))
	defer scheduler.Close()
	mock := &mockoptimizer.Optimizer{}
	optimizer := httptest.NewServer(mock.Handler())
	defer optimizer.Close()
	objects := memoryObjects{}
	s := &Service{ClickHouse: clickHouseRows(t, rows.String()), Objects: objects,
		Scheduler: HTTPSchedulerClient{BaseURL: scheduler.URL + "/", Client: scheduler.Client()},
		Optimizer: HTTPOptimizerClient{BaseURL: optimizer.URL + "/", Client: optimizer.Client()}, MinTriggerCount: 102,
		PlatformEndpoints: protocol.PlatformEndpoints{SchedulerURL: scheduler.URL, BenchmarkURL: "http://benchmark", ReleaseURL: "http://release"}}
	report, err := s.Mine(context.Background(), req)
	if err != nil || report.TotalScanned != 102 || len(report.Clusters) != 3 || report.Clusters[0].Count != 100 || report.TriageAdded != 1 || !report.Triggered || report.TriggerID == "" || report.DatasetVersion != "visible" {
		t.Fatalf("%+v %v", report, err)
	}
	if !slices.Equal(report.TrainingSplit, training) || !slices.Equal(report.EvalSplit, eval) || len(training) < 10 || len(training) > 30 {
		t.Fatal(report)
	}
	if len(frozen) != 1 {
		t.Fatal("missing dataset")
	}
	d := <-frozen
	if len(d.Cases) != len(eval) || d.JudgeVersion != "j1" {
		t.Fatal(d)
	}
	for i, c := range d.Cases {
		if c.ID != "case-"+eval[i] || c.SourceTraceID != eval[i] || !strings.Contains(c.Input, "[email]") || c.Oracle.Expected != "ok" {
			t.Fatal(c)
		}
	}
	calls := mock.Triggers()
	if len(calls) != 1 {
		t.Fatal(calls)
	}
	tr := calls[0]
	if tr.TriggerID != report.TriggerID || tr.TriggeredAt.IsZero() || tr.Reason == "" || tr.VisibleDatasetVersion != "visible" || tr.SealedDatasetRef != "holdout" || tr.ParentVersion != "base" || tr.PlatformEndpoints != s.PlatformEndpoints || len(tr.ClusterSummary) != 3 || strings.Contains(tr.ClusterSummary[0].RepresentativeInput, "@") {
		t.Fatal(tr)
	}
	leads, err := s.ListTriage(context.Background(), "pending")
	if err != nil || len(leads) != 1 || leads[0].Input != "call [phone]" || leads[0].CorrectionText != "use [email]" {
		t.Fatal(leads, err)
	}
	if _, err := s.DecideTriage(context.Background(), leads[0].ID, "rejected", nil); err != nil {
		t.Fatal(err)
	}
	req.DatasetVersion = ""
	s.MinTriggerCount = 103
	if again, err := s.Mine(context.Background(), req); err != nil || again.TriageAdded != 0 || again.Triggered || len(mock.Triggers()) != 1 || len(frozen) != 0 {
		t.Fatal(again, err)
	}
	if decided, err := s.ListTriage(context.Background(), "rejected"); err != nil || len(decided) != 1 {
		t.Fatal(decided, err)
	}
	req.TriggerOptimizer = true
	if again, err := s.Mine(context.Background(), req); err != nil || !again.Triggered || len(mock.Triggers()) != 2 {
		t.Fatal(again, err)
	}
}

func TestPeriodicMining(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := make(chan protocol.OptimizeTriggerRequest, 1)
	mock := &mockoptimizer.Optimizer{OnTrigger: func(_ context.Context, req protocol.OptimizeTriggerRequest) (protocol.OptimizeTriggerResponse, error) {
		ch <- req
		return protocol.OptimizeTriggerResponse{Accepted: true}, nil
	}}
	srv := httptest.NewServer(mock.Handler())
	defer srv.Close()
	objects := memoryObjects{"bodies/1": []byte("call 13800138000")}
	s := &Service{ClickHouse: clickHouseRows(t, `{"trace_id":"id","event_type":"request_finished","input_ref":"bodies/1","input_state":"object","error_type":"timeout","recent":1}`), Objects: objects, Optimizer: HTTPOptimizerClient{BaseURL: srv.URL, Client: srv.Client()}, MinTriggerCount: 1}
	route := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/route" {
			t.Error(r.URL)
		}
		fmt.Fprint(w, `{"stable_version":"v2"}`)
	}))
	defer route.Close()
	s.Release = HTTPReleaseClient{BaseURL: route.URL, Client: route.Client()}
	done := make(chan struct{})
	go func() { defer close(done); s.RunPeriodicScan(ctx, time.Minute, "v1", "secret") }()
	select {
	case req := <-ch:
		if req.ParentVersion != "v2" || req.SealedDatasetRef != "secret" || req.ClusterSummary[0].RepresentativeInput != "call [phone]" {
			t.Fatal(req)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("first scan did not run")
	}
	cancel()
	<-done
	if len(objects) != 2 {
		t.Fatal(objects)
	}
}

func TestMineHTTPFailures(t *testing.T) {
	mock := &mockoptimizer.Optimizer{}
	optimizer := httptest.NewServer(mock.Handler())
	defer optimizer.Close()
	scheduler := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "dataset exists", http.StatusConflict)
	}))
	defer scheduler.Close()
	s := &Service{
		Objects:    memoryObjects{},
		ClickHouse: clickHouseRows(t, `{"trace_id":"t","input":"order 1","event_type":"request_finished","error_type":"timeout","recent":1}`),
		Scheduler:  HTTPSchedulerClient{BaseURL: scheduler.URL},
		Optimizer:  HTTPOptimizerClient{BaseURL: optimizer.URL},
	}
	h := s.Handler()
	call(t, h, "POST", "/v2/benchmark/mine", `{"window_seconds":-1}`, 400)
	const body = `{"dataset_version":"d","annotations":{"t":{"oracle":{"expected":"ok"}}},"trigger_optimizer":true}`
	call(t, h, "POST", "/v2/benchmark/mine", body, 409)
	if len(mock.Triggers()) != 0 {
		t.Fatal("triggered after failed freeze")
	}
	s.Optimizer = HTTPOptimizerClient{BaseURL: scheduler.URL}
	call(t, h, "POST", "/v2/benchmark/mine", `{"annotations":{"t":{"oracle":{"expected":"ok"}}},"trigger_optimizer":true}`, 409)
}

func TestFailedRubrics(t *testing.T) {
	rows, err := ScanBadcases(context.Background(), clickHouseRows(t, `{"trace_id":"r","event_type":"request_finished","semantic_fail":1,"rubric_results":"[{\"id\":\"ok\",\"passed\":true},{\"id\":\"first\",\"evidence\":\"missing\"},{\"id\":\"second\",\"evidence\":\"late\"}]"}`), 60, 100)
	if err != nil || len(rows) != 1 || rows[0].FailedRubricID != "first" || rows[0].FailureContext != "first: missing | second: late" {
		t.Fatal(rows, err)
	}
}

func TestApprovedMining(t *testing.T) {
	ctx := context.Background()
	s := Service{Objects: memoryObjects{}, ClickHouse: clickHouseRows(t, `{"trace_id":"current","input":"one","recent":1,"error_type":"timeout"}`)}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var d protocol.Dataset
		if err := json.NewDecoder(r.Body).Decode(&d); err != nil {
			t.Error(err)
		}
		for _, c := range d.Cases {
			if c.Oracle.Expected != "ok" {
				t.Error(c)
			}
		}
	}))
	defer srv.Close()
	s.Scheduler = HTTPSchedulerClient{BaseURL: srv.URL, Client: srv.Client()}
	for _, id := range []string{"current", "old"} {
		_, err := s.UpsertTriage(ctx, protocol.TriageItem{ID: id, TraceID: id, Input: id, Status: "approved", Oracle: &protocol.Oracle{Expected: "ok"}})
		if err != nil {
			t.Fatal(err)
		}
	}
	r, err := s.Mine(ctx, protocol.MineRequest{DatasetVersion: "d"})
	if err != nil || r.TriageAdded != 0 || r.TotalScanned != 1 || len(r.TrainingSplit)+len(r.EvalSplit) != 2 || r.DatasetVersion != "d" {
		t.Fatal(r, err)
	}
}
