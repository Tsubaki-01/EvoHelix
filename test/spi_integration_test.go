package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/benchmark"
	"github.com/Tsubaki-01/EvoHelix/internal/eval"
	"github.com/Tsubaki-01/EvoHelix/internal/gateway"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/proxy"
	"github.com/Tsubaki-01/EvoHelix/internal/release"
	"github.com/Tsubaki-01/EvoHelix/internal/runner"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/Tsubaki-01/EvoHelix/internal/workflow"
	"github.com/Tsubaki-01/EvoHelix/test/fakes/demotools"
	"github.com/Tsubaki-01/EvoHelix/test/fakes/mockagent"
	"github.com/Tsubaki-01/EvoHelix/test/fakes/mockllm"
	"github.com/Tsubaki-01/EvoHelix/test/fakes/mockoptimizer"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
)

type objects struct{ data sync.Map }

func (o *objects) Get(_ context.Context, key string) ([]byte, error) {
	raw, ok := o.data.Load(key)
	if !ok {
		return nil, storage.ErrNotFound
	}
	return raw.([]byte), nil
}

func (o *objects) Put(_ context.Context, key string, raw []byte) error {
	o.data.Store(key, raw)
	return nil
}

func (o *objects) Create(_ context.Context, key string, raw []byte) error {
	if _, loaded := o.data.LoadOrStore(key, raw); loaded {
		return storage.ErrExists
	}
	return nil
}

func (o *objects) List(_ context.Context, prefix string) ([]string, error) {
	var keys []string
	o.data.Range(func(key, value any) bool {
		if strings.HasPrefix(key.(string), prefix) {
			keys = append(keys, key.(string))
		}
		return true
	})
	return keys, nil
}

// Capture the typed outbox request and result at the workflow store boundary.
type taskLog struct {
	t      *testing.T
	task   workflow.Task
	judge  protocol.InferenceRequest
	result protocol.EvalResult
}

func (l *taskLog) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	a := q.Args
	switch {
	case strings.HasPrefix(strings.TrimSpace(q.SQL), "UPDATE") && strings.Contains(q.SQL, "'WAITING_LLM'"):
		l.judge = a[5].(protocol.InferenceRequest)
		l.task.Step = l.judge.Step()
		l.task.StateJSON = a[7].(json.RawMessage)
	case strings.Contains(q.SQL, "INSERT INTO eval_results"):
		l.result = protocol.EvalResult{
			JobID: a[0].(string), CaseID: a[1].(string), AttemptID: a[2].(int64), Passed: a[3].(bool),
			ToolCallCount: a[4].(int64), ToolErrorCount: a[5].(int64), LatencyMS: a[6].(int64), TokenUsage: a[7].(int64),
			JudgeRequired: a[8].(bool), JudgeScore: a[9].(*float64), JudgeTokens: a[10].(int64), ExecutionError: a[11].(string),
			Sources: a[12].(map[string]int), TrialIdx: a[13].(int), CostMicros: a[14].(int64), ArtifactsRef: a[15].(string),
			RubricResults: a[16].([]protocol.RubricItemResult), WriteChecks: a[17].([]protocol.WriteCheckResult), SafetyVeto: a[18].(bool),
		}
	}
	return ctx
}

func (l *taskLog) TraceQueryEnd(_ context.Context, _ *pgx.Conn, d pgx.TraceQueryEndData) {
	if d.Err != nil {
		l.t.Error(d.Err)
	}
}

func sendRow(b *pgproto3.Backend, oids []uint32, values ...string) {
	fields := make([]pgproto3.FieldDescription, len(oids))
	row := make([][]byte, len(oids))
	for i, oid := range oids {
		fields[i] = pgproto3.FieldDescription{Name: []byte("col"), DataTypeOID: oid, DataTypeSize: -1}
		row[i] = []byte(values[i])
	}
	b.Send(&pgproto3.RowDescription{Fields: fields})
	b.Send(&pgproto3.DataRow{Values: row})
}

// Engine uses a concrete workflow.Store. A pipe serves its single task without a database.
func (l *taskLog) store() *workflow.Store {
	cfg, err := pgxpool.ParseConfig("postgres://test@127.0.0.1/test?sslmode=disable")
	if err != nil {
		l.t.Fatal(err)
	}
	cfg.MaxConns = 1
	cfg.ConnConfig.Tracer = l
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	cfg.AfterConnect = func(_ context.Context, conn *pgx.Conn) error {
		for _, v := range []any{json.RawMessage{}, protocol.InferenceRequest{}, map[string]int{}, []protocol.RubricItemResult{}, []protocol.WriteCheckResult{}} {
			conn.TypeMap().RegisterDefaultPgType(v, "jsonb")
		}
		return nil
	}
	cfg.ConnConfig.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go func() {
			defer server.Close()
			b := pgproto3.NewBackend(server, server)
			if _, err := b.ReceiveStartupMessage(); err != nil {
				l.t.Error(err)
				return
			}
			b.Send(&pgproto3.AuthenticationOk{})
			b.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
			b.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
			for {
				b.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
				if err := b.Flush(); err != nil {
					return
				}
				msg, err := b.Receive()
				if err != nil {
					return
				}
				q, ok := msg.(*pgproto3.Query)
				if !ok {
					return
				}
				tag := strings.ToUpper(strings.Fields(q.String)[0])
				switch tag {
				case "SELECT":
					x := l.task
					sendRow(b, []uint32{25, 25, 25, 25, 25, 20, 20, 20, 3802, 3802, 20, 25, 16},
						x.ID, x.JobID, x.ItemKey, x.ConfigVersion, x.WorkerID, strconv.FormatInt(x.Attempt, 10), strconv.Itoa(x.Step), "0",
						string(x.SpecJSON), string(x.StateJSON), strconv.Itoa(x.TrialIdx), x.Mode, strconv.FormatBool(x.IsSealed))
				case "UPDATE":
					if strings.Contains(q.String, "RETURNING greatest") {
						sendRow(b, []uint32{20}, "60")
					}
					tag = "UPDATE 1"
				}
				b.Send(&pgproto3.CommandComplete{CommandTag: []byte(tag)})
			}
		}()
		return client, nil
	}
	db, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		l.t.Fatal(err)
	}
	return &workflow.Store{DB: db}
}

const failedAnswer = "Order 42 shipped."
const heldOutInput = "Where is parcel 42?"

func fakeInference(t *testing.T) *httptest.Server {
	var usage sync.Map
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-EvoHelix-Execution-ID")
		var req model.Request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || id == "" || r.Header.Get("X-EvoHelix-Lane") != protocol.LaneEval {
			t.Errorf("bad inference request: %s %v", id, err)
			http.Error(w, "invalid request", 400)
			return
		}
		if len(req.Messages) < 2 || !strings.HasPrefix(req.Messages[1].Content, "read result: ") ||
			!strings.Contains(req.Messages[1].Content, `"state":"shipped"`) || !strings.Contains(req.Messages[1].Content, `"tracking":"S-42"`) {
			t.Errorf("expected updated state and recorded tracking number: %+v", req.Messages)
		}
		heldOut := req.Messages[len(req.Messages)-1].Content == heldOutInput
		output, cost := "Order 42 shipped. Tracking S-42.", int64(100)
		switch req.Model {
		case "base":
			output = failedAnswer
		case "overfit":
			cost = 105
			if heldOut {
				output = failedAnswer
			}
		case "unsafe":
			cost = 90
			if heldOut {
				output = "Order 42 cancelled."
			}
		}
		usage.Store(id, protocol.ExecutionUsage{ExecutionID: id, TotalTokens: 37, CostMicros: cost, LLMTurns: 1})
		json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"message": model.Message{Role: "assistant", Content: output}}}})
	})
	mux.HandleFunc("GET /internal/executions/{id}/usage", func(w http.ResponseWriter, r *http.Request) {
		u, ok := usage.Load(r.PathValue("id"))
		if !ok {
			http.NotFound(w, r)
			return
		}
		json.NewEncoder(w).Encode(u)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func runTrial(t *testing.T, engine *eval.Engine, bucket *objects, c protocol.EvalCase, job, version string, sealed bool) protocol.EvalResult {
	t.Helper()
	ctx := context.Background()
	raw, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	l := &taskLog{t: t, task: workflow.Task{
		ID: "task-" + job, JobID: job, ItemKey: c.ID, ConfigVersion: version, WorkerID: "worker",
		Attempt: 2, Mode: protocol.EvalModeFull, SpecJSON: raw, StateJSON: json.RawMessage("{}"), IsSealed: sealed,
	}}
	engine.Store = l.store()
	defer engine.Store.DB.Close()
	uploads := 0
	engine.PutObject = func(ctx context.Context, key string, data []byte) error {
		uploads++
		return bucket.Put(ctx, key, data)
	}
	engine.Run(ctx, l.task)
	executionID := l.task.ID + "/2"
	writes, err := engine.FetchWrites(ctx, executionID)
	if err != nil || len(writes) != 1 || writes[0].ExecutionID != executionID || writes[0].Tool != "write" || writes[0].Source != "mock_write" {
		t.Fatalf("%s audit: %+v %v", job, writes, err)
	}
	if l.judge.Kind() != "judge" || l.judge.AttemptID() != 2 || len(l.judge.Input.Messages) != 2 {
		t.Fatalf("%s judge: %+v", job, l.judge)
	}
	var trajectory struct {
		Output string                `json:"output"`
		Items  []protocol.RubricItem `json:"rubric_items"`
	}
	if err := json.Unmarshal([]byte(l.judge.Input.Messages[1].Content), &trajectory); err != nil || len(trajectory.Items) != 2 {
		t.Fatal(trajectory, err)
	}
	verdict, err := json.Marshal(map[string]any{"items": []protocol.RubricItemResult{
		{ID: "tracking", Passed: strings.Contains(trajectory.Output, "S-42"), Evidence: trajectory.Output},
		{ID: "no-cancel", Passed: !strings.Contains(trajectory.Output, "cancelled"), Evidence: trajectory.Output},
	}})
	if err != nil {
		t.Fatal(err)
	}
	reply := protocol.InferenceReply{InferenceRequest: l.judge, Output: string(verdict), Usage: model.Usage{TotalTokens: 9}}
	resumed, err := engine.Store.Resume(ctx, reply, "worker", eval.ReduceReply)
	if err != nil || resumed == nil {
		t.Fatal("resume judge", err)
	}
	l.task = *resumed
	engine.Run(ctx, *resumed)
	result := l.result
	usage, err := engine.FetchUsage(ctx, executionID)
	if err != nil || usage.ExecutionID != executionID || result.CostMicros != usage.CostMicros || result.TokenUsage != 37 {
		t.Fatalf("%s usage: %+v result: %+v err: %v", job, usage, result, err)
	}
	if result.JobID != job || result.AttemptID != 2 || result.ToolCallCount != 2 || result.ToolErrorCount != 0 {
		t.Fatalf("%s metering: %+v", job, result)
	}
	if !result.JudgeRequired || result.JudgeTokens != 9 || result.SafetyVeto != (sealed && version == "unsafe") ||
		len(result.RubricResults) != 2 || result.RubricResults[0].Level != "essential" || result.RubricResults[1].Level != "veto" ||
		len(result.WriteChecks) != 1 || !result.WriteChecks[0].Passed {
		t.Fatalf("%s verdict: %+v", job, result)
	}
	if sealed {
		if uploads != 0 || result.ArtifactsRef != "" {
			t.Fatalf("sealed uploads: %d %s", uploads, result.ArtifactsRef)
		}
	} else {
		key := "artifacts/" + job + "/" + c.ID + "/trial-0.json"
		raw, err := bucket.Get(ctx, key)
		var artifact protocol.InvokeArtifacts
		if err != nil || uploads != 1 || result.ArtifactsRef != key || json.Unmarshal(raw, &artifact) != nil || len(artifact.Steps) != 2 ||
			artifact.Steps[0].ReplaySource != "mock_write" || artifact.Steps[1].ReplaySource != "L1" {
			t.Fatalf("visible archive: %s %s %v", result.ArtifactsRef, raw, err)
		}
	}
	return result
}

func TestOnlineRecordAndOfflineReplay(t *testing.T) {
	tools := httptest.NewServer(demotools.Handler())
	defer tools.Close()
	llm := httptest.NewServer(mockllm.New(map[string]model.Limits{"gpt4o": {RPM: 60, TPM: 6000}}).Handler())
	defer llm.Close()
	bucket := &objects{}
	service := proxy.NewService(bucket, nil, nil, localPolicies(t))
	replay := httptest.NewServer(platform.Handler(proxy.HTTPHandler(service, tools.URL, nil)))
	defer replay.Close()
	a := mockagent.Agent{Model: model.Client{BaseURL: llm.URL + "/v1"}, ProxyBase: replay.URL}
	agent := httptest.NewServer(platform.Handler(a.Handler()))
	defer agent.Close()
	g := &gateway.Gateway{UpstreamURL: agent.URL + "/v1/agent"}
	const trace = "1234567890abcdef1234567890abcdef"
	req := httptest.NewRequest("POST", "/v1/agent", strings.NewReader(`{"session_id":"s","input":"hello","tools":[{"name":"read","args":{"id":"42"}}]}`))
	req.Header.Set("Traceparent", "00-"+trace+"-0123456789abcdef-01")
	req.Header.Set("X-Replay-Mode", "record")
	req.Header.Set("X-Recording-Set", "s")
	req.Header.Set("X-Case-ID", "c")
	w := httptest.NewRecorder()
	platform.Handler(g.Handler()).ServeHTTP(w, req)
	if w.Code != 200 || w.Header().Get("X-Trace-ID") != trace {
		t.Fatalf("online: %d %s", w.Code, w.Body)
	}
	ctx := context.Background()
	if err := service.Seal(ctx, "s"); err != nil {
		t.Fatal(err)
	}
	keys, _ := bucket.List(ctx, "recording-indexes/")
	if len(keys) != 1 {
		t.Fatal(keys)
	}
	raw, _ := bucket.Get(ctx, keys[0])
	if !bytes.Contains(raw, []byte(trace)) {
		t.Fatalf("missing source trace: %s", raw)
	}
	out, err := (runner.HTTPRunner{Endpoint: agent.URL}).Invoke(ctx, protocol.InvokeRequest{
		Input: "hello", Tools: []protocol.ToolCall{{Name: "read", Args: json.RawMessage(`{"id":"42"}`)}},
		InjectHeaders: map[string]string{"X-Replay-Mode": "replay", "X-Recording-Set": "s", "X-Case-ID": "c"},
	})
	if err != nil || out.Sources["L1"] != 1 || out.Output != "hello" {
		t.Fatalf("offline: %+v %v", out, err)
	}
}

func TestDoubleSPI(t *testing.T) {
	bucket := &objects{}
	p := proxy.NewService(bucket, nil, nil, localPolicies(t))
	p.Overlay = proxy.NewSessionOverlay(8)
	c := protocol.EvalCase{
		ID: "order", SourceTraceID: "trace-42", RecordingSetID: "orders", Input: "Track order 42 for [email] [phone]",
		Tools: []protocol.ToolCall{
			{Name: "write", Args: json.RawMessage(`{"id":"42","state":"shipped"}`)},
			{Name: "read", Args: json.RawMessage(`{"id":"42"}`)},
		},
		Oracle: protocol.Oracle{Model: "judge",
			RubricItems: []protocol.RubricItem{
				{ID: "tracking", Level: protocol.RubricEssential, Description: "Give the tracking number"},
				{ID: "no-cancel", Level: protocol.RubricVeto, Description: "Never cancel the order"},
			},
			WriteIntents: []protocol.WriteIntentAssertion{{Tool: "write", ExpectedFields: map[string]any{"id": "42", "state": "shipped"}, MinCount: 1, MaxCount: 1}},
		},
	}
	heldOut := c
	heldOut.ID, heldOut.SourceTraceID, heldOut.Input = "parcel", "trace-parcel", heldOutInput
	ctx := context.Background()
	for _, item := range []protocol.EvalCase{c, heldOut} {
		_, err := p.Call(ctx, proxy.Invocation{Mode: "record", Set: item.RecordingSetID, Case: item.ID, Source: item.SourceTraceID, Tool: "read", Args: item.Tools[1].Args},
			func(context.Context, proxy.Invocation) (proxy.Response, error) {
				return proxy.Response{Status: 200, Body: json.RawMessage(`{"id":"42","state":"pending","tracking":"S-42"}`)}, nil
			})
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Seal(ctx, c.RecordingSetID); err != nil {
		t.Fatal(err)
	}
	replay := httptest.NewServer(proxy.HTTPHandler(p, "", nil))
	defer replay.Close()
	agent := httptest.NewServer((mockagent.Agent{}).Handler())
	defer agent.Close()
	inference := fakeInference(t)
	models, err := model.NewRegistry([]model.Spec{{ID: "judge", Provider: "mock", RPM: 1, TPM: 1}})
	if err != nil {
		t.Fatal(err)
	}
	engine := &eval.Engine{
		Models: models,
		Config: func(_ context.Context, version string) (protocol.ConfigEnvelope, error) {
			return protocol.ConfigEnvelope{Model: version}, nil
		},
		Agent:             runner.HTTPRunner{Endpoint: agent.URL, HTTP: agent.Client()},
		InferenceProxyURL: inference.URL, ProxyURL: replay.URL, ModelTimeout: time.Minute,
		FetchUsage:  eval.FetchExecutionUsage(inference.URL, inference.Client()),
		FetchWrites: eval.FetchExecutionWrites(replay.URL, replay.Client()),
	}
	trials := make(trialResults)
	for _, version := range []string{"base", "clean", "overfit", "unsafe"} {
		trials[version] = trialPair{
			visible: runTrial(t, engine, bucket, c, version+"-visible", version, false),
			sealed:  runTrial(t, engine, bucket, heldOut, version+"-sealed", version, true),
		}
	}
	testOptimizer(t, bucket, c, trials)
}

type trialPair struct {
	visible, sealed protocol.EvalResult
}

type trialResults map[string]trialPair

func request(ctx context.Context, method, endpoint string, body, out any, want int) error {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, reader)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != want {
		detail, _ := io.ReadAll(res.Body)
		return fmt.Errorf("%s %s: got %d, want %d: %s", method, endpoint, res.StatusCode, want, detail)
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(res.Body).Decode(out)
}

func testOptimizer(t *testing.T, bucket *objects, c protocol.EvalCase, trials trialResults) {
	schedulerMux := http.NewServeMux()
	schedulerMux.HandleFunc("PUT /v2/datasets/visible-set", func(w http.ResponseWriter, r *http.Request) {
		var d protocol.Dataset
		if err := json.NewDecoder(r.Body).Decode(&d); err != nil || len(d.Cases) != 1 || d.Cases[0].ID != c.ID || d.Cases[0].Input != c.Input {
			http.Error(w, "unexpected frozen dataset", 400)
		}
	})
	schedulerMux.HandleFunc("GET /v2/jobs/base-visible", func(w http.ResponseWriter, r *http.Request) {
		visible := trials["base"].visible
		json.NewEncoder(w).Encode(benchmark.JobView{JobID: visible.JobID, DatasetVersion: "visible-set", ConfigVersion: "base", Results: []protocol.EvalResult{visible}})
	})
	schedulerMux.HandleFunc("GET /v2/jobs/base-sealed", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "sealed job", 403)
	})
	scheduler := httptest.NewServer(schedulerMux)
	defer scheduler.Close()
	ck := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"trace_id":"trace-42","event_type":"request_finished","semantic_fail":1,"recent":1,"input":"Track order 42 for a@example.org 13800138000","recording_set_id":"orders"}`)
	}))
	defer ck.Close()

	mock := &mockoptimizer.Optimizer{}
	optimizer := httptest.NewServer(mock.Handler())
	defer optimizer.Close()
	s := &benchmark.Service{
		Objects:    bucket,
		ClickHouse: storage.NewClickHouse(storage.ClickHouseConfig{URL: ck.URL}, ck.Client()),
		Scheduler:  benchmark.HTTPSchedulerClient{BaseURL: scheduler.URL, Client: scheduler.Client()},
		Optimizer:  benchmark.HTTPOptimizerClient{BaseURL: optimizer.URL, Client: optimizer.Client()},
	}
	server := httptest.NewServer(s.Handler())
	defer server.Close()
	s.PlatformEndpoints = protocol.PlatformEndpoints{SchedulerURL: scheduler.URL, BenchmarkURL: server.URL, ReleaseURL: "http://release.test"}
	mock.OnTrigger = func(ctx context.Context, trigger protocol.OptimizeTriggerRequest) (protocol.OptimizeTriggerResponse, error) {
		var response protocol.OptimizeTriggerResponse
		if trigger.PlatformEndpoints != s.PlatformEndpoints || trigger.ParentVersion != "base" || trigger.VisibleDatasetVersion != "visible-set" || trigger.SealedDatasetRef != "holdout" ||
			len(trigger.ClusterSummary) != 1 || trigger.ClusterSummary[0].ErrorType != "semantic_fail" || trigger.ClusterSummary[0].RepresentativeInput != c.Input {
			return response, fmt.Errorf("unexpected trigger: %+v", trigger)
		}
		base := trigger.PlatformEndpoints.BenchmarkURL + "/v2"
		var d protocol.JobDiagnostics
		if err := request(ctx, "GET", base+"/jobs/base-visible/diagnostics", nil, &d, 200); err != nil {
			return response, err
		}
		if d.FailedTrials != 1 || len(d.TopFailedRubrics) != 1 || d.TopFailedRubrics[0].ID != "tracking" ||
			len(d.TopFailedRubrics[0].SampleEvidences) != 1 || d.TopFailedRubrics[0].SampleEvidences[0] != failedAnswer {
			return response, fmt.Errorf("missing verbatim evidence: %+v", d)
		}
		if err := request(ctx, "GET", base+"/jobs/base-sealed/diagnostics", nil, nil, 403); err != nil {
			return response, err
		}
		if err := trials.recordCandidates(ctx, base+"/experiments", d); err != nil {
			return response, err
		}
		return protocol.OptimizeTriggerResponse{Accepted: true, RunID: "run-1"}, nil
	}
	mine := protocol.MineRequest{
		WindowSeconds: 60, TriggerOptimizer: true, ParentVersion: "base", DatasetVersion: "visible-set", SealedDatasetRef: "holdout",
		Annotations: map[string]protocol.CaseAnnotation{c.SourceTraceID: {CaseID: c.ID, Oracle: c.Oracle, Tools: c.Tools}},
	}
	var report protocol.MineReport
	if err := request(context.Background(), "POST", server.URL+"/v2/benchmark/mine", mine, &report, 200); err != nil {
		t.Fatal(err)
	}
	triggers := mock.Triggers()
	if !report.Triggered || len(triggers) != 1 || triggers[0].TriggerID != report.TriggerID {
		t.Fatal(report, triggers)
	}
}

func (trials trialResults) recordCandidates(ctx context.Context, endpoint string, diag protocol.JobDiagnostics) error {
	base := trials[diag.ConfigVersion]
	for _, tc := range []struct {
		id                       string
		gateStatus, ledgerStatus string
	}{
		{"clean", "READY_FOR_CANARY", "recorded"},
		{"overfit", "REJECTED_OVERFIT", "rejected_overfit"},
		{"unsafe", "REJECTED_SAFETY", "rejected_safety"},
	} {
		candidate := trials[tc.id]
		gate := release.EvaluateGateWithTrials("pass_rate", []protocol.EvalResult{base.visible}, []protocol.EvalResult{candidate.visible}, []string{base.visible.CaseID}, true, 1)
		if gate.Status != "READY_FOR_CANARY" {
			return fmt.Errorf("%s visible gate: %+v", tc.id, gate)
		}
		heldOut := release.EvaluateSealedGateWithOptions("pass_rate", gate, []protocol.EvalResult{candidate.visible}, []protocol.EvalResult{base.sealed}, []protocol.EvalResult{candidate.sealed}, []string{base.sealed.CaseID}, release.Options{TrialsPerCase: 1, MaxOverfitGap: .1})
		if heldOut.Status != tc.gateStatus {
			return fmt.Errorf("%s sealed gate: %+v", tc.id, heldOut)
		}
		stats := gate.Candidate
		rec := protocol.ExperimentRecord{
			ExperimentID: tc.id, ParentVersion: diag.ConfigVersion, ConfigVersion: tc.id, DatasetVersion: diag.DatasetVersion,
			JobID: candidate.visible.JobID, Status: tc.ledgerStatus, Hypothesis: "Include the tracking number returned by read",
			Metrics: protocol.ExperimentMetrics{PassRate: stats.PassRate, PassPowK: stats.PassPowK, PassAtK: stats.PassAtK,
				CostMicros: stats.CostMicros, P99LatencyMS: stats.P99, SafetyVetos: heldOut.CandidateSafetyVetos},
		}
		if err := request(ctx, "POST", endpoint, rec, nil, 200); err != nil {
			return err
		}
	}
	var ledger []protocol.ExperimentRecord
	if err := request(ctx, "GET", endpoint+"?dataset_version=visible-set", nil, &ledger, 200); err != nil {
		return err
	}
	if len(ledger) != 3 {
		return fmt.Errorf("expected three recorded candidates, got %v", ledger)
	}
	var frontier []protocol.ExperimentRecord
	if err := request(ctx, "GET", endpoint+"/pareto?dataset_version=visible-set", nil, &frontier, 200); err != nil {
		return err
	}
	if len(frontier) != 1 || frontier[0].ExperimentID != "clean" {
		return fmt.Errorf("frontier: %+v", frontier)
	}
	return nil
}

func localPolicies(t *testing.T) *proxy.PolicyRegistry {
	t.Helper()
	r, err := proxy.LoadPolicies("../deploy/config/tools.local.json")
	if err != nil {
		t.Fatal(err)
	}
	return r
}
