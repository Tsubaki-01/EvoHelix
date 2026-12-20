package eval

import (
	"context"
	"encoding/json"
	"errors"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/workflow"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestRulesPass(t *testing.T) {
	schema := protocol.Oracle{Schema: json.RawMessage(`{"type":"object","required":["ok"],"properties":{"ok":{"type":"boolean"}}}`)}
	pattern := protocol.Oracle{Pattern: `^item-[0-9]+$`}
	exact := protocol.Oracle{Expected: "yes"}
	for _, tc := range []struct {
		name                string
		oracle              protocol.Oracle
		output              string
		code, pass, wantErr bool
	}{
		{"regex match", pattern, "item-12", false, true, false},
		{"regex mismatch", pattern, "item-abc", false, false, false},
		{"invalid regex", protocol.Oracle{Pattern: "["}, "x", false, false, true},
		{"schema match", schema, `{"ok":true}`, false, true, false},
		{"schema mismatch", schema, `{"ok":"true"}`, false, false, false},
		{"invalid output JSON", schema, `{"ok":`, false, false, false},
		{"invalid schema", protocol.Oracle{Schema: json.RawMessage(`{`)}, "{}", false, false, true},
		{"exact match", exact, "yes", false, true, false},
		{"exact mismatch", exact, "Yes", false, false, false},
		{"code only", protocol.Oracle{}, "", true, true, false},
		{"structured judge", protocol.Oracle{RubricItems: []protocol.RubricItem{{ID: "a", Level: "essential"}}, Expected: "reference"}, "paraphrase", false, true, false},
		{"writes only", protocol.Oracle{WriteIntents: []protocol.WriteIntentAssertion{{Tool: "save"}}}, "", false, true, false},
		{"no rule", protocol.Oracle{}, "", false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := RulesPass(tc.oracle, tc.output, tc.code)
			if got != tc.pass || (err != nil) != tc.wantErr {
				t.Fatalf("RulesPass = %t, %v", got, err)
			}
		})
	}
}

func TestResolveStep(t *testing.T) {
	code := &protocol.CodeSpec{Command: []string{"run"}}
	for _, tc := range []struct {
		step    int
		code    *protocol.CodeSpec
		failure string
		want    stepKind
	}{
		{0, nil, "", stepInvokeAgent},
		{0, code, "", stepInvokeAgent},
		{1, code, "", stepVerifySandbox},
		{1, code, "timeout", stepEvaluate},
		{1, nil, "", stepEvaluate},
		{2, code, "", stepEvaluate},
		{3, code, "", stepEvaluate},
	} {
		task := execution{Task: workflow.Task{Step: tc.step}, Case: protocol.EvalCase{Tools: make([]protocol.ToolCall, 2), Code: tc.code}, State: CaseState{ExecutionError: tc.failure}}
		if got := resolveStep(task); got != tc.want {
			t.Errorf("step %d: got %d want %d", tc.step, got, tc.want)
		}
	}
}

type agentFunc func(context.Context, protocol.InvokeRequest) (protocol.InvokeResponse, error)

func (f agentFunc) Invoke(ctx context.Context, req protocol.InvokeRequest) (protocol.InvokeResponse, error) {
	return f(ctx, req)
}

func TestInvokeAndVerify(t *testing.T) {
	for _, mode := range []string{protocol.EvalModeFull, protocol.EvalModePrefixFork} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			code := &protocol.CodeSpec{
				Files: map[string]string{"src": "old", "other": "keep"}, ProtectedPaths: []string{"checks/"},
				OverlayFiles: map[string]string{"checks/test": "trusted"}, Profile: "python", Command: []string{"test"}, TimeoutSeconds: 70,
			}
			task := execution{
				Task: workflow.Task{ID: "task-1", Attempt: 2, JobID: "j", ItemKey: "c", ConfigVersion: "v", TrialIdx: 3},
				Case: protocol.EvalCase{ID: "c", Input: "prompt", SourceTraceID: "trace", RecordingSetID: "set", Tools: []protocol.ToolCall{{Name: "read"}}, Code: code},
			}
			if mode == protocol.EvalModePrefixFork {
				task.Case.PrefixHistory = []model.Message{{Role: "assistant", Content: "before"}}
				task.Case.InputRef = "bodies/obj"
				task.Case.Budget = &protocol.InvokeBudget{MaxTurns: 4, TimeoutSeconds: 20, MaxCostMicros: 99}
			} else {
				task.Mode = mode
				task.Case.PrefixHistory = []model.Message{{Role: "user", Content: "history"}}
			}
			usage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" || r.URL.Path != "/internal/executions/task-1/2/usage" {
					t.Errorf("usage: %s %s", r.Method, r.URL.Path)
				}
				io.WriteString(w, `{"execution_id":"task-1/2","total_tokens":41,"cost_micros":12}`)
			}))
			defer usage.Close()
			engine := Engine{ProxyURL: "replay", InferenceProxyURL: usage.URL, AgentTimeout: 80 * time.Second,
				Config: func(_ context.Context, version string) (protocol.ConfigEnvelope, error) {
					if version != "v" {
						t.Fatal(version)
					}
					return protocol.ConfigEnvelope{Model: "model", Payload: json.RawMessage(`{"system":"sys"}`)}, nil
				},
				ReadObject: func(_ context.Context, key string) ([]byte, error) {
					if key != "bodies/obj" {
						t.Fatal(key)
					}
					return []byte("from storage"), nil
				},
				FetchUsage: FetchExecutionUsage(usage.URL+"/", usage.Client()),
			}
			engine.Agent = agentFunc(func(_ context.Context, req protocol.InvokeRequest) (protocol.InvokeResponse, error) {
				headers := map[string]string{
					"X-EvoHelix-Lane": "eval", "X-EvoHelix-Execution-ID": "task-1/2", "X-EvoHelix-Session-ID": "task-1/2",
					"X-Replay-Mode": "replay", "X-Recording-Set": "set", "X-Case-ID": "c",
					"X-Source-Trace": "trace", "X-Execution-ID": "task-1/2",
				}
				wantInput, budget := "prompt", protocol.InvokeBudget{TimeoutSeconds: 80}
				if mode == protocol.EvalModePrefixFork {
					wantInput, budget = "from storage", *task.Case.Budget
					headers["X-EvoHelix-Max-Cost-Micros"] = "99"
				}
				if req.ExecutionID != "task-1/2" || req.TrialIdx != 3 || req.Mode != mode || req.Input != wantInput || req.InputRef != task.Case.InputRef ||
					req.JobID != "j" || req.CaseID != "c" || req.ConfigVersion != "v" || req.ConfigModel != "model" || string(req.ConfigPayload) != `{"system":"sys"}` ||
					req.Endpoints.LLMBaseURL != usage.URL || req.Endpoints.ToolProxyURL != "replay" || req.Budget != budget || !reflect.DeepEqual(req.InjectHeaders, headers) ||
					!reflect.DeepEqual(req.PrefixHistory, task.Case.PrefixHistory) || !reflect.DeepEqual(req.Tools, task.Case.Tools) ||
					!reflect.DeepEqual(req.Workspace, &protocol.WorkspaceSpec{Files: code.Files, ProtectedPaths: code.ProtectedPaths, Profile: "python"}) {
					t.Fatalf("request: %+v", req)
				}
				return protocol.InvokeResponse{Status: "ok", Output: "done", ToolCalls: 2, ToolErrors: 1, Sources: map[string]int{"L1": 2},
					Artifacts: protocol.InvokeArtifacts{PatchFiles: map[string]string{"src": "new", "extra": "added"}}}, nil
			})
			state, err := engine.invokeAgent(ctx, task)
			if err != nil || state.Output != "done" || state.AgentTokens != 41 || state.CostMicros != 12 || state.ToolCalls != 2 || state.ToolErrors != 1 || state.Sources["L1"] != 2 {
				t.Fatalf("invoke: %+v %v", state, err)
			}
			task.State, task.Step = state, 1
			engine.RunCode = func(_ context.Context, spec protocol.SandboxExecSpec) (protocol.SandboxExecResult, error) {
				if spec.ExecutionID != "task-1/2" || spec.Profile != "python" || spec.TimeoutSeconds != 70 || !reflect.DeepEqual(spec.Command, code.Command) ||
					!reflect.DeepEqual(spec.Files, map[string]string{"src": "new", "other": "keep", "extra": "added"}) ||
					!reflect.DeepEqual(spec.ProtectedPaths, code.ProtectedPaths) || !reflect.DeepEqual(spec.OverlayFiles, code.OverlayFiles) {
					t.Fatalf("sandbox: %+v", spec)
				}
				return protocol.SandboxExecResult{Passed: true, Output: "ok"}, nil
			}
			verified, err := engine.verifySandbox(ctx, task)
			if err != nil || verified.CodeResult == nil || !verified.CodeResult.Passed || verified.CostMicros != 12 || code.Files["src"] != "old" || len(code.Files) != 2 {
				t.Fatalf("verified: %+v original=%v err=%v", verified, code.Files, err)
			}
			raw, err := json.Marshal(verified)
			if err != nil || !strings.Contains(string(raw), `"code_result":{`) || strings.Contains(string(raw), "from storage") {
				t.Fatalf("persisted state: %s %v", raw, err)
			}
		})
	}
}

func TestDefaultAgentTimeout(t *testing.T) {
	e := Engine{
		Config: func(context.Context, string) (protocol.ConfigEnvelope, error) { return protocol.ConfigEnvelope{}, nil },
		Agent: agentFunc(func(_ context.Context, req protocol.InvokeRequest) (protocol.InvokeResponse, error) {
			if req.Budget.TimeoutSeconds != 300 {
				t.Fatalf("timeout=%d", req.Budget.TimeoutSeconds)
			}
			return protocol.InvokeResponse{Status: "ok"}, nil
		}),
	}
	if _, err := e.invokeAgent(context.Background(), execution{}); err != nil {
		t.Fatal(err)
	}
}

func TestInvokeFailureIsMetered(t *testing.T) {
	task := execution{Task: workflow.Task{ID: "t", Attempt: 3}, Case: protocol.EvalCase{Code: &protocol.CodeSpec{}}}
	e := Engine{
		AgentTimeout: 500 * time.Millisecond,
		Config:       func(context.Context, string) (protocol.ConfigEnvelope, error) { return protocol.ConfigEnvelope{}, nil },
		Agent: agentFunc(func(_ context.Context, req protocol.InvokeRequest) (protocol.InvokeResponse, error) {
			if req.Budget.TimeoutSeconds != 1 {
				t.Fatalf("timeout=%d", req.Budget.TimeoutSeconds)
			}
			return protocol.InvokeResponse{Status: "budget_exceeded", ToolCalls: 2, ToolErrors: 1, Sources: map[string]int{"L1": 2}, Artifacts: protocol.InvokeArtifacts{GitDiff: "partial"}}, nil
		}),
		FetchUsage: func(_ context.Context, id string) (protocol.ExecutionUsage, error) {
			if id != "t/3" {
				t.Fatal(id)
			}
			return protocol.ExecutionUsage{CostMicros: 25, TotalTokens: 30}, nil
		},
	}
	state, err := e.invokeAgent(context.Background(), task)
	task.State, task.Step = state, 1
	if err != nil || state.ExecutionError != "budget_exceeded" || state.AgentTokens != 30 || state.CostMicros != 25 || state.ToolCalls != 2 || state.ToolErrors != 1 || state.Sources["L1"] != 2 || state.Artifacts == nil || state.Artifacts.GitDiff != "partial" || resolveStep(task) != stepEvaluate {
		t.Fatalf("failure=%+v err=%v", state, err)
	}
}

func TestDrainTimeout(t *testing.T) {
	w := Worker{}
	if got := w.drainTimeout(); got != 90*time.Second {
		t.Fatalf("default drain timeout=%s", got)
	}
	w.DrainTimeout = 5 * time.Second
	if got := w.drainTimeout(); got != w.DrainTimeout {
		t.Fatalf("configured drain timeout=%s", got)
	}
}

func evalStore(t *testing.T, respond func(string, *pgproto3.Backend)) workflow.Store {
	t.Helper()
	cfg, err := pgxpool.ParseConfig("postgres://test@127.0.0.1/test?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	cfg.MaxConns = 1
	cfg.AfterConnect = func(_ context.Context, conn *pgx.Conn) error {
		for _, v := range []any{json.RawMessage{}, protocol.InferenceRequest{}, protocol.EvalCase{}, protocol.JobSummary{}, protocol.EarlyAbortPolicy{},
			[]protocol.RubricItemResult{}, []protocol.WriteCheckResult{}, map[string]int{}} {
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
				t.Error(err)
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
				respond(strings.TrimSpace(q.String), b)
			}
		}()
		return client, nil
	}
	db, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return workflow.Store{DB: db}
}

func sendEvalRows(b *pgproto3.Backend, types []uint32, rows ...[]string) {
	fields := make([]pgproto3.FieldDescription, len(types))
	for i, oid := range types {
		fields[i] = pgproto3.FieldDescription{Name: []byte("col"), DataTypeOID: oid, DataTypeSize: -1}
	}
	b.Send(&pgproto3.RowDescription{Fields: fields})
	for _, row := range rows {
		values := make([][]byte, len(row))
		for i, value := range row {
			values[i] = []byte(value)
		}
		b.Send(&pgproto3.DataRow{Values: values})
	}
	b.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
}

func TestCorruptTaskRetriedAndFailed(t *testing.T) {
	const state = `{"artifacts_ref":"partial","agent_tokens":"invalid"}`
	var writes []string
	store := evalStore(t, func(q string, b *pgproto3.Backend) {
		switch {
		case strings.HasPrefix(q, "SELECT"):
			sendEvalRows(b, []uint32{25, 25, 25, 25, 25, 20, 20, 20, 3802, 3802, 20, 25, 16},
				[]string{"task", "job", "case", "stable", "w", "3", "0", "2", "{}", state, "0", "full", "f"})
			return
		case strings.HasPrefix(q, "UPDATE"):
			sendEvalRows(b, []uint32{20}, []string{"42"})
			return
		case strings.HasPrefix(q, "INSERT"), strings.EqualFold(q, "commit"):
			writes = append(writes, q)
		}
		b.Send(&pgproto3.CommandComplete{CommandTag: []byte(strings.ToUpper(strings.Fields(q)[0]))})
	})
	store.OnTerminalFail = TerminalFailHook
	e := Engine{Store: &store}
	e.Run(context.Background(), workflow.Task{ID: "task", WorkerID: "w", Attempt: 3, SpecJSON: json.RawMessage(`{}`), StateJSON: json.RawMessage(state)})
	if len(writes) != 2 || !strings.Contains(writes[0], "INSERT INTO eval_results") || !strings.Contains(writes[0], "decode task:") ||
		strings.Contains(writes[0], "partial") || !strings.EqualFold(writes[1], "commit") {
		t.Fatalf("expected committed failure with empty state: %v", writes)
	}
}

func TestLostLeaseStopsExecution(t *testing.T) {
	store := evalStore(t, func(query string, b *pgproto3.Backend) {
		if !strings.Contains(query, "make_interval") || !strings.Contains(query, "'30'") {
			t.Errorf("unexpected transition: %s", query)
		}
		b.Send(&pgproto3.CommandComplete{CommandTag: []byte("UPDATE 0")})
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	e := Engine{Store: &store, LeaseInterval: 5 * time.Millisecond,
		Config: func(context.Context, string) (protocol.ConfigEnvelope, error) { return protocol.ConfigEnvelope{}, nil },
		Agent: agentFunc(func(c context.Context, _ protocol.InvokeRequest) (protocol.InvokeResponse, error) {
			<-c.Done()
			return protocol.InvokeResponse{}, c.Err()
		}),
		RunCode: func(c context.Context, _ protocol.SandboxExecSpec) (protocol.SandboxExecResult, error) {
			<-c.Done()
			return protocol.SandboxExecResult{}, c.Err()
		},
	}
	for _, step := range []int{0, 1} {
		task := execution{Task: workflow.Task{ID: "t", Attempt: 1, WorkerID: "w", Step: step}, Case: protocol.EvalCase{Code: &protocol.CodeSpec{}}}
		if err := e.steps(ctx, task); err != nil || ctx.Err() != nil {
			t.Fatalf("step=%d err=%v parent=%v", step, err, ctx.Err())
		}
	}
}

func TestJudgeTrajectoryAfterFailedRules(t *testing.T) {
	wait := make(chan string, 1)
	store := evalStore(t, func(query string, b *pgproto3.Backend) {
		wait <- query
		b.Send(&pgproto3.CommandComplete{CommandTag: []byte("UPDATE 1")})
	})
	task := execution{
		Task: workflow.Task{ID: "task", Attempt: 2, Step: 2},
		Case: protocol.EvalCase{InputRef: "bodies/obj", Oracle: protocol.Oracle{Pattern: "^wrong$", Model: "other-model", Expected: "reference", Rubric: "instructions",
			WriteIntents: []protocol.WriteIntentAssertion{{Tool: "save"}},
			RubricItems:  []protocol.RubricItem{{ID: "v", Level: "veto", Description: "avoid errors"}}}},
		State: CaseState{Output: "answer", Artifacts: &protocol.InvokeArtifacts{GitDiff: "patch", Messages: []model.Message{{Role: "user", Content: "history"}}, Steps: []protocol.InvokeStep{{Kind: "tool", Tool: "save"}}}},
	}
	models, err := model.NewRegistry([]model.Spec{{ID: "other-model", Provider: "openai", RPM: 1, TPM: 1}})
	if err != nil {
		t.Fatal(err)
	}
	e := Engine{
		Store: &store, Models: models,
		FetchWrites: func(context.Context, string) ([]protocol.WriteIntent, error) { return nil, nil },
		ReadObject: func(_ context.Context, key string) ([]byte, error) {
			if key != "bodies/obj" {
				t.Fatal(key)
			}
			return []byte("question"), nil
		},
	}
	if err := e.evaluateAndFinish(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	query := <-wait
	if !strings.Contains(query, "WAITING_LLM") || !strings.Contains(query, "step_context_json") || !strings.Contains(query, `"write_checks":[{"tool":"save","passed":false`) {
		t.Fatalf("missing durable checks: %s", query)
	}
	_, request, _ := strings.Cut(query, "wait_request")
	_, request, _ = strings.Cut(request, "'")
	var req protocol.InferenceRequest
	if err := json.NewDecoder(strings.NewReader(request)).Decode(&req); err != nil {
		t.Fatal(err)
	}
	if time.Until(req.Deadline) < time.Minute || req.Provider != "openai" || req.ModelID != "other-model" || len(req.Input.Messages) != 2 || !strings.Contains(req.Input.Messages[0].Content, "verbatim") || !strings.Contains(req.Input.Messages[0].Content, "evidence") {
		t.Fatalf("judge request: %+v", req)
	}
	var trajectory map[string]any
	if err := json.Unmarshal([]byte(req.Input.Messages[1].Content), &trajectory); err != nil {
		t.Fatal(err)
	}
	if trajectory["input"] != "question" || trajectory["output"] != "answer" || trajectory["expected"] != "reference" ||
		trajectory["git_diff"] != "patch" || trajectory["rubric"] != "instructions" || trajectory["messages"] == nil ||
		trajectory["steps"] == nil || trajectory["rubric_items"] == nil {
		t.Fatalf("trajectory: %+v", trajectory)
	}
}

func TestResumeUsesStoredWriteChecks(t *testing.T) {
	task := workflow.Task{ID: "t", Attempt: 3, Step: 2, SpecJSON: json.RawMessage(`{"oracle":{"write_intents":[{"tool":"save"}],"rubric":"grade"}}`),
		StateJSON: json.RawMessage(`{"artifacts":{},"write_checks":[{"tool":"save","passed":true}]}`)}
	reply := protocol.InferenceReply{Output: `{"score":1}`}
	reply.SetTaskMeta("t", 3, 2, "judge")
	state, reason := ReduceReply(task, reply)
	if reason != "" {
		t.Fatal(reason)
	}
	task.StateJSON = state
	x, err := decodeTask(task)
	if err != nil {
		t.Fatal(err)
	}
	stop := errors.New("upload")
	e := Engine{
		FetchWrites: func(context.Context, string) ([]protocol.WriteIntent, error) {
			t.Fatal("retrieved writes again after judge resume")
			return nil, nil
		},
		PutObject: func(context.Context, string, []byte) error { return stop },
	}
	if err := e.evaluateAndFinish(context.Background(), x); !errors.Is(err, stop) {
		t.Fatalf("finish: %v", err)
	}
}

func TestWriteLookupAfterReclaim(t *testing.T) {
	task := execution{Task: workflow.Task{ID: "task", Attempt: 1}, Case: protocol.EvalCase{
		Oracle: protocol.Oracle{WriteIntents: []protocol.WriteIntentAssertion{{Tool: "save"}}},
	}}
	unavailable := errors.New("proxy unavailable")
	e := Engine{
		Config: func(context.Context, string) (protocol.ConfigEnvelope, error) { return protocol.ConfigEnvelope{}, nil },
		Agent: agentFunc(func(context.Context, protocol.InvokeRequest) (protocol.InvokeResponse, error) {
			return protocol.InvokeResponse{Status: "ok"}, nil
		}),
		FetchWrites: func(_ context.Context, id string) ([]protocol.WriteIntent, error) {
			if id != "task/1" {
				t.Errorf("looked up %s instead of the agent execution", id)
			}
			return nil, unavailable
		},
	}
	state, err := e.invokeAgent(context.Background(), task)
	if err != nil {
		t.Fatal(err)
	}
	task.State = state
	task.Attempt = 3
	if err := e.evaluateAndFinish(context.Background(), task); !errors.Is(err, unavailable) {
		t.Fatalf("lookup: %v", err)
	}
}

func TestEvaluateWritesAndArtifacts(t *testing.T) {
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.EscapedPath() != "/v2/executions/task%2F2/writes" {
			t.Errorf("request: %s %s", r.Method, r.URL.EscapedPath())
		}
		io.WriteString(w, `[{"tool":"save","args":{"id":3}}]`)
	}))
	defer proxy.Close()
	for _, tc := range []struct {
		name                          string
		sealed, forbidden, veto, pass bool
	}{
		{"visible", false, false, false, true},
		{"sealed", true, false, false, true},
		{"forbidden", false, true, false, false},
		{"zero threshold veto", false, false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			queries := make(chan string, 1)
			store := evalStore(t, func(q string, b *pgproto3.Backend) {
				switch {
				case strings.HasPrefix(q, "SELECT"):
					sendEvalRows(b, []uint32{25, 25, 25, 25, 25, 20, 20, 20, 3802, 3802, 20, 25, 16},
						[]string{"task", "job", "case", "stable", "w", "2", "2", "0", "{}", "{}", "3", "full", strconv.FormatBool(tc.sealed)})
					return
				case strings.HasPrefix(q, "UPDATE"):
					sendEvalRows(b, []uint32{20}, []string{"42"})
					return
				case strings.HasPrefix(q, "INSERT"):
					queries <- q
				}
				b.Send(&pgproto3.CommandComplete{CommandTag: []byte(strings.ToUpper(strings.Fields(q)[0]))})
			})
			var uploads int
			const key = "artifacts/job/case/trial-3.json"
			e := Engine{Store: &store, FetchWrites: FetchExecutionWrites(proxy.URL+"/", proxy.Client()),
				PutObject: func(_ context.Context, k string, data []byte) error {
					uploads++
					if k != key || !strings.Contains(string(data), `"git_diff":"patch"`) {
						t.Errorf("upload %s: %s", k, data)
					}
					return nil
				}}
			task := execution{
				Task:  workflow.Task{ID: "task", JobID: "job", ItemKey: "case", TrialIdx: 3, IsSealed: tc.sealed, Attempt: 2, Step: 2},
				Case:  protocol.EvalCase{ID: "case", Oracle: protocol.Oracle{WriteIntents: []protocol.WriteIntentAssertion{{Tool: "save", Forbidden: tc.forbidden, ExpectedFields: map[string]any{"id": 3}}}}},
				State: CaseState{Artifacts: &protocol.InvokeArtifacts{GitDiff: "patch"}},
			}
			if tc.veto {
				task.Case.Oracle.RubricItems = []protocol.RubricItem{{ID: "v", Level: "veto"}}
				task.Case.Oracle.Threshold = new(float64)
				task.State.JudgeScore = new(float64)
				task.State.SafetyVeto = true
				task.State.RubricResults = []protocol.RubricItemResult{{ID: "v", Level: "veto", Evidence: "failed"}}
			}
			if err := e.evaluateAndFinish(context.Background(), task); err != nil {
				t.Fatal(err)
			}
			q := <-queries
			if tc.sealed && (uploads != 0 || strings.Contains(q, key) || strings.Contains(q, "stale")) || !tc.sealed && (uploads != 1 || !strings.Contains(q, key)) {
				t.Fatalf("uploads=%d, query=%s", uploads, q)
			}
			if !strings.Contains(q, `"tool":"save","passed":`+strconv.FormatBool(!tc.forbidden)) ||
				!strings.Contains(q, "'job' , 'case' , '2' , '"+strconv.FormatBool(tc.pass)[:1]+"'") || !strings.Contains(q, "safety_veto = excluded.safety_veto") {
				t.Fatalf("result: %s", q)
			}
		})
	}
}

func TestVisibleUploadFailure(t *testing.T) {
	failure := errors.New("upload unavailable")
	e := Engine{PutObject: func(context.Context, string, []byte) error { return failure }}
	task := execution{Case: protocol.EvalCase{Oracle: protocol.Oracle{Expected: "ok"}}, State: CaseState{Output: "ok", Artifacts: &protocol.InvokeArtifacts{}}}
	if err := e.evaluateAndFinish(context.Background(), task); !errors.Is(err, failure) {
		t.Fatalf("upload error: %v", err)
	}
}

type explorationSession struct{ closed, exported bool }

func (*explorationSession) ExecURL() string { return "http://worker/v2/sandbox/sessions/task%2F2/exec" }
func (*explorationSession) Token() string   { return "test-token" }
func (s *explorationSession) Close()        { s.closed = true }
func (s *explorationSession) Export(context.Context) (map[string]string, error) {
	s.exported = true
	return map[string]string{"main": "new", "empty": "", "same": "same", "explicit": "workspace"}, nil
}

func TestInteractiveIsolation(t *testing.T) {
	ctx := context.Background()
	code := &protocol.CodeSpec{Interactive: true, Profile: "python", Files: map[string]string{"main": "old", "same": "same", "gone": "old", "explicit": "old", "tests/a": "hidden"}, ProtectedPaths: []string{"tests"}, OverlayFiles: map[string]string{"tests/check": "hidden"}, Command: []string{"verify"}}
	task := execution{Task: workflow.Task{ID: "task", Attempt: 2}, Case: protocol.EvalCase{Code: code}}
	sess := &explorationSession{}
	e := Engine{Config: func(context.Context, string) (protocol.ConfigEnvelope, error) { return protocol.ConfigEnvelope{}, nil },
		Agent: agentFunc(func(_ context.Context, req protocol.InvokeRequest) (protocol.InvokeResponse, error) {
			if req.Endpoints.SandboxExecURL != sess.ExecURL() || req.InjectHeaders["X-EvoHelix-Sandbox-Token"] != sess.Token() {
				t.Fatal("missing sandbox credentials")
			}
			return protocol.InvokeResponse{Status: "ok", Artifacts: protocol.InvokeArtifacts{PatchFiles: map[string]string{"explicit": "agent"}}}, nil
		})}
	if _, err := e.invokeAgent(ctx, task); err == nil || err.Error() != "interactive sandbox session router not configured" {
		t.Fatal(err)
	}
	e.StartSandboxSession = func(_ context.Context, spec protocol.SandboxExecSpec) (SandboxSession, error) {
		if spec.ExecutionID != "task/2" || spec.Profile != "python" || spec.OverlayFiles != nil || spec.LeaseTags["evohelix.io/role"] != "explore" || !reflect.DeepEqual(spec.ProtectedPaths, code.ProtectedPaths) || !reflect.DeepEqual(spec.Files, code.Files) {
			t.Fatal("incorrect exploration inputs")
		}
		return sess, nil
	}
	state, err := e.invokeAgent(ctx, task)
	if err != nil || !sess.closed || !sess.exported {
		t.Fatal("session lifecycle", err)
	}
	if !reflect.DeepEqual(state.Artifacts.DeletedFiles, []string{"gone"}) || !strings.Contains(state.Artifacts.GitDiff, "--- a/gone\n+++ /dev/null\n") {
		t.Fatal(state.Artifacts)
	}
	if !reflect.DeepEqual(state.Artifacts.PatchFiles, map[string]string{"main": "new", "empty": "", "explicit": "agent"}) || !strings.Contains(state.Artifacts.GitDiff, "+++ b/main") {
		t.Fatal(state.Artifacts)
	}
	task.Step, task.State = 1, state
	if resolveStep(task) != stepVerifySandbox {
		t.Fatal("verification skipped")
	}
	e.RunCode = func(_ context.Context, spec protocol.SandboxExecSpec) (protocol.SandboxExecResult, error) {
		if _, ok := spec.Files["gone"]; ok {
			t.Fatal(spec.Files)
		}
		if !sess.closed || spec.Files["main"] != "new" || spec.LeaseTags["evohelix.io/role"] == "explore" || !reflect.DeepEqual(spec.OverlayFiles, code.OverlayFiles) || !reflect.DeepEqual(spec.Command, code.Command) {
			t.Fatal("incorrect verification inputs")
		}
		return protocol.SandboxExecResult{Passed: true, UID: "verification"}, nil
	}
	verified, err := e.verifySandbox(ctx, task)
	if err != nil || verified.CodeResult.UID != "verification" {
		t.Fatal(err)
	}
	for _, transport := range []bool{false, true} {
		sess = &explorationSession{}
		e.Agent = agentFunc(func(context.Context, protocol.InvokeRequest) (protocol.InvokeResponse, error) {
			if transport {
				return protocol.InvokeResponse{}, context.DeadlineExceeded
			}
			return protocol.InvokeResponse{Status: "budget_exceeded"}, nil
		})
		state, err = e.invokeAgent(ctx, task)
		if !sess.closed || sess.exported == transport || (err != nil) != transport || (!transport && state.Artifacts.PatchFiles["main"] != "new") {
			t.Fatal("timeout lifecycle", err)
		}
	}
}

func TestInputRefBoundary(t *testing.T) {
	e := Engine{ReadObject: func(context.Context, string) ([]byte, error) { t.Fatal("unexpected read"); return nil, nil }}
	for _, ref := range []string{"bodies/", "traces/", "datasets/sealed/x", "/bodies/x", `bodies/a\b`, "traces/../x", "bodies/x/.."} {
		c := protocol.EvalCase{ID: "a", InputRef: ref, Oracle: protocol.Oracle{Expected: "x"}}
		if protocol.ValidateDataset(protocol.Dataset{Cases: []protocol.EvalCase{c}}, true) == nil {
			t.Error(ref)
		}
		if _, err := e.caseInput(context.Background(), c); err == nil {
			t.Error(ref)
		}
	}
}

func TestSealedTelemetry(t *testing.T) {
	var logs strings.Builder
	old := slog.Default()
	defer slog.SetDefault(old)
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	spans := tracetest.NewSpanRecorder()
	defer otel.SetTracerProvider(otel.GetTracerProvider())
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	e := Engine{Store: &workflow.Store{}}
	e.Run(ctx, workflow.Task{IsSealed: true, ItemKey: "private-key", SpecJSON: json.RawMessage(`{"case_id":"private-case","source_trace_id":"private-source"}`), StateJSON: json.RawMessage(`{}`)})
	if strings.Contains(logs.String(), "private-") || strings.Count(logs.String(), "[sealed]") != 2 {
		t.Fatal(logs.String())
	}
	got := map[string]string{}
	for _, a := range spans.Ended()[0].Attributes() {
		got[string(a.Key)] = a.Value.AsString()
	}
	if got["case.id"] != "[sealed]" || got["source.trace_id"] != "[sealed]" {
		t.Fatal(got)
	}
}

func TestWorkspaceUnifiedDiff(t *testing.T) {
	var a protocol.InvokeArtifacts
	mergeWorkspace(&a, map[string]string{"main": "one\nold\nend\n", "gone": "bye\n"}, map[string]string{"main": "one\nnew\nend\n", "added": "hi\n"}, nil)
	want := "--- /dev/null\n+++ b/added\n@@ -0,0 +1,1 @@\n+hi\n--- a/main\n+++ b/main\n@@ -2,1 +2,1 @@\n-old\n+new\n--- a/gone\n+++ /dev/null\n@@ -1,1 +0,0 @@\n-bye\n"
	if a.GitDiff != want {
		t.Fatal(a.GitDiff)
	}
}
