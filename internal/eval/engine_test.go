package eval

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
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
				Task: workflow.Task{ID: "task-1", Attempt: 2, JobID: "j", ItemKey: "c", ConfigVersion: "v"},
				Case: protocol.EvalCase{ID: "c", Input: "prompt", SourceTraceID: "trace", RecordingSetID: "set", Tools: []protocol.ToolCall{{Name: "read"}}, Code: code},
			}
			if mode == protocol.EvalModePrefixFork {
				task.Case.PrefixHistory = []model.Message{{Role: "assistant", Content: "before"}}
				task.Case.InputRef = "obj"
				task.Case.Budget = &protocol.InvokeBudget{MaxTurns: 4, TimeoutSeconds: 20, MaxCostMicros: 99}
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
					if key != "obj" {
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
				if req.ExecutionID != "task-1/2" || req.Mode != mode || req.Input != wantInput || req.InputRef != task.Case.InputRef ||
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
			if err != nil || verified.CodePassed == nil || !*verified.CodePassed || verified.CostMicros != 12 || code.Files["src"] != "old" || len(code.Files) != 2 {
				t.Fatalf("verified: %+v original=%v err=%v", verified, code.Files, err)
			}
		})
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
			return protocol.InvokeResponse{Status: "budget_exceeded"}, nil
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
	if err != nil || state.ExecutionError != "budget_exceeded" || state.AgentTokens != 30 || state.CostMicros != 25 || resolveStep(task) != stepEvaluate {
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

func TestLostLeaseStopsExecution(t *testing.T) {
	cfg, err := pgxpool.ParseConfig("postgres://test@127.0.0.1/test?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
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
				if !strings.Contains(q.String, "make_interval") || !strings.Contains(q.String, "'30'") {
					t.Errorf("unexpected transition: %s", q.String)
				}
				b.Send(&pgproto3.CommandComplete{CommandTag: []byte("UPDATE 0")})
			}
		}()
		return client, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	e := Engine{Store: &workflow.Store{DB: db}, LeaseInterval: 5 * time.Millisecond,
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
