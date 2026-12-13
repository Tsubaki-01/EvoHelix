// Package eval executes the durable step-based evaluation state machine
// and manages worker lease heartbeats and graceful shutdown.
package eval

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/runner"
	"github.com/Tsubaki-01/EvoHelix/internal/workflow"
	"github.com/jackc/pgx/v5"
	"github.com/santhosh-tekuri/jsonschema/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type execution struct {
	workflow.Task
	Case  protocol.EvalCase
	State CaseState
}

func decodeTask(task workflow.Task) (execution, error) {
	x := execution{Task: task}
	if err := json.Unmarshal(task.SpecJSON, &x.Case); err != nil {
		return x, err
	}
	err := json.Unmarshal(task.StateJSON, &x.State)
	return x, err
}

type stepKind int

const (
	stepInvokeAgent stepKind = iota
	stepVerifySandbox
	stepEvaluate
)

func resolveStep(task execution) stepKind {
	switch {
	case task.Step == 0:
		return stepInvokeAgent
	case task.Step == 1 && task.Case.Code != nil && task.State.ExecutionError == "":
		return stepVerifySandbox
	default:
		return stepEvaluate
	}
}

func (task execution) executionID() string {
	return fmt.Sprintf("%s/%d", task.ID, task.Attempt)
}

// Engine executes individual durable steps for an evaluation task.
type Engine struct {
	Store             *workflow.Store
	Models            *model.Registry
	Config            func(ctx context.Context, version string) (protocol.ConfigEnvelope, error)
	ReadObject        func(ctx context.Context, key string) ([]byte, error)
	Agent             runner.TargetAgent
	InferenceProxyURL string
	AgentTimeout      time.Duration
	LeaseInterval     time.Duration
	LeaseTTL          time.Duration
	FetchUsage        func(context.Context, string) (protocol.ExecutionUsage, error)
	ProxyURL          string
	ModelTimeout      time.Duration
	RunCode           func(ctx context.Context, spec protocol.SandboxExecSpec) (protocol.SandboxExecResult, error)
}

// RulesPass evaluates deterministic assertions (regex, JSON Schema, exact match)
// before any optional LLM-as-a-Judge step.
func RulesPass(oracle protocol.Oracle, output string, hasCodeCheck bool) (bool, error) {
	if oracle.Pattern == "" && len(oracle.Schema) == 0 && oracle.Expected == "" && oracle.Rubric == "" && !hasCodeCheck {
		return false, errors.New("missing scoring oracle")
	}
	if oracle.Pattern != "" {
		re, err := regexp.Compile(oracle.Pattern)
		if err != nil {
			return false, err
		}
		if !re.MatchString(output) {
			return false, nil
		}
	}
	if len(oracle.Schema) > 0 {
		schema, err := jsonschema.CompileString("oracle.json", string(oracle.Schema))
		if err != nil {
			return false, err
		}
		if !json.Valid([]byte(output)) {
			return false, nil
		}
		var parsed any
		dec := json.NewDecoder(strings.NewReader(output))
		dec.UseNumber()
		if err := dec.Decode(&parsed); err != nil {
			return false, err
		}
		if err := schema.Validate(parsed); err != nil {
			return false, nil
		}
	}
	if oracle.Expected != "" && oracle.Rubric == "" && oracle.Pattern == "" && len(oracle.Schema) == 0 {
		return output == oracle.Expected, nil
	}
	return true, nil
}

func (e *Engine) providerFor(modelID string) string {
	if e.Models != nil {
		if spec, ok := e.Models.Get(modelID); ok && spec.Provider != "" {
			return spec.Provider
		}
	}
	return "mock"
}

func FetchExecutionUsage(baseURL string, client *http.Client) func(context.Context, string) (protocol.ExecutionUsage, error) {
	base := strings.TrimRight(baseURL, "/") + "/internal/executions/"
	return func(ctx context.Context, executionID string) (protocol.ExecutionUsage, error) {
		var usage protocol.ExecutionUsage
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+url.PathEscape(executionID)+"/usage", nil)
		if err != nil {
			return usage, err
		}
		resp, err := client.Do(req)
		if err != nil {
			return usage, err
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return usage, fmt.Errorf("fetch execution usage: HTTP %d", resp.StatusCode)
		}
		err = json.NewDecoder(resp.Body).Decode(&usage)
		return usage, err
	}
}

func (e *Engine) invokeAgent(ctx context.Context, task execution) (CaseState, error) {
	state := task.State
	cfg, err := e.Config(ctx, task.ConfigVersion)
	if err != nil {
		return state, err
	}
	c := task.Case
	input := c.Input
	if c.InputRef != "" {
		raw, err := e.ReadObject(ctx, c.InputRef)
		if err != nil {
			return state, err
		}
		input = string(raw)
	}
	id := task.executionID()
	req := protocol.InvokeRequest{
		ExecutionID: id, JobID: task.JobID, CaseID: c.ID, Mode: protocol.EvalModeFull,
		Input: input, InputRef: c.InputRef, PrefixHistory: c.PrefixHistory, Tools: c.Tools,
		ConfigVersion: task.ConfigVersion, ConfigModel: cfg.Model, ConfigPayload: cfg.Payload,
		Endpoints: protocol.InvokeEndpoints{LLMBaseURL: e.InferenceProxyURL, ToolProxyURL: e.ProxyURL},
		InjectHeaders: map[string]string{
			"X-EvoHelix-Lane":         protocol.LaneEval,
			"X-EvoHelix-Execution-ID": id,
			"X-EvoHelix-Session-ID":   id,
			"X-Replay-Mode":           "replay",
			"X-Recording-Set":         c.RecordingSetID,
			"X-Case-ID":               c.ID,
			"X-Source-Trace":          c.SourceTraceID,
			"X-Execution-ID":          id,
		},
	}
	if len(c.PrefixHistory) > 0 {
		req.Mode = protocol.EvalModePrefixFork
	}
	if c.Code != nil {
		req.Workspace = &protocol.WorkspaceSpec{Files: c.Code.Files, ProtectedPaths: c.Code.ProtectedPaths, Profile: c.Code.Profile}
	}
	if c.Budget != nil {
		req.Budget = *c.Budget
	}
	if req.Budget.TimeoutSeconds <= 0 {
		req.Budget.TimeoutSeconds = int(math.Ceil(e.AgentTimeout.Seconds()))
	}
	if req.Budget.MaxCostMicros > 0 {
		req.InjectHeaders["X-EvoHelix-Max-Cost-Micros"] = strconv.FormatInt(req.Budget.MaxCostMicros, 10)
	}
	resp, err := e.Agent.Invoke(ctx, req)
	if err != nil {
		return state, err
	}
	if resp.Status != "ok" {
		state.ExecutionError = cmp.Or(resp.Error, resp.Status)
	} else {
		state.Output = resp.Output
		state.Artifacts = &resp.Artifacts
		state.ToolCalls = resp.ToolCalls
		state.ToolErrors = resp.ToolErrors
		state.Sources = resp.Sources
	}
	if e.FetchUsage != nil {
		u, err := e.FetchUsage(ctx, id)
		if err != nil {
			return state, err
		}
		state.AgentTokens = int(u.TotalTokens)
		state.CostMicros = u.CostMicros
	}
	return state, nil
}

func (e *Engine) verifySandbox(ctx context.Context, task execution) (CaseState, error) {
	state := task.State
	if e.RunCode == nil {
		return state, errors.New("sandbox executor not configured")
	}
	code := task.Case.Code
	files := make(map[string]string, len(code.Files))
	maps.Copy(files, code.Files)
	if state.Artifacts != nil {
		maps.Copy(files, state.Artifacts.PatchFiles)
	}
	result, err := e.RunCode(ctx, protocol.SandboxExecSpec{
		ExecutionID: task.executionID(),
		Profile:     code.Profile,
		LeaseTags: map[string]string{
			"evohelix.io/attempt": strconv.FormatInt(task.Attempt, 10),
			"evohelix.io/step":    strconv.Itoa(task.Step),
		},
		Files: files, ProtectedPaths: code.ProtectedPaths, OverlayFiles: code.OverlayFiles,
		Command: code.Command, TimeoutSeconds: code.TimeoutSeconds,
	})
	if err != nil {
		return state, err
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return state, err
	}
	state.CodePassed = &result.Passed
	state.CodeOutput = string(raw)
	return state, nil
}

func (e *Engine) enqueueJudge(ctx context.Context, task execution) error {
	oracle := task.Case.Oracle
	if oracle.Model == "" {
		return errors.New("judge model missing")
	}
	pair, err := json.Marshal(map[string]string{"answer": task.State.Output, "expected": oracle.Expected})
	if err != nil {
		return err
	}
	reqInput := model.Request{
		Model: oracle.Model,
		Messages: []model.Message{
			{Role: "system", Content: "EVOHELIX_JUDGE: " + oracle.Rubric + "\nReturn a JSON object with a numeric score between 0 and 1."},
			{Role: "user", Content: string(pair)},
		},
	}

	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	waitReq := protocol.InferenceRequest{
		RequestID:   fmt.Sprintf("%s/%d/%d", task.ID, task.Attempt, task.Step),
		Lane:        protocol.LaneEval,
		Provider:    e.providerFor(reqInput.Model),
		ModelID:     reqInput.Model,
		Input:       reqInput,
		Deadline:    time.Now().Add(e.ModelTimeout),
		Traceparent: carrier.Get("traceparent"),
	}
	waitReq.SetTaskMeta(task.ID, task.Attempt, task.Step, "judge")
	_, err = e.Store.Wait(ctx, task.Task, waitReq)
	return err
}

// Run drives one claimed or resumed task until its next durable model wait or terminal state.
func (e *Engine) Run(ctx context.Context, raw workflow.Task) {
	task, err := decodeTask(raw)
	if err != nil {
		slog.ErrorContext(ctx, "eval.decode_failed", "task_id", raw.ID, "error", err)
		return
	}
	ctx, span := otel.Tracer("evohelix/worker").Start(ctx, "eval.case", trace.WithAttributes(
		attribute.String("job.id", task.JobID),
		attribute.String("case.id", task.Case.ID),
		attribute.String("source.trace_id", task.Case.SourceTraceID),
	))
	defer span.End()

	slog.InfoContext(ctx, "eval.step",
		"trace_id", span.SpanContext().TraceID().String(),
		"source_trace_id", task.Case.SourceTraceID,
		"job_id", task.JobID,
		"case_id", task.ItemKey,
		"config_version", task.ConfigVersion,
		"step", task.Step,
	)
	if err := e.steps(ctx, task); err != nil && ctx.Err() == nil {
		slog.ErrorContext(ctx, "eval.step_failed", "task_id", task.ID, "error", err)
	}
}

func (e *Engine) steps(ctx context.Context, task execution) error {
	ttl := e.LeaseTTL
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	renew := func(c context.Context) (bool, error) {
		return e.Store.RenewLease(c, task.Task, ttl)
	}
	for ctx.Err() == nil {
		kind := resolveStep(task)
		if kind == stepEvaluate {
			return e.evaluateAndFinish(ctx, task)
		}
		var nextState CaseState
		lost, err := runner.RunWithLease(ctx, e.LeaseInterval, renew, func(work context.Context) error {
			var err error
			if kind == stepInvokeAgent {
				nextState, err = e.invokeAgent(work, task)
			} else {
				nextState, err = e.verifySandbox(work, task)
			}
			return err
		})
		if lost {
			return nil
		}
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return e.Store.Retry(ctx, task.Task, err.Error())
		}
		encoded, err := json.Marshal(nextState)
		if err != nil {
			return err
		}
		ok, err := e.Store.Advance(ctx, task.Task, encoded)
		if err != nil || !ok {
			return err
		}
		task.Step++
		task.State = nextState
		task.StateJSON = encoded
	}
	return ctx.Err()
}

func (e *Engine) finish(ctx context.Context, task execution, passed, judgeRequired bool, execErr string) error {
	status := workflow.TaskSucceeded
	if execErr != "" {
		status = workflow.TaskFailed
	}
	_, err := e.Store.Finish(ctx, task.Task, status, func(ctx context.Context, tx pgx.Tx, locked workflow.Task, latencyMS int64) error {
		return UpsertResult(ctx, tx, task.State.result(locked, latencyMS, passed, judgeRequired, execErr))
	})
	return err
}

func (e *Engine) evaluateAndFinish(ctx context.Context, task execution) error {
	if task.State.ExecutionError != "" {
		return e.finish(ctx, task, false, false, task.State.ExecutionError)
	}
	if task.State.CodePassed != nil && !*task.State.CodePassed {
		return e.finish(ctx, task, false, false, "")
	}
	rulesOK, ruleErr := RulesPass(task.Case.Oracle, task.State.Output, task.Case.Code != nil)
	if ruleErr != nil {
		return e.finish(ctx, task, false, false, ruleErr.Error())
	}

	judgeRequired := rulesOK && task.Case.Oracle.Rubric != ""
	if judgeRequired && task.State.JudgeScore == nil {
		if err := e.enqueueJudge(ctx, task); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return e.Store.Retry(ctx, task.Task, err.Error())
		}
		return nil
	}

	passed := rulesOK
	if judgeRequired {
		passed = *task.State.JudgeScore >= task.Case.Oracle.JudgeThreshold()
	}
	return e.finish(ctx, task, passed, judgeRequired, "")
}
