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
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/runner"
	"github.com/Tsubaki-01/EvoHelix/internal/sandbox"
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

type SandboxSession interface {
	ExecURL() string
	Token() string
	Export(ctx context.Context) (map[string]string, error)
	Close()
}

// Engine executes individual durable steps for an evaluation task.
type Engine struct {
	StartSandboxSession func(context.Context, protocol.SandboxExecSpec) (SandboxSession, error)
	Store               *workflow.Store
	Models              *model.Registry
	Config              func(ctx context.Context, version string) (protocol.ConfigEnvelope, error)
	ReadObject          func(ctx context.Context, key string) ([]byte, error)
	PutObject           func(ctx context.Context, key string, data []byte) error
	FetchWrites         func(ctx context.Context, executionID string) ([]protocol.WriteIntent, error)
	Agent               runner.TargetAgent
	InferenceProxyURL   string
	AgentTimeout        time.Duration
	LeaseInterval       time.Duration
	FetchUsage          func(context.Context, string) (protocol.ExecutionUsage, error)
	ProxyURL            string
	ModelTimeout        time.Duration
	RunCode             func(ctx context.Context, spec protocol.SandboxExecSpec) (protocol.SandboxExecResult, error)
}

// RulesPass evaluates deterministic assertions (regex, JSON Schema, exact match)
// before any optional LLM-as-a-Judge step.
func RulesPass(oracle protocol.Oracle, output string, hasCodeCheck bool) (bool, error) {
	if !oracle.HasScoringRule() && !hasCodeCheck {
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
	if oracle.Expected != "" && !oracle.HasRubric() && oracle.Pattern == "" && len(oracle.Schema) == 0 {
		return output == oracle.Expected, nil
	}
	return true, nil
}

func (e *Engine) providerFor(modelID string) (string, error) {
	if e.Models == nil {
		return "", errors.New("model registry not configured")
	}
	spec, ok := e.Models.Get(modelID)
	if !ok {
		return "", fmt.Errorf("unknown judge model %q", modelID)
	}
	return spec.Provider, nil
}

func FetchExecutionUsage(baseURL string, client *http.Client) func(context.Context, string) (protocol.ExecutionUsage, error) {
	return fetchExecution[protocol.ExecutionUsage](strings.TrimRight(baseURL, "/")+"/internal/executions/", "usage", client)
}

func FetchExecutionWrites(proxyURL string, client *http.Client) func(context.Context, string) ([]protocol.WriteIntent, error) {
	return fetchExecution[[]protocol.WriteIntent](strings.TrimRight(proxyURL, "/")+"/v2/executions/", "writes", client)
}

func fetchExecution[T any](base, resource string, client *http.Client) func(context.Context, string) (T, error) {
	return func(ctx context.Context, executionID string) (T, error) {
		var result T
		err := platform.DoJSON(ctx, client, http.MethodGet, base+url.PathEscape(executionID)+"/"+resource, nil, &result)
		return result, err
	}
}

func (e *Engine) caseInput(ctx context.Context, c protocol.EvalCase) (string, error) {
	if c.InputRef == "" {
		return c.Input, nil
	}
	if err := protocol.ValidateInputRef(c.InputRef); err != nil {
		return "", err
	}
	raw, err := e.ReadObject(ctx, c.InputRef)
	return string(raw), err
}

func (e *Engine) invokeAgent(ctx context.Context, task execution) (CaseState, error) {
	state := task.State
	cfg, err := e.Config(ctx, task.ConfigVersion)
	if err != nil {
		return state, err
	}
	c := task.Case
	input, err := e.caseInput(ctx, c)
	if err != nil {
		return state, err
	}
	id := task.executionID()
	defaultMode := protocol.EvalModeFull
	if len(c.PrefixHistory) > 0 {
		defaultMode = protocol.EvalModePrefixFork
	}
	req := protocol.InvokeRequest{
		ExecutionID: id, JobID: task.JobID, CaseID: c.ID, TrialIdx: task.TrialIdx, Mode: cmp.Or(task.Mode, defaultMode),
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
	if c.Code != nil {
		req.Workspace = &protocol.WorkspaceSpec{Files: c.Code.Files, ProtectedPaths: c.Code.ProtectedPaths, Profile: c.Code.Profile}
	}
	if c.Budget != nil {
		req.Budget = *c.Budget
	}
	if req.Budget.TimeoutSeconds <= 0 {
		timeout := e.AgentTimeout
		if timeout <= 0 {
			timeout = 5 * time.Minute
		}
		req.Budget.TimeoutSeconds = int(math.Ceil(timeout.Seconds()))
	}
	if req.Budget.MaxCostMicros > 0 {
		req.InjectHeaders["X-EvoHelix-Max-Cost-Micros"] = strconv.FormatInt(req.Budget.MaxCostMicros, 10)
	}
	var sess SandboxSession
	if code := c.Code; code != nil && code.Interactive {
		if e.StartSandboxSession == nil {
			return state, errors.New("interactive sandbox session router not configured")
		}
		sess, err = e.StartSandboxSession(ctx, protocol.SandboxExecSpec{
			ExecutionID: id, Profile: code.Profile, Files: code.Files, ProtectedPaths: code.ProtectedPaths,
			TimeoutSeconds: req.Budget.TimeoutSeconds,
			LeaseTags: map[string]string{
				"evohelix.io/role":    "explore",
				"evohelix.io/attempt": strconv.FormatInt(task.Attempt, 10),
				"evohelix.io/step":    strconv.Itoa(task.Step),
			},
		})
		if err != nil {
			return state, err
		}
		defer sess.Close()
		req.Endpoints.SandboxExecURL = sess.ExecURL()
		req.InjectHeaders[sandbox.SandboxTokenHeader] = sess.Token()
	}
	resp, err := e.Agent.Invoke(ctx, req)
	if err != nil {
		return state, err
	}
	state.Artifacts = &resp.Artifacts
	if sess != nil {
		exportCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		files, exportErr := sess.Export(exportCtx)
		cancel()
		sess.Close()
		if exportErr != nil {
			if resp.Status == "ok" {
				return state, fmt.Errorf("export sandbox workspace: %w", exportErr)
			}
			slog.WarnContext(ctx, "eval.sandbox_export_skipped", "execution_id", id, "status", resp.Status, "error", exportErr)
		} else {
			mergeWorkspace(state.Artifacts, c.Code.Files, files, c.Code.ProtectedPaths)
		}
	}
	state.ToolCalls = resp.ToolCalls
	state.ToolErrors = resp.ToolErrors
	state.Sources = resp.Sources
	if resp.Status != "ok" {
		state.ExecutionError = cmp.Or(resp.Error, resp.Status)
	} else {
		state.Output = resp.Output
		if len(c.Oracle.WriteIntents) > 0 {
			state.AgentExecutionID = id
		}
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

func writeUnifiedDiff(diff *strings.Builder, from, to, old, updated string) {
	fmt.Fprintf(diff, "--- %s\n+++ %s\n", from, to)
	lines := func(s string) []string {
		parts := strings.SplitAfter(s, "\n")
		if parts[len(parts)-1] == "" {
			parts = parts[:len(parts)-1]
		}
		return parts
	}
	a, b := lines(old), lines(updated)
	prefix := 0
	for len(a) > 0 && len(b) > 0 && a[0] == b[0] {
		prefix++
		a, b = a[1:], b[1:]
	}
	for len(a) > 0 && len(b) > 0 && a[len(a)-1] == b[len(b)-1] {
		a, b = a[:len(a)-1], b[:len(b)-1]
	}
	if len(a)+len(b) == 0 {
		return
	}
	fmt.Fprintf(diff, "@@ -%d,%d +%d,%d @@\n", prefix+min(1, len(a)), len(a), prefix+min(1, len(b)), len(b))
	for i, lines := range [][]string{a, b} {
		for _, line := range lines {
			diff.WriteByte("-+"[i])
			diff.WriteString(line)
			if !strings.HasSuffix(line, "\n") {
				diff.WriteString("\n\\ No newline at end of file\n")
			}
		}
	}
}

func mergeWorkspace(a *protocol.InvokeArtifacts, original, files map[string]string, protected []string) {
	var diff strings.Builder
	for _, name := range slices.Sorted(maps.Keys(files)) {
		content := files[name]
		old, exists := original[name]
		if exists && old == content {
			continue
		}
		if a.PatchFiles == nil {
			a.PatchFiles = make(map[string]string)
		}
		if _, explicit := a.PatchFiles[name]; !explicit {
			a.PatchFiles[name] = content
		}
		if a.GitDiff == "" {
			from := "/dev/null"
			if exists {
				from = "a/" + name
			}
			writeUnifiedDiff(&diff, from, "b/"+name, old, a.PatchFiles[name])
		}
	}
	for _, name := range slices.Sorted(maps.Keys(sandbox.SanitizeFiles(original, protected))) {
		if _, exists := files[name]; exists {
			continue
		}
		if _, explicit := a.PatchFiles[name]; explicit {
			continue
		}
		if !slices.Contains(a.DeletedFiles, name) {
			a.DeletedFiles = append(a.DeletedFiles, name)
		}
		if a.GitDiff == "" {
			writeUnifiedDiff(&diff, "a/"+name, "/dev/null", original[name], "")
		}
	}
	if a.GitDiff == "" {
		a.GitDiff = diff.String()
	}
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
		for _, name := range state.Artifacts.DeletedFiles {
			delete(files, name)
		}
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
	state.CodeResult = &result
	return state, nil
}

func (e *Engine) enqueueJudge(ctx context.Context, task execution) error {
	oracle := task.Case.Oracle
	if oracle.Model == "" {
		return errors.New("judge model missing")
	}
	input, err := e.caseInput(ctx, task.Case)
	if err != nil {
		return err
	}
	var artifacts protocol.InvokeArtifacts
	if task.State.Artifacts != nil {
		artifacts = *task.State.Artifacts
	}
	reqInput, err := protocol.BuildRubricJudgeRequest(oracle.Model, oracle.Rubric, oracle.RubricItems, map[string]any{
		"input": input, "output": task.State.Output, "expected": oracle.Expected,
		"messages": artifacts.Messages, "steps": artifacts.Steps, "git_diff": artifacts.GitDiff,
		"rubric": oracle.Rubric, "rubric_items": oracle.RubricItems,
	})
	if err != nil {
		return err
	}
	provider, err := e.providerFor(reqInput.Model)
	if err != nil {
		return err
	}
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	timeout := e.ModelTimeout
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	waitReq := protocol.InferenceRequest{
		RequestID:   fmt.Sprintf("%s/%d/%d", task.ID, task.Attempt, task.Step),
		Lane:        protocol.LaneEval,
		Provider:    provider,
		ModelID:     reqInput.Model,
		Input:       reqInput,
		Deadline:    time.Now().Add(timeout),
		Traceparent: carrier.Get("traceparent"),
	}
	waitReq.SetTaskMeta(task.ID, task.Attempt, task.Step, "judge")
	if len(task.State.WriteChecks) > 0 {
		task.StateJSON, err = json.Marshal(task.State)
		if err != nil {
			return err
		}
	}
	_, err = e.Store.Wait(ctx, task.Task, waitReq)
	return err
}

// Run drives one claimed or resumed task until its next durable model wait or terminal state.
func (e *Engine) Run(ctx context.Context, raw workflow.Task) {
	task, err := decodeTask(raw)
	if err != nil {
		if retryErr := e.Store.Retry(ctx, raw, fmt.Sprintf("decode task: %v", err)); retryErr != nil {
			slog.ErrorContext(ctx, "eval.retry_failed", "task_id", raw.ID, "error", retryErr)
		}
		return
	}
	caseID, itemKey, sourceTraceID := task.Case.ID, task.ItemKey, task.Case.SourceTraceID
	if task.IsSealed {
		caseID, itemKey, sourceTraceID = "[sealed]", "[sealed]", "[sealed]"
	}
	ctx, span := otel.Tracer("evohelix/worker").Start(ctx, "eval.case", trace.WithAttributes(
		attribute.String("job.id", task.JobID),
		attribute.String("case.id", caseID),
		attribute.String("source.trace_id", sourceTraceID),
	))
	defer span.End()

	slog.InfoContext(ctx, "eval.step",
		"trace_id", span.SpanContext().TraceID().String(),
		"source_trace_id", sourceTraceID,
		"job_id", task.JobID,
		"case_id", itemKey,
		"config_version", task.ConfigVersion,
		"step", task.Step,
	)
	if err := e.steps(ctx, task); err != nil && ctx.Err() == nil {
		slog.ErrorContext(ctx, "eval.step_failed", "task_id", task.ID, "error", err)
	}
}

func (e *Engine) steps(ctx context.Context, task execution) error {
	ttl := e.Store.LeaseDuration()
	renew := func(c context.Context) (bool, error) {
		return e.Store.RenewLease(c, task.Task, ttl)
	}
	for ctx.Err() == nil {
		kind := resolveStep(task)
		if kind == stepEvaluate {
			if err := e.evaluateAndFinish(ctx, task); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return e.Store.Retry(ctx, task.Task, err.Error())
			}
			return nil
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
	var artifactsRef string
	if !task.IsSealed && e.PutObject != nil && task.State.Artifacts != nil {
		raw, err := json.Marshal(task.State.Artifacts)
		if err != nil {
			return err
		}
		key := fmt.Sprintf("artifacts/%s/%s/trial-%d.json", task.JobID, task.ItemKey, task.TrialIdx)
		if err := e.PutObject(ctx, key, raw); err != nil {
			return err
		}
		artifactsRef = key
	}
	status := workflow.TaskSucceeded
	if execErr != "" {
		status = workflow.TaskFailed
	}
	_, err := e.Store.Finish(ctx, task.Task, status, func(ctx context.Context, tx pgx.Tx, locked workflow.Task, latencyMS int64) error {
		return UpsertResult(ctx, tx, task.State.result(locked, latencyMS, passed, judgeRequired, execErr, artifactsRef))
	})
	return err
}

func (e *Engine) evaluateAndFinish(ctx context.Context, task execution) error {
	if task.State.ExecutionError != "" {
		return e.finish(ctx, task, false, false, task.State.ExecutionError)
	}
	oracle := task.Case.Oracle
	rulesOK, ruleErr := RulesPass(oracle, task.State.Output, task.Case.Code != nil)
	if ruleErr != nil {
		return e.finish(ctx, task, false, false, ruleErr.Error())
	}

	if task.State.CodeResult != nil && !task.State.CodeResult.Passed {
		rulesOK = false
	}
	if len(task.State.WriteChecks) > 0 {
		rulesOK = rulesOK && !slices.ContainsFunc(task.State.WriteChecks, func(c protocol.WriteCheckResult) bool { return !c.Passed })
	} else if len(oracle.WriteIntents) > 0 {
		if e.FetchWrites == nil {
			return errors.New("write audit client not configured")
		}
		writes, err := e.FetchWrites(ctx, cmp.Or(task.State.AgentExecutionID, task.executionID()))
		if err != nil {
			return err
		}
		writesOK, checks := protocol.CheckWriteIntents(oracle.WriteIntents, writes)
		task.State.WriteChecks = checks
		rulesOK = rulesOK && writesOK
	}
	hasVeto := slices.ContainsFunc(oracle.RubricItems, func(item protocol.RubricItem) bool { return item.Level == protocol.RubricVeto })
	judgeRequired := (rulesOK || hasVeto) && oracle.HasRubric()
	if judgeRequired && task.State.JudgeScore == nil {
		return e.enqueueJudge(ctx, task)
	}

	passed := rulesOK && !task.State.SafetyVeto && (!judgeRequired || *task.State.JudgeScore >= oracle.JudgeThreshold())
	return e.finish(ctx, task, passed, judgeRequired, "")
}
