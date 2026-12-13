// Package eval executes the durable step-based evaluation state machine
// and manages worker lease heartbeats and graceful shutdown.
package eval

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/proxy"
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
	stepPlanLLM stepKind = iota
	stepToolCall
	stepFinalLLM
	stepCodeSandbox
	stepEvaluate
)

// resolveStep maps a numeric task step to its explicit state-machine stage:
//   - 0                     -> initial planning LLM call
//   - 1 .. len(Tools)       -> sequential replay-proxy tool calls
//   - len(Tools) + 1        -> post-tool synthesis LLM call
//   - len(Tools) + 2        -> optional K8s code sandbox assertion
//   - thereafter            -> deterministic rules + optional LLM-as-a-Judge
func resolveStep(task execution) (kind stepKind, toolIndex int) {
	toolCount := len(task.Case.Tools)
	switch {
	case task.Step == 0:
		return stepPlanLLM, -1
	case task.Step <= toolCount:
		return stepToolCall, task.Step - 1
	case task.Step == toolCount+1:
		return stepFinalLLM, -1
	case task.Step == toolCount+2 && task.Case.Code != nil:
		return stepCodeSandbox, -1
	default:
		return stepEvaluate, -1
	}
}

// Engine executes individual durable steps for an evaluation task.
type Engine struct {
	Store        *workflow.Store
	Models       *model.Registry
	Config       func(ctx context.Context, version string) (protocol.ConfigEnvelope, error)
	ReadObject   func(ctx context.Context, key string) ([]byte, error)
	Tools        *proxy.ToolClient
	ProxyURL     string
	ModelTimeout time.Duration
	RunCode      func(ctx context.Context, spec protocol.SandboxExecSpec) (protocol.SandboxExecResult, error)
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

func (e *Engine) runToolStep(ctx context.Context, task execution, call protocol.ToolCall) (CaseState, error) {
	st := task.State
	if st.Occurrences == nil {
		st.Occurrences = make(map[string]int)
	}
	if st.Sources == nil {
		st.Sources = make(map[string]int)
	}
	toolClient := e.Tools
	if toolClient == nil {
		toolClient = proxy.NewToolClient(45*time.Second, nil)
	}

	res, err := toolClient.Call(ctx, e.ProxyURL, call.Name, call.Args, proxy.CallHeaders{
		Mode:         "replay",
		RecordingSet: task.Case.RecordingSetID,
		CaseID:       task.Case.ID,
		SourceTrace:  task.Case.SourceTraceID,
		ExecutionID:  task.ID,
	}, st.Occurrences, nil)
	if res.ReplaySource == "" {
		if err != nil {
			return st, err
		}
		return st, fmt.Errorf("replay proxy missing X-Replay-Source (HTTP %d): %s", res.Status, res.Body)
	}

	st.Sources[res.ReplaySource]++
	st.ToolCalls++
	if res.Status >= 400 {
		st.ToolErrors++
	}
	st.History = append(st.History, model.Message{Role: "user", Content: call.Name + " result: " + res.Body})
	return st, nil
}

func (e *Engine) enqueueModelWait(ctx context.Context, task execution, judge bool) error {
	var reqInput model.Request
	kind := "agent"
	if judge {
		oracle := task.Case.Oracle
		if oracle.Model == "" {
			return errors.New("judge model missing")
		}
		pair, err := json.Marshal(map[string]string{"answer": task.State.Output, "expected": oracle.Expected})
		if err != nil {
			return err
		}
		reqInput = model.Request{
			Model: oracle.Model,
			Messages: []model.Message{
				{Role: "system", Content: "EVOHELIX_JUDGE: " + oracle.Rubric + "\nReturn a JSON object with a numeric score between 0 and 1."},
				{Role: "user", Content: string(pair)},
			},
		}
		kind = "judge"
	} else {
		cfg, err := e.Config(ctx, task.ConfigVersion)
		if err != nil {
			return err
		}
		payload, err := protocol.DecodeAgentConfig(cfg)
		if err != nil {
			return err
		}
		input := task.Case.Input
		if task.Case.InputRef != "" {
			raw, err := e.ReadObject(ctx, task.Case.InputRef)
			if err != nil {
				return err
			}
			input = string(raw)
		}
		reqInput = model.Request{
			Model:     cfg.Model,
			Messages:  protocol.BuildMessages(payload, input, task.State.History),
			MaxTokens: payload.MaxTokens,
		}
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
	waitReq.SetTaskMeta(task.ID, task.Attempt, task.Step, kind)
	_, err := e.Store.Wait(ctx, task.Task, waitReq)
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
	for ctx.Err() == nil {
		kind, toolIdx := resolveStep(task)
		var nextState CaseState
		var err error

		switch kind {
		case stepPlanLLM, stepFinalLLM:
			if err = e.enqueueModelWait(ctx, task, false); err == nil {
				return nil
			}
		case stepToolCall:
			nextState, err = e.runToolStep(ctx, task, task.Case.Tools[toolIdx])
		case stepCodeSandbox:
			if e.RunCode == nil {
				err = errors.New("sandbox executor not configured")
				break
			}
			code := task.Case.Code
			spec := protocol.SandboxExecSpec{
				ExecutionID: task.ID,
				Profile:     code.Profile,
				LeaseTags: map[string]string{
					"evohelix.io/attempt": strconv.FormatInt(task.Attempt, 10),
					"evohelix.io/step":    strconv.Itoa(task.Step),
				},
				Files:          code.Files,
				OverlayFiles:   code.OverlayFiles,
				Command:        code.Command,
				TimeoutSeconds: code.TimeoutSeconds,
			}
			var result protocol.SandboxExecResult
			result, err = e.RunCode(ctx, spec)
			if err == nil {
				var raw []byte
				raw, err = json.Marshal(result)
				nextState = task.State
				nextState.CodePassed = &result.Passed
				nextState.CodeOutput = string(raw)
			}
		case stepEvaluate:
			return e.evaluateAndFinish(ctx, task)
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
	if task.State.CodePassed != nil && !*task.State.CodePassed {
		return e.finish(ctx, task, false, false, "")
	}
	rulesOK, ruleErr := RulesPass(task.Case.Oracle, task.State.Output, task.Case.Code != nil)
	if ruleErr != nil {
		return e.finish(ctx, task, false, false, ruleErr.Error())
	}

	judgeRequired := rulesOK && task.Case.Oracle.Rubric != ""
	if judgeRequired && task.State.JudgeScore == nil {
		if err := e.enqueueModelWait(ctx, task, true); err != nil {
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
