package eval

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/workflow"
	"github.com/jackc/pgx/v5"
)

type CaseState struct {
	AgentExecutionID string                      `json:"agent_execution_id,omitempty"`
	ResolvedInput    string                      `json:"resolved_input,omitempty"`
	Artifacts        *protocol.InvokeArtifacts   `json:"artifacts,omitempty"`
	ArtifactsRef     string                      `json:"artifacts_ref,omitempty"`
	RubricResults    []protocol.RubricItemResult `json:"rubric_results,omitempty"`
	WriteChecks      []protocol.WriteCheckResult `json:"write_checks,omitempty"`
	SafetyVeto       bool                        `json:"safety_veto,omitempty"`
	CostMicros       int64                       `json:"cost_micros,omitempty"`
	ExecutionError   string                      `json:"execution_error,omitempty"`
	Output           string                      `json:"output,omitempty"`
	AgentTokens      int                         `json:"agent_tokens,omitempty"`
	JudgeTokens      int                         `json:"judge_tokens,omitempty"`
	ToolCalls        int                         `json:"tool_calls,omitempty"`
	ToolErrors       int                         `json:"tool_errors,omitempty"`
	Sources          map[string]int              `json:"sources,omitempty"`
	JudgeScore       *float64                    `json:"judge_score,omitempty"`
	CodePassed       *bool                       `json:"code_passed,omitempty"`
	CodeOutput       string                      `json:"code_output,omitempty"`
}

func ReduceReply(task workflow.Task, reply protocol.InferenceReply) (json.RawMessage, string) {
	if reply.Error != "" {
		return nil, reply.Error
	}
	if reply.Kind() != "judge" {
		return nil, "unexpected inference reply kind: " + reply.Kind()
	}
	var state CaseState
	if err := json.Unmarshal(task.StateJSON, &state); err != nil {
		return nil, err.Error()
	}
	var c protocol.EvalCase
	if len(task.SpecJSON) > 0 {
		if err := json.Unmarshal(task.SpecJSON, &c); err != nil {
			return nil, err.Error()
		}
	}
	if len(c.Oracle.RubricItems) > 0 {
		if err := state.applyRubric(c.Oracle.RubricItems, reply.Output); err != nil {
			return nil, err.Error()
		}
	} else {
		var parsed struct {
			Score *float64 `json:"score"`
		}
		if json.Unmarshal([]byte(reply.Output), &parsed) != nil || parsed.Score == nil || *parsed.Score < 0 || *parsed.Score > 1 {
			return nil, "invalid judge score"
		}
		state.JudgeScore = parsed.Score
	}
	state.JudgeTokens += reply.Usage.TotalTokens
	raw, err := json.Marshal(state)
	if err != nil {
		return nil, err.Error()
	}
	return raw, ""
}

func (s *CaseState) applyRubric(items []protocol.RubricItem, output string) error {
	var parsed struct {
		Items []struct {
			ID       string `json:"id"`
			Passed   *bool  `json:"passed"`
			Evidence string `json:"evidence"`
		} `json:"items"`
	}
	if err := json.Unmarshal([]byte(output), &parsed); err != nil {
		return err
	}
	if len(parsed.Items) == 0 {
		return errors.New("missing judge items")
	}
	levels := make(map[string]string, len(items))
	for _, item := range items {
		levels[item.ID] = item.Level
	}
	s.RubricResults = make([]protocol.RubricItemResult, len(parsed.Items))
	for i, item := range parsed.Items {
		level, ok := levels[item.ID]
		if !ok || item.Passed == nil {
			return fmt.Errorf("invalid or duplicate judge item %q", item.ID)
		}
		delete(levels, item.ID)
		s.RubricResults[i] = protocol.RubricItemResult{
			ID: item.ID, Level: level, Passed: *item.Passed, Evidence: item.Evidence,
		}
	}
	score, err := protocol.ScoreRubric(items, s.RubricResults)
	if err != nil {
		return err
	}
	s.JudgeScore, s.SafetyVeto = &score.Score, score.SafetyVeto
	return nil
}

func (s CaseState) result(task workflow.Task, latencyMS int64, passed, judgeRequired bool, execErr string) protocol.EvalResult {
	return protocol.EvalResult{
		JobID: task.JobID, CaseID: task.ItemKey, TrialIdx: task.TrialIdx, AttemptID: task.Attempt, Passed: passed,
		ArtifactsRef: s.ArtifactsRef, RubricResults: s.RubricResults, WriteChecks: s.WriteChecks, SafetyVeto: s.SafetyVeto,
		ToolCallCount: int64(s.ToolCalls), ToolErrorCount: int64(s.ToolErrors),
		LatencyMS: latencyMS, TokenUsage: int64(s.AgentTokens), CostMicros: s.CostMicros,
		JudgeRequired: judgeRequired, JudgeScore: s.JudgeScore, JudgeTokens: int64(s.JudgeTokens),
		ExecutionError: execErr, Sources: s.Sources,
	}
}

func UpsertResult(ctx context.Context, tx pgx.Tx, r protocol.EvalResult) error {
	_, err := tx.Exec(ctx, `
        INSERT INTO eval_results (
            job_id, case_id, attempt_id, passed, tool_call_count, tool_error_count,
            latency_ms, token_usage, judge_required, judge_score, judge_tokens, execution_error, sources,
            trial_idx, cost_micros, artifacts_ref, rubric_results, write_checks, safety_veto
        )
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,coalesce($13::jsonb, '{}'::jsonb),$14,$15,$16,
                coalesce($17::jsonb, '[]'::jsonb),coalesce($18::jsonb, '[]'::jsonb),$19)
        ON CONFLICT (job_id,case_id,trial_idx) DO UPDATE
        SET attempt_id = excluded.attempt_id,
            passed = excluded.passed,
            tool_call_count = excluded.tool_call_count,
            tool_error_count = excluded.tool_error_count,
            latency_ms = excluded.latency_ms,
            token_usage = excluded.token_usage,
            cost_micros = excluded.cost_micros,
            artifacts_ref = excluded.artifacts_ref,
            rubric_results = excluded.rubric_results,
            write_checks = excluded.write_checks,
            safety_veto = excluded.safety_veto,
            judge_required = excluded.judge_required,
            judge_score = excluded.judge_score,
            judge_tokens = excluded.judge_tokens,
            execution_error = excluded.execution_error,
            sources = excluded.sources`,
		r.JobID, r.CaseID, r.AttemptID, r.Passed, r.ToolCallCount, r.ToolErrorCount,
		r.LatencyMS, r.TokenUsage, r.JudgeRequired, r.JudgeScore, r.JudgeTokens, r.ExecutionError, r.Sources,
		r.TrialIdx, r.CostMicros, r.ArtifactsRef, r.RubricResults, r.WriteChecks, r.SafetyVeto)
	return err
}

func TerminalFailHook(ctx context.Context, tx pgx.Tx, task workflow.Task, latencyMS int64, reason string) error {
	x, err := decodeTask(task)
	if err != nil {
		x.State = CaseState{}
		if detail := fmt.Sprintf("decode task: %v", err); reason != detail {
			reason += "; " + detail
		}
	}
	return UpsertResult(ctx, tx, x.State.result(task, latencyMS, false, x.Case.Oracle.HasRubric(), reason))
}
