package eval

import (
	"context"
	"encoding/json"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/workflow"
	"github.com/jackc/pgx/v5"
)

type CaseState struct {
	Artifacts      *protocol.InvokeArtifacts `json:"artifacts,omitempty"`
	CostMicros     int64                     `json:"cost_micros,omitempty"`
	ExecutionError string                    `json:"execution_error,omitempty"`
	Output         string                    `json:"output,omitempty"`
	AgentTokens    int                       `json:"agent_tokens,omitempty"`
	JudgeTokens    int                       `json:"judge_tokens,omitempty"`
	ToolCalls      int                       `json:"tool_calls,omitempty"`
	ToolErrors     int                       `json:"tool_errors,omitempty"`
	Sources        map[string]int            `json:"sources,omitempty"`
	JudgeScore     *float64                  `json:"judge_score,omitempty"`
	CodePassed     *bool                     `json:"code_passed,omitempty"`
	CodeOutput     string                    `json:"code_output,omitempty"`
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
	var parsed struct {
		Score *float64 `json:"score"`
	}
	if json.Unmarshal([]byte(reply.Output), &parsed) != nil || parsed.Score == nil || *parsed.Score < 0 || *parsed.Score > 1 {
		return nil, "invalid judge score"
	}
	state.JudgeScore = parsed.Score
	state.JudgeTokens += reply.Usage.TotalTokens
	raw, err := json.Marshal(state)
	if err != nil {
		return nil, err.Error()
	}
	return raw, ""
}

func (s CaseState) result(task workflow.Task, latencyMS int64, passed, judgeRequired bool, execErr string) protocol.EvalResult {
	return protocol.EvalResult{
		JobID: task.JobID, CaseID: task.ItemKey, AttemptID: task.Attempt, Passed: passed,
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
            trial_idx, cost_micros
        )
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,coalesce($13::jsonb, '{}'::jsonb),$14,$15)
        ON CONFLICT (job_id,case_id,trial_idx) DO UPDATE
        SET attempt_id = excluded.attempt_id,
            passed = excluded.passed,
            tool_call_count = excluded.tool_call_count,
            tool_error_count = excluded.tool_error_count,
            latency_ms = excluded.latency_ms,
            token_usage = excluded.token_usage,
            cost_micros = excluded.cost_micros,
            judge_required = excluded.judge_required,
            judge_score = excluded.judge_score,
            judge_tokens = excluded.judge_tokens,
            execution_error = excluded.execution_error,
            sources = excluded.sources`,
		r.JobID, r.CaseID, r.AttemptID, r.Passed, r.ToolCallCount, r.ToolErrorCount,
		r.LatencyMS, r.TokenUsage, r.JudgeRequired, r.JudgeScore, r.JudgeTokens, r.ExecutionError, r.Sources,
		r.TrialIdx, r.CostMicros)
	return err
}

func TerminalFailHook(ctx context.Context, tx pgx.Tx, task workflow.Task, latencyMS int64, reason string) error {
	x, err := decodeTask(task)
	if err != nil {
		return err
	}
	return UpsertResult(ctx, tx, x.State.result(task, latencyMS, false, x.Case.Oracle.Rubric != "", reason))
}
