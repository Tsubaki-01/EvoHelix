package protocol

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
)

type ToolCall struct {
	Name string          `json:"name"`
	Args json.RawMessage `json:"args"`
}

type Oracle struct {
	Pattern      string                 `json:"pattern,omitempty"`
	Schema       json.RawMessage        `json:"schema,omitempty"`
	Rubric       string                 `json:"rubric,omitempty"`
	RubricItems  []RubricItem           `json:"rubric_items,omitempty"`
	WriteIntents []WriteIntentAssertion `json:"write_intents,omitempty"`
	Expected     string                 `json:"expected,omitempty"`
	Model        string                 `json:"model,omitempty"`
	Threshold    *float64               `json:"threshold,omitempty"`
}

func (o Oracle) HasRubric() bool {
	return o.Rubric != "" || len(o.RubricItems) > 0
}

func (o Oracle) HasScoringRule() bool {
	return o.HasRubric() || o.Expected != "" || o.Pattern != "" || len(o.Schema) > 0 || len(o.WriteIntents) > 0
}

func (o Oracle) JudgeThreshold() float64 {
	if o.Threshold == nil {
		return 1.0
	}
	return *o.Threshold
}

type CodeSpec struct {
	Interactive    bool              `json:"interactive,omitempty"`
	Profile        string            `json:"profile,omitempty"`
	Files          map[string]string `json:"files"`
	ProtectedPaths []string          `json:"protected_paths,omitempty"`
	OverlayFiles   map[string]string `json:"overlay_files,omitempty"`
	Command        []string          `json:"command"`
	TimeoutSeconds int               `json:"timeout_seconds"`
}

type EvalCase struct {
	ID             string          `json:"case_id"`
	SourceTraceID  string          `json:"source_trace_id"`
	Input          string          `json:"input"`
	InputRef       string          `json:"input_ref,omitempty"`
	RecordingSetID string          `json:"recording_set_id,omitempty"`
	Tools          []ToolCall      `json:"tools,omitempty"`
	Oracle         Oracle          `json:"oracle"`
	Code           *CodeSpec       `json:"code,omitempty"`
	PrefixHistory  []model.Message `json:"prefix_history,omitempty"`
	Budget         *InvokeBudget   `json:"budget,omitempty"`
}

type Dataset struct {
	Cases        []EvalCase `json:"cases"`
	JudgeVersion string     `json:"judge_version,omitempty"`
}

func ValidateDataset(d Dataset, redactCaseIDs bool) error {
	if len(d.Cases) == 0 {
		return errors.New("dataset has no cases")
	}
	seen := make(map[string]bool, len(d.Cases))
	for _, c := range d.Cases {
		if c.ID == "" || seen[c.ID] {
			if redactCaseIDs {
				return errors.New("empty or duplicate sealed case_id")
			}
			return fmt.Errorf("empty or duplicate case_id %q", c.ID)
		}
		seen[c.ID] = true
		if err := validateCase(c); err != nil {
			if redactCaseIDs {
				return errors.New("invalid sealed case")
			}
			return fmt.Errorf("case %s: %w", c.ID, err)
		}
	}
	return nil
}

func ValidateInputRef(ref string) error {
	if ref == "" {
		return nil
	}
	prefix, suffix, _ := strings.Cut(ref, "/")
	if (prefix != "bodies" && prefix != "traces") || suffix == "" || strings.Contains(ref, `\`) || slices.Contains(strings.Split(suffix, "/"), "..") {
		return errors.New("invalid input_ref")
	}
	return nil
}

func validateCase(c EvalCase) error {
	if err := ValidateInputRef(c.InputRef); err != nil {
		return err
	}
	if c.Input == "" && c.InputRef == "" {
		return errors.New("requires input or input_ref")
	}
	if len(c.Tools) > 0 && c.RecordingSetID == "" {
		return errors.New("with tools requires recording_set_id")
	}
	if !c.Oracle.HasScoringRule() && c.Code == nil {
		return errors.New("requires a scoring oracle or code check")
	}
	if c.Code != nil && len(c.Code.Command) == 0 {
		return errors.New("code requires a command")
	}
	if c.Oracle.Pattern != "" {
		if _, err := regexp.Compile(c.Oracle.Pattern); err != nil {
			return fmt.Errorf("invalid pattern: %w", err)
		}
	}
	if c.Oracle.HasRubric() && (c.Oracle.JudgeThreshold() < 0 || c.Oracle.JudgeThreshold() > 1) {
		return errors.New("judge threshold must be in [0, 1]")
	}
	if len(c.Oracle.RubricItems) > 0 {
		return ValidateRubric(c.Oracle.RubricItems)
	}
	return nil
}

type DatasetSummary struct {
	JudgeModels  []string `json:"judge_models,omitempty"`
	UsesJudge    bool     `json:"uses_judge,omitempty"`
	Version      string   `json:"version"`
	CaseCount    int      `json:"case_count"`
	CaseIDs      []string `json:"case_ids"`
	UsesTools    bool     `json:"uses_tools"`
	JudgeVersion string   `json:"judge_version,omitempty"`
}

func (d Dataset) Summary(version string) DatasetSummary {
	summary := DatasetSummary{
		Version:      version,
		CaseCount:    len(d.Cases),
		CaseIDs:      make([]string, len(d.Cases)),
		JudgeVersion: d.JudgeVersion,
	}
	for i, c := range d.Cases {
		summary.CaseIDs[i] = c.ID
		if c.Oracle.HasRubric() {
			summary.UsesJudge = true
			if c.Oracle.Model != "" {
				summary.JudgeModels = append(summary.JudgeModels, c.Oracle.Model)
			}
		}
		summary.UsesTools = summary.UsesTools || len(c.Tools) > 0
	}
	slices.Sort(summary.JudgeModels)
	summary.JudgeModels = slices.Compact(summary.JudgeModels)
	return summary
}

type JobSummary struct {
	Completed       int     `json:"completed"`
	Passed          int     `json:"passed"`
	ExecutionFailed int     `json:"execution_failed"`
	PassRate        float64 `json:"pass_rate"`
	TrialsPerCase   int     `json:"trials_per_case"`
	PassAtK         float64 `json:"pass_at_k"`
	PassPowK        float64 `json:"pass_pow_k"`
	TotalCostMicros int64   `json:"total_cost_micros"`
	SafetyVetos     int     `json:"safety_vetos"`
	AbortedTasks    int     `json:"aborted_tasks"`
}

type EvalResult struct {
	JobID          string             `json:"job_id,omitempty"`
	CaseID         string             `json:"case_id"`
	TrialIdx       int                `json:"trial_idx,omitempty"`
	AttemptID      int64              `json:"attempt_id"`
	Passed         bool               `json:"passed"`
	ToolCallCount  int64              `json:"tool_call_count"`
	ToolErrorCount int64              `json:"tool_error_count"`
	LatencyMS      int64              `json:"latency_ms"`
	TokenUsage     int64              `json:"token_usage"`
	JudgeRequired  bool               `json:"judge_required"`
	JudgeScore     *float64           `json:"judge_score,omitempty"`
	JudgeTokens    int64              `json:"judge_tokens"`
	CostMicros     int64              `json:"cost_micros,omitempty"`
	ArtifactsRef   string             `json:"artifacts_ref,omitempty"`
	RubricResults  []RubricItemResult `json:"rubric_results,omitempty"`
	WriteChecks    []WriteCheckResult `json:"write_checks,omitempty"`
	SafetyVeto     bool               `json:"safety_veto"`
	ExecutionError string             `json:"execution_error,omitempty"`
	Sources        map[string]int     `json:"sources,omitempty"`
}

type GateTotals struct {
	Cases       int64          `json:"cases"`
	Passed      int64          `json:"passed"`
	Calls       int64          `json:"calls"`
	Errors      int64          `json:"errors"`
	Tokens      int64          `json:"tokens"`
	P99         int64          `json:"p99"`
	Sources     map[string]int `json:"sources"`
	Trials      int64          `json:"trials,omitempty"`
	PassRate    float64        `json:"pass_rate,omitempty"`
	PassAtK     float64        `json:"pass_at_k,omitempty"`
	PassPowK    float64        `json:"pass_pow_k,omitempty"`
	CostMicros  int64          `json:"cost_micros,omitempty"`
	SafetyVetos int64          `json:"safety_vetos,omitempty"`
}

type GateResult struct {
	Significance *StatSignificance `json:"significance,omitempty"`
	Status       string            `json:"status"`
	Reason       string            `json:"reason"`
	Baseline     GateTotals        `json:"baseline"`
	Candidate    GateTotals        `json:"candidate"`
	Checks       map[string]bool   `json:"checks"`
	Wins         int               `json:"wins,omitempty"`
	Losses       int               `json:"losses,omitempty"`
	Ties         int               `json:"ties,omitempty"`
	CostROIRatio float64           `json:"cost_roi_ratio,omitempty"`
}

type SealedGateResult struct {
	GeneralizationGapCILow  float64           `json:"generalization_gap_ci_low,omitempty"`
	GeneralizationGapCIHigh float64           `json:"generalization_gap_ci_high,omitempty"`
	SealedSignificance      *StatSignificance `json:"sealed_significance,omitempty"`
	Status                  string            `json:"status"`
	Reason                  string            `json:"reason,omitempty"`
	VisiblePassRate         float64           `json:"visible_pass_rate"`
	SealedPassRate          float64           `json:"sealed_pass_rate"`
	GeneralizationGap       float64           `json:"generalization_gap"`
	SealedPassPowK          float64           `json:"sealed_pass_pow_k"`
	CandidateSafetyVetos    int64             `json:"candidate_safety_vetos"`
}
