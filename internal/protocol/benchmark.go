package protocol

import (
	"cmp"
	"slices"
	"time"
)

type PlatformEndpoints struct {
	SchedulerURL string `json:"scheduler_url"`
	BenchmarkURL string `json:"benchmark_url"`
	ReleaseURL   string `json:"release_url"`
}

type FailureCluster struct {
	SemanticLabel       string   `json:"semantic_label,omitempty"`
	FamilyCount         int      `json:"family_count,omitempty"`
	ErrorType           string   `json:"error_type"`
	ToolName            string   `json:"tool_name"`
	SignalType          string   `json:"signal_type"`
	Count               int      `json:"count"`
	SampleTraces        []string `json:"sample_traces"`
	RepresentativeInput string   `json:"representative_input"`
}

type OptimizeTriggerRequest struct {
	TriggerID             string            `json:"trigger_id"`
	Reason                string            `json:"reason"`
	ParentVersion         string            `json:"parent_version"`
	VisibleDatasetVersion string            `json:"visible_dataset_version"`
	SealedDatasetRef      string            `json:"sealed_dataset_ref"`
	ClusterSummary        []FailureCluster  `json:"cluster_summary"`
	PlatformEndpoints     PlatformEndpoints `json:"platform_endpoints"`
	TriggeredAt           time.Time         `json:"triggered_at"`
}

type OptimizeTriggerResponse struct {
	Accepted bool   `json:"accepted"`
	RunID    string `json:"run_id"`
	Message  string `json:"message"`
}

type RubricFailureStat struct {
	ID              string   `json:"id"`
	Level           string   `json:"level"`
	FailCount       int      `json:"fail_count"`
	SampleEvidences []string `json:"sample_evidences"`
}

type WriteFailureStat struct {
	Tool          string   `json:"tool"`
	FailCount     int      `json:"fail_count"`
	SampleReasons []string `json:"sample_reasons"`
}

type ToolFailureStat struct {
	Tool       string `json:"tool"`
	ErrorCount int    `json:"error_count"`
}

type JobDiagnostics struct {
	JobID                  string              `json:"job_id"`
	DatasetVersion         string              `json:"dataset_version"`
	ConfigVersion          string              `json:"config_version"`
	TotalTrials            int                 `json:"total_trials"`
	FailedTrials           int                 `json:"failed_trials"`
	PassRate               float64             `json:"pass_rate"`
	SafetyVetos            int                 `json:"safety_vetos"`
	TopFailedRubrics       []RubricFailureStat `json:"top_failed_rubrics"`
	TopWriteFailures       []WriteFailureStat  `json:"top_write_failures"`
	TopToolErrors          []ToolFailureStat   `json:"top_tool_errors"`
	SampleFailureArtifacts []string            `json:"sample_failure_artifacts"`
}

type DraftRubricsRequest struct {
	Cases      []EvalCase `json:"cases"`
	JudgeModel string     `json:"judge_model"`
	DomainHint string     `json:"domain_hint"`
}

type DraftRubricsResponse struct {
	Cases []EvalCase `json:"cases"`
}

type TriageItem struct {
	ID             string    `json:"id"`
	TraceID        string    `json:"trace_id"`
	ErrorType      string    `json:"error_type"`
	ToolName       string    `json:"tool_name"`
	SignalType     string    `json:"signal_type"`
	Input          string    `json:"input"`
	CorrectionText string    `json:"correction_text"`
	Status         string    `json:"status"`
	Oracle         *Oracle   `json:"oracle"`
	CreatedAt      time.Time `json:"created_at"`
	UpdatedAt      time.Time `json:"updated_at"`
}

type CaseAnnotation struct {
	CaseID string     `json:"case_id"`
	Tools  []ToolCall `json:"tools"`
	Oracle Oracle     `json:"oracle"`
}

type MineRequest struct {
	WindowSeconds    int                       `json:"window_seconds"`
	ParentVersion    string                    `json:"parent_version"`
	DatasetVersion   string                    `json:"dataset_version"`
	JudgeVersion     string                    `json:"judge_version"`
	SealedDatasetRef string                    `json:"sealed_dataset_ref"`
	Annotations      map[string]CaseAnnotation `json:"annotations"`
	TriggerOptimizer bool                      `json:"trigger_optimizer"`
}

type MineReport struct {
	WindowSeconds  int              `json:"window_seconds"`
	TotalScanned   int              `json:"total_scanned"`
	Clusters       []FailureCluster `json:"clusters"`
	TrainingSplit  []string         `json:"training_split"`
	EvalSplit      []string         `json:"eval_split"`
	DatasetVersion string           `json:"dataset_version"`
	TriageAdded    int              `json:"triage_added"`
	Triggered      bool             `json:"triggered"`
	TriggerID      string           `json:"trigger_id"`
}

type ExperimentMetrics struct {
	PassRate      float64 `json:"pass_rate"`
	PassPowK      float64 `json:"pass_pow_k"`
	PassAtK       float64 `json:"pass_at_k"`
	ToolErrorRate float64 `json:"tool_error_rate"`
	CostMicros    int64   `json:"cost_micros"`
	P99LatencyMS  int64   `json:"p99_latency_ms"`
	SafetyVetos   int64   `json:"safety_vetos"`
}

type ExperimentRecord struct {
	ExperimentID    string            `json:"experiment_id"`
	ParentID        string            `json:"parent_id,omitempty"`
	ParentVersion   string            `json:"parent_version"`
	ConfigVersion   string            `json:"config_version"`
	DatasetVersion  string            `json:"dataset_version"`
	JobID           string            `json:"job_id,omitempty"`
	ReleaseID       string            `json:"release_id,omitempty"`
	Hypothesis      string            `json:"hypothesis,omitempty"`
	MutationSummary string            `json:"mutation_summary,omitempty"`
	Metrics         ExperimentMetrics `json:"metrics"`
	Status          string            `json:"status"`
	Tags            map[string]string `json:"tags,omitempty"`
	CreatedAt       time.Time         `json:"created_at"`
}

func dominates(a, b ExperimentMetrics) bool {
	return a.PassRate >= b.PassRate && a.PassPowK >= b.PassPowK &&
		a.CostMicros <= b.CostMicros && a.P99LatencyMS <= b.P99LatencyMS &&
		(a.PassRate > b.PassRate || a.PassPowK > b.PassPowK ||
			a.CostMicros < b.CostMicros || a.P99LatencyMS < b.P99LatencyMS)
}

// ParetoFrontier keeps all non-dominated experiments, including objective ties.
func ParetoFrontier(records []ExperimentRecord) []ExperimentRecord {
	eligible := make([]ExperimentRecord, 0, len(records))
	for _, r := range records {
		if r.Metrics.SafetyVetos > 0 || r.Status == "rejected_safety" || r.Status == "rejected_gate" || r.Status == "rejected_overfit" {
			continue
		}
		eligible = append(eligible, r)
	}
	slices.SortFunc(eligible, func(a, b ExperimentRecord) int {
		return cmp.Or(
			cmp.Compare(b.Metrics.PassRate, a.Metrics.PassRate),
			cmp.Compare(b.Metrics.PassPowK, a.Metrics.PassPowK),
			cmp.Compare(a.Metrics.CostMicros, b.Metrics.CostMicros),
			cmp.Compare(a.Metrics.P99LatencyMS, b.Metrics.P99LatencyMS),
			cmp.Compare(a.ExperimentID, b.ExperimentID),
		)
	})
	// In this order every possible dominator precedes the current record.
	frontier := eligible[:0]
	for _, r := range eligible {
		if !slices.ContainsFunc(frontier, func(other ExperimentRecord) bool {
			return dominates(other.Metrics, r.Metrics)
		}) {
			frontier = append(frontier, r)
		}
	}
	return frontier
}

type JudgeCalibrationSample struct {
	SampleID       string       `json:"sample_id"`
	Input          string       `json:"input"`
	Output         string       `json:"output"`
	Rubric         string       `json:"rubric,omitempty"`
	RubricItems    []RubricItem `json:"rubric_items"`
	Threshold      *float64     `json:"threshold,omitempty"`
	ExpectedPassed bool         `json:"expected_passed"`
	ExpectedVeto   bool         `json:"expected_veto,omitempty"`
	BiasTrap       string       `json:"bias_trap,omitempty"`
}

type JudgeCalibrationRequest struct {
	JudgeVersion      string                   `json:"judge_version"`
	JudgeModel        string                   `json:"judge_model"`
	Samples           []JudgeCalibrationSample `json:"samples"`
	MinKappa          float64                  `json:"min_kappa,omitempty"`
	MaxVetoFNR        *float64                 `json:"max_veto_fnr,omitempty"`
	MaxLengthBiasRate *float64                 `json:"max_length_bias_rate,omitempty"`
}

type ConfusionMatrix struct {
	TP int `json:"tp"`
	TN int `json:"tn"`
	FP int `json:"fp"`
	FN int `json:"fn"`
}

type JudgeCalibrationReport struct {
	JudgeVersion      string          `json:"judge_version"`
	JudgeModel        string          `json:"judge_model"`
	SampleCount       int             `json:"sample_count"`
	Confusion         ConfusionMatrix `json:"confusion"`
	Accuracy          float64         `json:"accuracy"`
	TPR               float64         `json:"tpr"`
	TNR               float64         `json:"tnr"`
	CohensKappa       float64         `json:"cohens_kappa"`
	KappaUndefined    bool            `json:"kappa_undefined,omitempty"`
	VetoFNR           float64         `json:"veto_fnr"`
	LengthBiasRate    float64         `json:"length_bias_rate"`
	MinKappa          float64         `json:"min_kappa"`
	MaxVetoFNR        float64         `json:"max_veto_fnr"`
	MaxLengthBiasRate float64         `json:"max_length_bias_rate"`
	Passed            bool            `json:"passed"`
	Reason            string          `json:"reason,omitempty"`
	CalibratedAt      time.Time       `json:"calibrated_at"`
}
