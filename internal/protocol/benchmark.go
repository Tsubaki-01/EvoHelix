package protocol

import "time"

type PlatformEndpoints struct {
	SchedulerURL string `json:"scheduler_url"`
	BenchmarkURL string `json:"benchmark_url"`
	ReleaseURL   string `json:"release_url"`
}

type FailureCluster struct {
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
