package protocol

import (
	"encoding/json"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
)

const (
	EvalModeFull       = "full"
	EvalModePrefixFork = "prefix_fork"
)

type WorkspaceSpec struct {
	Files          map[string]string `json:"files"`
	ProtectedPaths []string          `json:"protected_paths,omitempty"`
	Profile        string            `json:"profile,omitempty"`
}

type InvokeEndpoints struct {
	SandboxExecURL string `json:"sandbox_exec_url,omitempty"`
	LLMBaseURL     string `json:"llm_base_url"`
	ToolProxyURL   string `json:"tool_proxy_url"`
}

type InvokeBudget struct {
	TimeoutSeconds int   `json:"timeout_seconds,omitempty"`
	MaxTurns       int   `json:"max_turns,omitempty"`
	MaxCostMicros  int64 `json:"max_cost_micros,omitempty"`
}

type InvokeRequest struct {
	ExecutionID   string            `json:"execution_id"`
	JobID         string            `json:"job_id"`
	CaseID        string            `json:"case_id"`
	TrialIdx      int               `json:"trial_idx"`
	Mode          string            `json:"mode"`
	Input         string            `json:"input"`
	InputRef      string            `json:"input_ref,omitempty"`
	PrefixHistory []model.Message   `json:"prefix_history,omitempty"`
	Tools         []ToolCall        `json:"tools,omitempty"`
	Workspace     *WorkspaceSpec    `json:"workspace,omitempty"`
	ConfigVersion string            `json:"config_version"`
	ConfigModel   string            `json:"config_model"`
	ConfigPayload json.RawMessage   `json:"config_payload,omitempty"`
	Endpoints     InvokeEndpoints   `json:"endpoints"`
	InjectHeaders map[string]string `json:"inject_headers"`
	Budget        InvokeBudget      `json:"budget"`
}

type InvokeStep struct {
	Kind         string `json:"kind"`
	Tool         string `json:"tool,omitempty"`
	Status       int    `json:"status,omitempty"`
	Error        string `json:"error,omitempty"`
	ReplaySource string `json:"replay_source,omitempty"`
	DurationMS   int64  `json:"duration_ms"`
}

type InvokeArtifacts struct {
	Messages     []model.Message   `json:"messages,omitempty"`
	DeletedFiles []string          `json:"deleted_files,omitempty"`
	PatchFiles   map[string]string `json:"patch_files,omitempty"`
	GitDiff      string            `json:"git_diff,omitempty"`
	Steps        []InvokeStep      `json:"steps,omitempty"`
}

type InvokeResponse struct {
	Status       string          `json:"status"`
	Output       string          `json:"output,omitempty"`
	Error        string          `json:"error,omitempty"`
	Artifacts    InvokeArtifacts `json:"artifacts"`
	ToolCalls    int             `json:"tool_calls"`
	ToolErrors   int             `json:"tool_errors"`
	Sources      map[string]int  `json:"sources,omitempty"`
	LoopDetected bool            `json:"loop_detected,omitempty"`
}
