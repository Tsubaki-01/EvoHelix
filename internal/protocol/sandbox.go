package protocol

type SandboxExecSpec struct {
	ExecutionID    string            `json:"execution_id"`
	Profile        string            `json:"profile,omitempty"`
	LeaseTags      map[string]string `json:"lease_tags,omitempty"`
	Files          map[string]string `json:"files"`
	ProtectedPaths []string          `json:"protected_paths,omitempty"`
	OverlayFiles   map[string]string `json:"overlay_files,omitempty"`
	Command        []string          `json:"command"`
	TimeoutSeconds int               `json:"timeout_seconds"`
}

type SandboxExecResult struct {
	Passed       bool   `json:"passed"`
	CASConflicts int    `json:"cas_conflicts"`
	ExitCode     int    `json:"exit_code"`
	Output       string `json:"output"`
	TimedOut     bool   `json:"timed_out"`
	StartedMS    int64  `json:"started_unix_ms"`
	DurationMS   int64  `json:"duration_ms"`
	UID          string `json:"pod_uid"`
	StartupMS    int64  `json:"startup_ms"`
	Waited       bool   `json:"pool_wait"`
	Mode         string `json:"mode"`
}

type SandboxSessionExecRequest struct {
	Command        []string `json:"command"`
	TimeoutSeconds int      `json:"timeout_seconds,omitempty"`
}

type SandboxSessionExecResponse struct {
	ExitCode   int    `json:"exit_code"`
	Stdout     string `json:"stdout"`
	Stderr     string `json:"stderr"`
	TimedOut   bool   `json:"timed_out"`
	DurationMS int64  `json:"duration_ms"`
}
