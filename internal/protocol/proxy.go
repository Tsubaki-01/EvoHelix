package protocol

import (
	"encoding/json"
	"time"
)

// WriteIntent describes a simulated tool write during replay.
type WriteIntent struct {
	ExecutionID string          `json:"execution_id"`
	Set         string          `json:"recording_set"`
	CaseID      string          `json:"case_id"`
	Tool        string          `json:"tool"`
	Args        json.RawMessage `json:"args"`
	Source      string          `json:"source"`
	RecordedAt  time.Time       `json:"recorded_at"`
}
