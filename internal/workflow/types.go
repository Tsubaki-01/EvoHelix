// Package workflow owns durable step transitions and lease recovery.
package workflow

import "encoding/json"

const (
	TaskPending    = "PENDING"
	TaskRunning    = "RUNNING"
	TaskWaitingLLM = "WAITING_LLM"
	TaskSucceeded  = "SUCCEEDED"
	TaskFailed     = "FAILED"

	JobPending   = "PENDING"
	JobRunning   = "RUNNING"
	JobCompleted = "COMPLETED"
)

type Task struct {
	ID            string
	JobID         string
	ItemKey       string
	ConfigVersion string
	WorkerID      string
	Attempt       int64
	Step          int
	Retries       int
	SpecJSON      json.RawMessage
	StateJSON     json.RawMessage
}
