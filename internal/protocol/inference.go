package protocol

import (
	"strconv"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
)

const (
	LaneOnline = "online"
	LaneEval   = "eval"

	MetaTaskID    = "task_id"
	MetaAttemptID = "attempt_id"
	MetaStep      = "step"
	MetaKind      = "kind"
)

type InferenceRequest struct {
	RequestID   string            `json:"request_id"`
	Lane        string            `json:"lane"`
	ModelID     string            `json:"model_id"`
	Provider    string            `json:"provider"`
	ReplyTarget string            `json:"reply_target,omitempty"`
	SessionKey  string            `json:"session_key,omitempty"`
	Input       model.Request     `json:"input"`
	Deadline    time.Time         `json:"deadline"`
	Traceparent string            `json:"traceparent,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

type InferenceReply struct {
	InferenceRequest
	Output       string           `json:"output"`
	ToolCalls    []model.ToolCall `json:"tool_calls,omitempty"`
	FinishReason string           `json:"finish_reason,omitempty"`
	Usage        model.Usage      `json:"usage"`
	Error        string           `json:"error,omitempty"`
}

type ExecutionUsage struct {
	ExecutionID      string `json:"execution_id"`
	PromptTokens     int64  `json:"prompt_tokens"`
	CompletionTokens int64  `json:"completion_tokens"`
	TotalTokens      int64  `json:"total_tokens"`
	CostMicros       int64  `json:"cost_micros"`
	LLMTurns         int64  `json:"llm_turns"`
}

func (r InferenceRequest) TaskID() string { return r.Metadata[MetaTaskID] }

func (r InferenceRequest) AttemptID() int64 {
	id, _ := strconv.ParseInt(r.Metadata[MetaAttemptID], 10, 64)
	return id
}

func (r InferenceRequest) Step() int {
	step, _ := strconv.Atoi(r.Metadata[MetaStep])
	return step
}

func (r InferenceRequest) Kind() string { return r.Metadata[MetaKind] }

func (r *InferenceRequest) SetTaskMeta(taskID string, attemptID int64, step int, kind string) {
	if r.Metadata == nil {
		r.Metadata = make(map[string]string, 4)
	}
	r.Metadata[MetaTaskID] = taskID
	r.Metadata[MetaAttemptID] = strconv.FormatInt(attemptID, 10)
	r.Metadata[MetaStep] = strconv.Itoa(step)
	r.Metadata[MetaKind] = kind
}
