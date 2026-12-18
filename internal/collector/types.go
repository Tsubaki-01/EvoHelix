// Package collector implements memory-bounded tail-sampled trace collection
// with dual lock-free ring buffers, object-store offloading, and a framed WAL.
package collector

import (
	"context"
	"io"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	inlineLimit    = 64 << 10  // Payloads above 64 KiB offload to MinIO.
	maxRecordBytes = 900 << 10 // Safe ceiling under Kafka's 1 MiB batch limit.
	blockSize      = 4096
	metadataCharge = 512
)

// Tool records a single external tool call summary attached to a gateway trace.
type Tool struct {
	Name           string `json:"name"`
	ErrorType      string `json:"error_type,omitempty"`
	Status         int    `json:"status,omitempty"`
	Body           string `json:"body,omitempty"`
	BodyRef        string `json:"body_ref,omitempty"`
	BodyState      string `json:"body_state,omitempty"`
	OriginalLength int64  `json:"original_length"`
}

// Event is the canonical gateway trace event emitted to Kafka prod.traces.
type Event struct {
	EventID        string    `json:"event_id"`
	TraceID        string    `json:"trace_id"`
	Traceparent    string    `json:"-"`
	OccurredAt     time.Time `json:"occurred_at"`
	EventType      string    `json:"event_type"`
	SessionID      string    `json:"session_id"`
	ToolName       string    `json:"tool_name"`
	ErrorType      string    `json:"error_type"`
	SignalType     string    `json:"signal_type"`
	SignalValue    float64   `json:"signal_value"`
	CorrectionText string    `json:"correction_text"`
	LoopDetected   bool      `json:"loop_detected"`
	LatencyMS      int64     `json:"latency_ms"`
	TTFTMS         int64     `json:"ttft_ms"`
	ConfigVersion  string    `json:"config_version"`
	Output         string    `json:"output,omitempty"`
	OutputRef      string    `json:"output_ref,omitempty"`
	OutputState    string    `json:"output_state,omitempty"`
	Input          string    `json:"input"`
	InputRef       string    `json:"input_ref"`
	InputState     string    `json:"input_state"`
	OriginalLength int64     `json:"original_length"`
	Tools          []Tool    `json:"tools"`
	Status         string    `json:"status"`
	RecordingSetID string    `json:"recording_set_id"`
	ReleaseID      string    `json:"release_id"`
	Cohort         string    `json:"cohort"`
	Stage          int       `json:"stage"`
}

// Record holds an encoded trace ready for Kafka publication or framed WAL storage.
type Record struct {
	Key         []byte
	Traceparent []byte
	Value       []byte
}

func (r Record) charge() int64 {
	return int64(cap(r.Key)+cap(r.Traceparent)+cap(r.Value)) + metadataCharge
}

// ObjectWriter streams oversized payloads into object storage (MinIO).
type ObjectWriter interface {
	StreamPut(ctx context.Context, key string, reader io.Reader, size int64) error
}

// Sink publishes batches of encoded records to the downstream message bus.
type Sink interface {
	// Write returns one error per record in input order, or nil when all succeeded.
	Write(ctx context.Context, records []Record) []error
}

// SpanCapture captures streaming payload fragments for a single request.
type SpanCapture interface {
	Field(name string, chunk []byte)
	Finish(event Event)
}

// Recorder is the gateway-facing trace capture abstraction.
type Recorder interface {
	Begin(ctx context.Context) SpanCapture
	Close(ctx context.Context) error
	RegisterMetrics(reg prometheus.Registerer)
}
