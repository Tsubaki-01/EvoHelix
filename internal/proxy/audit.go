package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

// OverlayStore applies execution-local effects to replayed tools.
type OverlayStore interface {
	ApplyWrite(ctx context.Context, executionID, tool string, args json.RawMessage) error
	// OverlayRead merges execution-local writes into base without mutating base.
	OverlayRead(ctx context.Context, executionID, tool string, args json.RawMessage, base []byte) ([]byte, bool, error)
}

type AuditStore interface {
	Record(ctx context.Context, in Invocation, source string) error
	Writes(ctx context.Context, executionID string) ([]protocol.WriteIntent, error)
}

type atomicWriteStore interface {
	RecordWriteAndApplyOverlay(ctx context.Context, in Invocation, source string) error
}

// writeAudit keeps writes in arrival order and evicts whole executions FIFO.
type writeAudit struct {
	mu          sync.RWMutex
	byExecution fifoMap[string, []protocol.WriteIntent]
}

func writeIntent(in Invocation, source string) *protocol.WriteIntent {
	return &protocol.WriteIntent{
		ExecutionID: in.Execution, Set: in.Set, CaseID: in.Case, Tool: in.Tool,
		Args: in.Args, Source: source, RecordedAt: time.Now().UTC(),
	}
}

func (a *writeAudit) Record(_ context.Context, in Invocation, source string) error {
	in.Args = bytes.Clone(in.Args)
	a.mu.Lock()
	defer a.mu.Unlock()
	rows := append(a.byExecution.values[in.Execution], *writeIntent(in, source))
	a.byExecution.set(in.Execution, rows)
	return nil
}

func (a *writeAudit) Writes(_ context.Context, id string) ([]protocol.WriteIntent, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	rows := a.byExecution.values[id]
	out := make([]protocol.WriteIntent, len(rows))
	copy(out, rows)
	return out, nil
}
