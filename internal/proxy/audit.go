package proxy

import (
	"bytes"
	"encoding/json"
	"sync"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

// OverlayStore applies execution-local effects to replayed tools.
type OverlayStore interface {
	ApplyWrite(executionID, tool string, args json.RawMessage)
	OverlayRead(executionID, tool string, args json.RawMessage, base []byte) ([]byte, bool)
}

// writeAudit keeps writes in arrival order and evicts whole executions FIFO.
type writeAudit struct {
	mu          sync.RWMutex
	byExecution fifoMap[string, []protocol.WriteIntent]
}

func (a *writeAudit) record(in Invocation, source string) {
	args := bytes.Clone(in.Args)
	a.mu.Lock()
	defer a.mu.Unlock()
	rows := append(a.byExecution.values[in.Execution], protocol.WriteIntent{
		ExecutionID: in.Execution, Set: in.Set, CaseID: in.Case, Tool: in.Tool,
		Args: args, Source: source, RecordedAt: time.Now().UTC(),
	})
	a.byExecution.set(in.Execution, rows)
}

func (a *writeAudit) writes(id string) []protocol.WriteIntent {
	a.mu.RLock()
	defer a.mu.RUnlock()
	rows := a.byExecution.values[id]
	out := make([]protocol.WriteIntent, len(rows))
	copy(out, rows)
	return out
}
