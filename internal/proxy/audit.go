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

const maxAuditExecutions = 4096

// WriteAudit keeps writes in arrival order and evicts whole executions FIFO.
type WriteAudit struct {
	mu          sync.RWMutex
	order       []string
	byExecution map[string][]protocol.WriteIntent
}

func (a *WriteAudit) record(in Invocation, source string) {
	args := bytes.Clone(in.Args)
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.byExecution == nil {
		a.byExecution = make(map[string][]protocol.WriteIntent)
	}
	if _, ok := a.byExecution[in.Execution]; !ok {
		if len(a.order) == maxAuditExecutions {
			delete(a.byExecution, a.order[0])
			a.order = a.order[1:]
		}
		a.order = append(a.order, in.Execution)
	}
	a.byExecution[in.Execution] = append(a.byExecution[in.Execution], protocol.WriteIntent{
		ExecutionID: in.Execution, Set: in.Set, CaseID: in.Case, Tool: in.Tool,
		Args: args, Source: source, RecordedAt: time.Now().UTC(),
	})
}

func (a *WriteAudit) writes(id string) []protocol.WriteIntent {
	a.mu.RLock()
	defer a.mu.RUnlock()
	rows := a.byExecution[id]
	out := make([]protocol.WriteIntent, len(rows))
	copy(out, rows)
	return out
}
