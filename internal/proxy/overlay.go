package proxy

import (
	"encoding/json"
	"maps"
	"sync"
)

type patch map[string]json.RawMessage

// SessionOverlay keeps replayed writes local to one execution attempt.
type SessionOverlay struct {
	mu       sync.RWMutex
	capacity int
	order    []string
	sessions map[string]map[string]patch
}

func NewSessionOverlay(capacity int) *SessionOverlay {
	if capacity <= 0 {
		capacity = 4096
	}
	return &SessionOverlay{capacity: capacity, sessions: make(map[string]map[string]patch)}
}

func entityKey(fields patch) string {
	for _, name := range []string{"id", "key", "order_id", "ticket_id", "resource_id"} {
		raw := fields[name]
		if len(raw) == 0 || string(raw) == "null" {
			continue
		}
		if raw[0] != '"' {
			return string(raw)
		}
		var id string
		if json.Unmarshal(raw, &id) == nil && id != "" {
			return id
		}
	}
	return "*"
}

func (o *SessionOverlay) ApplyWrite(executionID, tool string, args json.RawMessage) {
	var fields patch
	if json.Unmarshal(args, &fields) != nil || len(fields) == 0 {
		return
	}
	key := entityKey(fields)
	o.mu.Lock()
	defer o.mu.Unlock()
	session := o.sessions[executionID]
	if session == nil {
		if len(o.order) == o.capacity {
			delete(o.sessions, o.order[0])
			o.order = o.order[1:]
		}
		o.order = append(o.order, executionID)
		session = make(map[string]patch)
		o.sessions[executionID] = session
	}
	// Publish an immutable patch so readers can merge large responses outside the lock.
	if previous := session[key]; previous != nil {
		merged := maps.Clone(previous)
		maps.Copy(merged, fields)
		fields = merged
	}
	session[key] = fields
}

func (o *SessionOverlay) OverlayRead(executionID, tool string, args json.RawMessage, base []byte) ([]byte, bool) {
	var fields patch
	if json.Unmarshal(args, &fields) != nil {
		return nil, false
	}
	key := entityKey(fields)
	o.mu.RLock()
	session := o.sessions[executionID]
	common, specific := session["*"], session[key]
	o.mu.RUnlock()
	if common == nil && specific == nil {
		return nil, false
	}
	var result patch
	if json.Unmarshal(base, &result) != nil || result == nil {
		return nil, false
	}
	maps.Copy(result, common)
	if key != "*" {
		maps.Copy(result, specific)
	}
	raw, err := json.Marshal(result)
	return raw, err == nil
}
