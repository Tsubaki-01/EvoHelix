package proxy

import (
	"context"
	"encoding/json"
	"maps"
	"sync"
)

type patch map[string]json.RawMessage

// SessionOverlay keeps replayed writes local to one execution attempt.
type SessionOverlay struct {
	mu       sync.RWMutex
	sessions fifoMap[string, map[string]patch]
}

func NewSessionOverlay(capacity int) *SessionOverlay {
	return &SessionOverlay{sessions: fifoMap[string, map[string]patch]{capacity: capacity}}
}

func scopedKey(namespace, key string) string {
	if namespace == "" {
		return key
	}
	return namespace + ":" + key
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

func (o *SessionOverlay) ApplyWrite(_ context.Context, executionID, namespace string, args json.RawMessage) error {
	var fields patch
	if json.Unmarshal(args, &fields) != nil || len(fields) == 0 {
		return nil
	}
	key := scopedKey(namespace, entityKey(fields))
	o.mu.Lock()
	defer o.mu.Unlock()
	session := o.sessions.values[executionID]
	if session == nil {
		session = make(map[string]patch)
		o.sessions.set(executionID, session)
	}
	// Publish an immutable patch so readers can merge large responses outside the lock.
	if previous := session[key]; previous != nil {
		merged := maps.Clone(previous)
		maps.Copy(merged, fields)
		fields = merged
	}
	session[key] = fields
	return nil
}

func (o *SessionOverlay) OverlayRead(_ context.Context, executionID, namespace string, args json.RawMessage, base []byte) ([]byte, bool, error) {
	o.mu.RLock()
	session := o.sessions.values[executionID]
	o.mu.RUnlock()
	if session == nil {
		return nil, false, nil
	}
	var fields patch
	if json.Unmarshal(args, &fields) != nil {
		return nil, false, nil
	}
	key := entityKey(fields)
	o.mu.RLock()
	common := session[scopedKey(namespace, "*")]
	var specific patch
	if key != "*" {
		specific = session[scopedKey(namespace, key)]
	}
	o.mu.RUnlock()
	body, ok := mergeOverlay(base, common, specific)
	return body, ok, nil
}

func mergeOverlay(base []byte, common, specific patch) ([]byte, bool) {
	if common == nil && specific == nil {
		return nil, false
	}
	var result patch
	if json.Unmarshal(base, &result) != nil || result == nil {
		return nil, false
	}
	maps.Copy(result, common)
	maps.Copy(result, specific)
	raw, err := json.Marshal(result)
	return raw, err == nil
}
