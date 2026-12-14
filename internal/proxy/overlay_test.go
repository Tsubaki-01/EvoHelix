package proxy

import (
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

func TestZeroValueSessionOverlay(t *testing.T) {
	var o SessionOverlay
	o.ApplyWrite("run", "write", json.RawMessage(`{"id":"a","status":"done"}`))
	if got, ok := o.OverlayRead("run", "read", json.RawMessage(`{"id":"a"}`), []byte("{}")); !ok || string(got) != `{"id":"a","status":"done"}` {
		t.Fatalf("overlay: %s %v", got, ok)
	}
}

func TestSessionOverlay(t *testing.T) {
	o := NewSessionOverlay(2)
	const first = "task-1/1"
	const second = "task-1/2"
	const sealed = `{"id":"a","status":"old","count":9007199254740993}`
	base := []byte(sealed)
	args := json.RawMessage(`{"id":"a"}`)
	o.ApplyWrite(first, "set", json.RawMessage(`{"status":"default","common":true}`))
	o.ApplyWrite(first, "update", json.RawMessage(`{"id":"a","key":"ignore","status":"new"}`))
	o.ApplyWrite(first, "update", json.RawMessage(`{"order_id":"a","version":2}`))
	got, ok := o.OverlayRead(first, "read", args, base)
	if !ok || string(got) != `{"common":true,"count":9007199254740993,"id":"a","key":"ignore","order_id":"a","status":"new","version":2}` || string(base) != sealed {
		t.Fatalf("read=%s changed base=%s", got, base)
	}
	if _, ok := o.OverlayRead(second, "read", args, base); ok {
		t.Fatal("patch leaked to another attempt")
	}
	if _, ok := o.OverlayRead(first, "read", args, []byte("[]")); ok {
		t.Fatal("patched non-object")
	}
	if got, ok := o.OverlayRead(first, "read", json.RawMessage(`{"id":"b"}`), []byte("{}")); !ok || string(got) != `{"common":true,"status":"default"}` {
		t.Fatalf("wildcard=%s", got)
	}
	o.ApplyWrite(second, "update", json.RawMessage(`{"ticket_id":42,"status":"active"}`))
	o.ApplyWrite(first, "update", json.RawMessage(`{"id":"a","count":2}`))
	o.ApplyWrite("third", "update", json.RawMessage(`{"key":"x"}`))
	if _, ok := o.OverlayRead(first, "read", args, base); ok {
		t.Fatal("oldest execution retained")
	}
	if got, ok := o.OverlayRead(second, "read", json.RawMessage(`{"id":"","resource_id":42}`), []byte("{}")); !ok || string(got) != `{"status":"active","ticket_id":42}` {
		t.Fatalf("second=%s", got)
	}
}

func TestExecutionAuditSlashes(t *testing.T) {
	svc := NewService(memoryObjects{}, nil, nil, nil)
	svc.audit.record(Invocation{Execution: "task-1/2", Tool: "write", Args: json.RawMessage(`{"id":1}`)}, "mock_write")
	h := HTTPHandler(svc, "", nil)
	for _, id := range []string{"task-1/2", "task-1%2F2"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/v2/executions/"+id+"/writes", nil))
		var got []protocol.WriteIntent
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != 200 || len(got) != 1 || got[0].ExecutionID != "task-1/2" {
			t.Fatalf("audit %s: %d %s %v", id, w.Code, w.Body, err)
		}
	}
}
