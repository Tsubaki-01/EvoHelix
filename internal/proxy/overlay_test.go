package proxy

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

func TestZeroValueSessionOverlay(t *testing.T) {
	var o SessionOverlay
	o.ApplyWrite(context.Background(), "run", "write", json.RawMessage(`{"id":"a","status":"done"}`))
	if got, ok, err := o.OverlayRead(context.Background(), "run", "read", json.RawMessage(`{"id":"a"}`), []byte("{}")); err != nil || !ok || string(got) != `{"id":"a","status":"done"}` {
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
	o.ApplyWrite(context.Background(), first, "set", json.RawMessage(`{"status":"default","common":true}`))
	o.ApplyWrite(context.Background(), first, "update", json.RawMessage(`{"id":"a","key":"ignore","status":"new"}`))
	o.ApplyWrite(context.Background(), first, "update", json.RawMessage(`{"order_id":"a","version":2}`))
	got, ok, err := o.OverlayRead(context.Background(), first, "read", args, base)
	if err != nil || !ok || string(got) != `{"common":true,"count":9007199254740993,"id":"a","key":"ignore","order_id":"a","status":"new","version":2}` || string(base) != sealed {
		t.Fatalf("read=%s changed base=%s", got, base)
	}
	if _, ok, err := o.OverlayRead(context.Background(), second, "read", args, base); err != nil || ok {
		t.Fatal("patch leaked to another attempt")
	}
	if _, ok, err := o.OverlayRead(context.Background(), first, "read", args, []byte("[]")); err != nil || ok {
		t.Fatal("patched non-object")
	}
	if got, ok, err := o.OverlayRead(context.Background(), first, "read", json.RawMessage(`{"id":"b"}`), []byte("{}")); err != nil || !ok || string(got) != `{"common":true,"status":"default"}` {
		t.Fatalf("wildcard=%s", got)
	}
	o.ApplyWrite(context.Background(), second, "update", json.RawMessage(`{"ticket_id":42,"status":"active"}`))
	o.ApplyWrite(context.Background(), first, "update", json.RawMessage(`{"id":"a","count":2}`))
	o.ApplyWrite(context.Background(), "third", "update", json.RawMessage(`{"key":"x"}`))
	if _, ok, err := o.OverlayRead(context.Background(), first, "read", args, base); err != nil || ok {
		t.Fatal("oldest execution retained")
	}
	if got, ok, err := o.OverlayRead(context.Background(), second, "read", json.RawMessage(`{"id":"","resource_id":42}`), []byte("{}")); err != nil || !ok || string(got) != `{"status":"active","ticket_id":42}` {
		t.Fatalf("second=%s", got)
	}
}

func TestExecutionAuditSlashes(t *testing.T) {
	svc := NewService(memoryObjects{}, nil, nil, testPolicies())
	svc.Audit.Record(context.Background(), Invocation{Execution: "task-1/2", Tool: "write", Args: json.RawMessage(`{"id":1}`)}, "mock_write")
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
