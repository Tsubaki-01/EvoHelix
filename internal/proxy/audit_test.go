package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

type testOverlay struct {
	writes []string
	reads  []string
}

func (o *testOverlay) ApplyWrite(_ context.Context, id, namespace string, args json.RawMessage) error {
	o.writes = append(o.writes, id+"/"+namespace+"/"+string(args))
	return nil
}

func (o *testOverlay) OverlayRead(_ context.Context, id, namespace string, args json.RawMessage, base []byte) ([]byte, bool, error) {
	o.reads = append(o.reads, id+"/"+namespace+"/"+string(args)+"/"+string(base))
	if id != "run-1" {
		return nil, false, nil
	}
	base = bytes.Clone(base)
	base[0] = '9'
	return base, true, nil
}

func TestWriteIntentHTTP(t *testing.T) {
	ctx := context.Background()
	svc := NewService(memoryObjects{}, nil, nil, testPolicies())
	in := Invocation{Mode: "record", Set: "set", Case: "case", Execution: "run-1", Tool: "write", Args: json.RawMessage(`{"id":1}`)}
	if _, err := svc.Call(ctx, in, func(context.Context, Invocation) (Response, error) {
		return Response{Status: 200, Body: json.RawMessage(`{"done":true}`)}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := svc.Seal(ctx, in.Set); err != nil {
		t.Fatal(err)
	}
	handler := HTTPHandler(svc, "", nil)
	get := func(id string) string {
		t.Helper()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v2/executions/"+id+"/writes", nil))
		if w.Code != 200 || w.Header().Get("Content-Type") != "application/json" {
			t.Fatalf("GET status=%d body=%s", w.Code, w.Body)
		}
		return strings.TrimSpace(w.Body.String())
	}
	if got := get(in.Execution); got != "[]" {
		t.Fatalf("record mode produced audit: %s", got)
	}
	started := time.Now()
	for i, want := range []string{"L1", "mock_write"} {
		req := httptest.NewRequest(http.MethodPost, "/tools/write", strings.NewReader(fmt.Sprintf(`{"id":%d}`, i+1)))
		req.Header.Set("X-Replay-Mode", "replay")
		req.Header.Set("X-Recording-Set", in.Set)
		req.Header.Set("X-Case-ID", in.Case)
		req.Header.Set("X-Execution-ID", in.Execution)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != 200 || w.Header().Get("X-Replay-Source") != want {
			t.Fatalf("write status=%d source=%s body=%s", w.Code, w.Header().Get("X-Replay-Source"), w.Body)
		}
	}
	var writes []protocol.WriteIntent
	if err := json.Unmarshal([]byte(get(in.Execution)), &writes); err != nil || len(writes) != 2 {
		t.Fatalf("writes=%v err=%v", writes, err)
	}
	for i, w := range writes {
		if w.ExecutionID != in.Execution || w.Set != in.Set || w.CaseID != in.Case || w.Tool != "write" || string(w.Args) != fmt.Sprintf(`{"id":%d}`, i+1) ||
			w.Source != []string{"L1", "mock_write"}[i] || w.RecordedAt.Before(started) || w.RecordedAt.Location() != time.UTC {
			t.Fatalf("intent=%+v", w)
		}
	}
	if got := get("other"); got != "[]" {
		t.Fatalf("cross-execution leak: %s", got)
	}
	t.Log("GET /v2/executions/run-1/writes 200 sources=[L1 mock_write] other=[]")
}

func TestOverlayStore(t *testing.T) {
	ctx := context.Background()
	policies := testPolicies()
	for _, name := range []string{"read", "write"} {
		p := policies.policies[name]
		p.OverlayNamespace = "orders"
		policies.policies[name] = p
	}
	svc := NewService(memoryObjects{}, nil, nil, policies)
	overlay := &testOverlay{}
	svc.Overlay = overlay
	in := Invocation{Mode: "record", Set: "s", Case: "c", Execution: "run-1", Args: json.RawMessage(`{"id":"42","query":"red shoes"}`)}
	live := func(context.Context, Invocation) (Response, error) {
		return Response{Status: 200, Body: json.RawMessage("1")}, nil
	}
	for _, tool := range []string{"read", "write"} {
		in.Tool = tool
		if _, err := svc.Call(ctx, in, live); err != nil {
			t.Fatal(err)
		}
	}
	if err := svc.Seal(ctx, in.Set); err != nil {
		t.Fatal(err)
	}
	in.Mode = "replay"
	for _, tc := range []struct{ tool, id, args, source, body string }{
		{"write", "run-1", `{"id":"42","query":"red shoes"}`, "L1", "1"},
		{"write", "run-1", `{"id":"43"}`, "mock_write", `{"status":"complete"}`},
		{"write", "", `{"id":"44"}`, "mock_write", `{"status":"complete"}`},
		{"read", "run-1", `{"id":"42","query":"red shoes"}`, "L1", "9"},
		{"read", "run-1", `{"id":"42","query":"blue boots"}`, "L2", "9"},
		{"read", "run-1", `{"query":"red shoes"}`, "L2", "9"},
		{"read", "run-1", `{"id":"99"}`, "live_read", "9"},
		{"read", "run-2", `{"id":"42","query":"red shoes"}`, "L1", "1"},
		{"read", "", `{"id":"42","query":"red shoes"}`, "L1", "1"},
	} {
		in.Tool, in.Execution, in.Args = tc.tool, tc.id, json.RawMessage(tc.args)
		resp, err := svc.Call(ctx, in, live)
		if err != nil || resp.Source != tc.source || string(resp.Body) != tc.body {
			t.Fatalf("%+v: body=%s source=%s err=%v", tc, resp.Body, resp.Source, err)
		}
	}
	if len(overlay.writes) != 2 || overlay.writes[1] != `run-1/orders/{"id":"43"}` || len(overlay.reads) != 5 || !strings.HasPrefix(overlay.reads[0], "run-1/orders/") {
		t.Fatalf("overlay=%+v", overlay)
	}
	if len(auditRows(t, svc.Audit, "")) != 0 || len(auditRows(t, svc.Audit, "run-1")) != 2 {
		t.Fatal("incorrect write audit scope")
	}
}

func TestWriteAuditFIFO(t *testing.T) {
	var audit writeAudit
	args := json.RawMessage(`{"id":1}`)
	for i := range 4096 {
		audit.Record(context.Background(), Invocation{Execution: fmt.Sprint(i), Args: args}, "L1")
	}
	args[6] = '2'
	if string(auditRows(t, &audit, "1")[0].Args) != `{"id":1}` {
		t.Fatal("audit retained caller buffer")
	}
	audit.Record(context.Background(), Invocation{Execution: "0", Args: args}, "L1")
	audit.Record(context.Background(), Invocation{Execution: "new", Args: args}, "mock_write")
	if len(auditRows(t, &audit, "0")) != 0 || len(auditRows(t, &audit, "1")) != 1 || len(auditRows(t, &audit, "new")) != 1 {
		t.Fatal("expected FIFO eviction of execution 0")
	}
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			audit.Record(context.Background(), Invocation{Execution: "new", Args: args}, "mock_write")
			_ = auditRows(t, &audit, "new")
		}()
	}
	wg.Wait()
	if n := len(auditRows(t, &audit, "new")); n != 33 {
		t.Fatalf("concurrent writes=%d", n)
	}
}

func auditRows(t *testing.T, a AuditStore, id string) []protocol.WriteIntent {
	t.Helper()
	rows, err := a.Writes(context.Background(), id)
	if err != nil || rows == nil {
		t.Errorf("writes=%v err=%v", rows, err)
	}
	return rows
}
