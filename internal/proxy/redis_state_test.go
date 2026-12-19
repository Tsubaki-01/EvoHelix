package proxy

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

type fakeState struct {
	mu      sync.Mutex
	hashes  map[string]map[string]string
	lists   map[string][]string
	expires map[string]time.Time
	ttl     map[string]int
	calls   int
	last    []string
	fail    bool
}

func newFakeState(tb testing.TB) (*fakeState, *redis.Client) {
	f := &fakeState{hashes: map[string]map[string]string{}, lists: map[string][]string{}, expires: map[string]time.Time{}, ttl: map[string]int{}}
	c := redis.NewClient(&redis.Options{Protocol: 2, DisableIdentity: true, Dialer: func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go f.serve(server)
		return client, nil
	}})
	tb.Cleanup(func() { c.Close() })
	return f, c
}

func (f *fakeState) serve(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	for {
		var n int
		if _, err := fmt.Fscanf(r, "*%d\n", &n); err != nil {
			return
		}
		a := make([]string, n)
		for i := range a {
			var size int
			if _, err := fmt.Fscanf(r, "$%d\n", &size); err != nil {
				return
			}
			data := make([]byte, size+2)
			if _, err := io.ReadFull(r, data); err != nil {
				return
			}
			a[i] = string(data[:size])
		}
		io.WriteString(c, f.command(a))
	}
}

func (f *fakeState) command(a []string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	cmd := strings.ToLower(a[0])
	if cmd == "hello" {
		return "-ERR unknown command\r\n"
	}
	f.calls++
	f.last = a
	if f.fail {
		return "-ERR offline\r\n"
	}
	now := time.Now()
	for key, deadline := range f.expires {
		if !now.Before(deadline) {
			delete(f.hashes, key)
			delete(f.lists, key)
			delete(f.expires, key)
		}
	}
	var rows []string
	switch cmd {
	case "ping":
		return "+PONG\r\n"
	case "eval", "evalsha":
		overlay, audit, field, raw, intent := a[3], a[4], a[5], a[6], a[7]
		ttl, _ := strconv.Atoi(a[8])
		expire := func(k string) { f.ttl[k] = ttl; f.expires[k] = now.Add(time.Duration(ttl) * time.Second) }
		if raw != "" {
			if f.hashes[overlay] == nil {
				f.hashes[overlay] = map[string]string{}
			}
			if prev := f.hashes[overlay][field]; prev != "" {
				var m patch
				if json.Unmarshal([]byte(prev), &m) != nil || json.Unmarshal([]byte(raw), &m) != nil {
					return "-ERR decode\r\n"
				}
				b, _ := json.Marshal(m)
				raw = string(b)
			}
			f.hashes[overlay][field] = raw
			expire(overlay)
		}
		if intent != "" {
			f.lists[audit] = append(f.lists[audit], intent)
			expire(audit)
		}
		return ":1\r\n"
	case "hmget":
		for _, field := range a[2:] {
			rows = append(rows, f.hashes[a[1]][field])
		}
	case "lrange":
		if a[2] != "0" || a[3] != "-1" {
			return "-ERR range\r\n"
		}
		rows = f.lists[a[1]]
	default:
		return "-ERR unexpected command\r\n"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(rows))
	for _, v := range rows {
		if v == "" {
			b.WriteString("$-1\r\n")
		} else {
			fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(v), v)
		}
	}
	return b.String()
}

func TestRedisReplay(t *testing.T) {
	ctx := context.Background()
	f, c := newFakeState(t)
	a, in := replayFixture(t)
	b := NewService(a.objects, nil, nil, testPolicies())
	for _, svc := range []*Service{a, b} {
		state := NewRedisStateStore(c, 37*time.Second)
		svc.Audit, svc.Overlay = state, state
	}
	read := func(want string, calls int) {
		t.Helper()
		resp, err := b.Call(ctx, in, nil)
		f.mu.Lock()
		defer f.mu.Unlock()
		if err != nil || string(resp.Body) != want || f.calls != calls {
			t.Fatalf("body=%s calls=%d err=%v", resp.Body, f.calls, err)
		}
		if calls > 0 && strings.Join(f.last, " ") != "hmget replay:overlay:{id} * 42" {
			t.Fatal(f.last)
		}
	}
	read(`{"ok":true}`, 0)
	in.Execution = "id"
	read(`{"ok":true}`, 1)
	write := in
	write.Tool = "write"
	for _, args := range []string{`{"common":true,"v":1}`, `{"id":"42","v":2}`} {
		write.Args = json.RawMessage(args)
		if _, err := a.Call(ctx, write, nil); err != nil {
			t.Fatal(err)
		}
	}
	read(`{"common":true,"id":"42","ok":true,"v":2}`, 4)
	rows := auditRows(t, b.Audit, "id")
	if len(rows) != 2 || string(rows[1].Args) != string(write.Args) || rows[0].Source != "mock_write" {
		t.Fatal(rows)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.ttl["replay:overlay:{id}"] != 37 || f.ttl["replay:audit:{id}"] != 37 {
		t.Fatal(f.ttl)
	}
}

func TestRedisConcurrentWrites(t *testing.T) {
	_, c := newFakeState(t)
	checkStateMerge(t, c, "run", 32)
}

func checkStateMerge(t *testing.T, c *redis.Client, id string, n int) {
	ctx := context.Background()
	s := NewRedisStateStore(c, time.Minute)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			in := Invocation{Execution: id, Tool: "write", Args: json.RawMessage(fmt.Sprintf(`{"id":"x","k%d":%d}`, i, i))}
			if err := s.RecordWriteAndApplyOverlay(ctx, in, "L1"); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	body, ok, err := s.OverlayRead(ctx, id, "read", json.RawMessage(`{"id":"x"}`), []byte("{}"))
	var fields patch
	if err != nil || !ok || json.Unmarshal(body, &fields) != nil || len(auditRows(t, s, id)) != n {
		t.Fatalf("%s err=%v", body, err)
	}
	for i := range n {
		if string(fields[fmt.Sprintf("k%d", i)]) != strconv.Itoa(i) {
			t.Fatal(i)
		}
	}
}

func TestLiveRedisState(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("TEST_REDIS_ADDR unset")
	}
	c := redis.NewClient(&redis.Options{Addr: addr})
	defer c.Close()
	checkStateMerge(t, c, fmt.Sprintf("test-%d", time.Now().UnixNano()), 2)
}

func TestRedisFailureHTTP(t *testing.T) {
	f, c := newFakeState(t)
	svc, in := replayFixture(t)
	s := NewRedisStateStore(c, 0)
	svc.Audit, svc.Overlay = s, s
	h := HTTPHandler(svc, "", nil)
	f.mu.Lock()
	f.fail = true
	f.mu.Unlock()
	for _, path := range []string{"/tools/write", "/tools/read", "/v2/executions/run/writes"} {
		method := "POST"
		if strings.HasSuffix(path, "/writes") {
			method = "GET"
		}
		r := httptest.NewRequest(method, path, strings.NewReader(string(in.Args)))
		r.Header.Set("X-Replay-Mode", "replay")
		r.Header.Set("X-Recording-Set", in.Set)
		r.Header.Set("X-Case-ID", in.Case)
		r.Header.Set("X-Execution-ID", "run")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 502 {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body)
		}
	}
}

func TestRedisPartialWrites(t *testing.T) {
	ctx := context.Background()
	f, c := newFakeState(t)
	s := NewRedisStateStore(c, time.Millisecond)
	in := Invocation{Execution: "id", Tool: "write", Args: json.RawMessage(`{"x":1}`)}
	if err := s.Record(ctx, in, "L1"); err != nil {
		t.Fatal(err)
	}
	in.Args = json.RawMessage(`[]`)
	if err := s.RecordWriteAndApplyOverlay(ctx, in, "mock_write"); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.OverlayRead(ctx, "id", "read", json.RawMessage("{}"), []byte("{}")); err != nil || ok {
		t.Fatalf("overlay=%v err=%v", ok, err)
	}
	f.mu.Lock()
	if len(f.last) != 3 || f.last[2] != "*" || f.ttl["replay:audit:{id}"] != 1 || len(f.hashes) != 0 {
		t.Error(f.last, f.ttl, f.hashes)
	}
	f.mu.Unlock()
	if err := s.ApplyWrite(ctx, "id", "write", json.RawMessage(`{"x":2}`)); err != nil {
		t.Fatal(err)
	}
	if rows := auditRows(t, s, "id"); len(rows) != 2 || string(rows[1].Args) != "[]" {
		t.Fatal(rows)
	}
	if len(auditRows(t, s, "missing")) != 0 {
		t.Fatal("unexpected writes")
	}
}
