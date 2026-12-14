package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestInvalidOptions(t *testing.T) {
	for _, args := range [][]string{{"hotpath", "-concurrency=0"}, {"sse", "-slow-rate=2"}, {"replay", "-mode=oops"}, {"hotpath", "-duration=0s"}} {
		if _, e := parse(args); e == nil {
			t.Fatalf("accepted %v", args)
		}
	}
}
func TestDeterministicMixAndTrace(t *testing.T) {
	var bodies []any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !regexp.MustCompile(`^00-[0-9a-f]{32}-[0-9a-f]{16}-01$`).MatchString(r.Header.Get("traceparent")) {
			t.Error("invalid traceparent")
		}
		var v any
		json.NewDecoder(r.Body).Decode(&v)
		bodies = append(bodies, v)
		w.Header().Set("X-Trace-ID", "received")
		w.Write([]byte("ok"))
	}))
	defer srv.Close()
	o := options{url: srv.URL, payload: 32, seed: 12, anomaly: .5}
	a := execute(srv.Client(), o, 5, "")
	b := execute(srv.Client(), o, 5, "")
	if !reflect.DeepEqual(bodies[0], bodies[1]) || a.Anomaly != b.Anomaly || a.Trace != "received" {
		t.Fatal(a, b, bodies)
	}
}
func TestSSETiming(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Write([]byte(": comment\n\n"))
		w.(http.Flusher).Flush()
		time.Sleep(20 * time.Millisecond)
		w.Write([]byte("data: hello\n\n"))
		w.(http.Flusher).Flush()
		time.Sleep(20 * time.Millisecond)
		w.Write([]byte("data: [DONE]\n\n"))
	}))
	defer srv.Close()
	s := execute(srv.Client(), options{url: srv.URL, payload: 4, stream: true}, 0, "")
	if s.Error != "" || s.TTFT < 15 || s.Latency < s.TTFT+15 {
		t.Fatal(s)
	}
}
func TestSSEDrainsAfterDone(t *testing.T) {
	addresses := make(chan string, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		addresses <- r.RemoteAddr
		w.Write([]byte("data: [DONE]\n\n" + strings.Repeat(" ", 64<<10)))
	}))
	defer srv.Close()
	for i := range 2 {
		if s := execute(srv.Client(), options{url: srv.URL, stream: true}, uint64(i), ""); s.Error != "" {
			t.Fatal(s)
		}
	}
	if <-addresses != <-addresses {
		t.Fatal("SSE connection not reused")
	}
}

func TestReplayHeaders(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/tools/read" || r.Header.Get("X-Case-ID") != "case-000001" || r.Header.Get("X-Occurrence") != "0" {
			t.Error(r.URL, r.Header)
		}
		w.Header().Set("X-Replay-Source", "mock_write")
		w.Write([]byte("{}"))
	}))
	defer srv.Close()
	s := execute(srv.Client(), options{command: "replay", url: srv.URL, tool: "read", cases: 2, mode: "replay", set: "test"}, 3, "")
	if s.Source != "mock_write" {
		t.Fatal(s)
	}
}
func TestProcCPU(t *testing.T) {
	for _, raw := range []string{"missing", "1 (short) R 0", "1 (bad) R 0 0 0 0 0 0 0 0 0 0 bad 1"} {
		if _, err := processCPU(raw); err == nil {
			t.Errorf("accepted %q", raw)
		}
	}
	if got, err := processCPU("1 (a ) b) R 0 0 0 0 0 0 0 0 0 0 125 25"); err != nil || got != 1.5 {
		t.Fatal(got, err)
	}
}

func TestPhaseMergesAllWorkers(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer srv.Close()
	got := phase(srv.Client(), options{command: "replay", url: srv.URL, cases: 1, requests: 101, concurrency: 8}, 0, "")
	seen := map[string]bool{}
	for _, row := range got.rows {
		seen[row.Trace] = true
	}
	if len(got.rows) != 101 || len(seen) != 101 {
		t.Fatal(len(got.rows), len(seen))
	}
}

func TestDroppedArrivalsAndErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { time.Sleep(20 * time.Millisecond); w.WriteHeader(503) }))
	defer srv.Close()
	result := phase(srv.Client(), options{url: srv.URL, payload: 1, concurrency: 1, rate: 500}, 60*time.Millisecond, "")
	if result.dropped == 0 || len(result.rows) == 0 || result.rows[0].Error == "" {
		t.Fatal(result)
	}
}
