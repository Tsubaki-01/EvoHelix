package gateway

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/collector"
	"github.com/Tsubaki-01/EvoHelix/internal/configcenter"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/prometheus/client_golang/prometheus"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type offlineKV struct{ clientv3.KV }

func (offlineKV) Get(context.Context, string, ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	return nil, context.DeadlineExceeded
}

func TestGatewaySnapshotReadiness(t *testing.T) {
	g := &Gateway{Router: &configcenter.Router{}}
	h := platform.WithProbes(context.Background(), http.NotFoundHandler(), g.Ready)
	probe := func() int {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/readyz", nil))
		return w.Code
	}
	if probe() != 503 {
		t.Fatal("ready without a route")
	}
	route, cfg := g.resolveRoute(httptest.NewRecorder(), requestMeta{Model: "test"})
	if route.Version != "stable" || route.Cohort != "control" || cfg.Model != "test" {
		t.Fatal(route, cfg)
	}
	router := localRouter(t)
	g.Router = router
	if !router.Degraded() || probe() != 200 {
		t.Fatal("gateway with local snapshot should serve while etcd is offline")
	}
	t.Log("missing snapshot=503 local snapshot=200 degraded=true")
}

func TestGatewayOversizedBody(t *testing.T) {
	h := (&Gateway{}).Handler()
	body := `{"session_id":"s","trace_id":"t","input":"` + strings.Repeat("x", 4<<20) + `"}`
	for _, path := range []string{"/v1/agent", "/v1/feedback"} {
		r := httptest.NewRequest("POST", path, strings.NewReader(body))
		r.ContentLength = -1
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		t.Logf("%s bytes=%d status=%d", path, len(body), w.Code)
		if w.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("%s: expected 413, got %d", path, w.Code)
		}
	}
}

func TestAgentRequestBoundary(t *testing.T) {
	h := (&Gateway{}).Handler()
	for _, body := range []string{`{"input":"hi"}`, `{"session_id":"s"}`} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/agent", strings.NewReader(body)))
		if w.Code != 400 {
			t.Fatalf("%s: %d", body, w.Code)
		}
	}
}

type eventRecorder struct {
	event  collector.Event
	output string
}

func (c *eventRecorder) Begin(context.Context) collector.SpanCapture { return c }
func (c *eventRecorder) RegisterMetrics(prometheus.Registerer)       {}
func (c *eventRecorder) Close(context.Context) error                 { return nil }
func (c *eventRecorder) Field(name string, data []byte) {
	if name == "output" {
		c.output += string(data)
	}
}
func (c *eventRecorder) Finish(e collector.Event) { c.event = e }

func TestAgentPassThrough(t *testing.T) {
	const raw = `{ "input":"hi","custom":[1,2],"tools":[{"name":"read"}],"model":"m" }`
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		if r.Method != "POST" || r.URL.Path != "/custom" || string(data) != raw || r.Header.Get("X-Session-ID") != "s" || r.Header.Get("X-Config-Model") != "m" || r.Header.Get("X-Replay-Mode") != "record" || r.Header.Get("X-Case-ID") != "c" {
			t.Errorf("upstream: %s %s %s %v", r.Method, r.URL, data, r.Header)
		}
		if r.Header.Get("X-Source-Trace") != "source" || r.Header.Get("X-Config-Ref") != "configs/v2" || r.Header.Get("X-Execution-ID") != "task/2" {
			t.Errorf("missing execution headers: %v", r.Header)
		}
		w.Header().Set("X-Loop-Detected", "true")
		w.Header().Set("X-Tool-Calls", "2")
		w.Header().Set("X-Tool-Errors", "1")
		w.Header().Set("X-Error-Tool", "read")
		w.Header().Set("X-Error-Type", "tool_error")
		w.Header().Set("X-Tool-Records", base64.StdEncoding.EncodeToString([]byte(`[{"name":"read","status":503}]`)))
		w.WriteHeader(429)
		io.WriteString(w, "busy")
	}))
	defer up.Close()
	rec := &eventRecorder{}
	g := Gateway{UpstreamURL: up.URL + "/custom", Capture: rec}
	req := httptest.NewRequest("POST", "/v1/agent", strings.NewReader(raw))
	req.Header.Set("X-Session-ID", "s")
	req.Header.Set("X-Replay-Mode", "record")
	req.Header.Set("X-Case-ID", "c")
	req.Header.Set("X-Source-Trace", "source")
	req.Header.Set("X-Config-Ref", "configs/v2")
	req.Header.Set("X-Execution-ID", "task/2")
	w := httptest.NewRecorder()
	g.Handler().ServeHTTP(w, req)
	if rec.output != "busy" || w.Code != 429 || w.Body.String() != "busy" || w.Header().Get("X-Config-Version") != "stable" {
		t.Fatalf("response: %v", w)
	}
	e := rec.event
	if !e.LoopDetected || e.Status != "error" || e.ToolName != "read" || e.ErrorType != "tool_error" || len(e.Tools) != 1 || e.Tools[0].Status != 503 {
		t.Fatalf("event: %+v", e)
	}
}

func TestFeedbackSignals(t *testing.T) {
	rec := &eventRecorder{}
	h := (&Gateway{Capture: rec}).Handler()
	for _, tc := range []struct {
		body, signal, correction string
		value                    float64
		loop                     bool
	}{
		{`{"trace_id":"t"}`, "thumbs_down", "", 0, false},
		{`{"trace_id":"t","signal_type":"correction","signal_value":-0.75,"correction_text":"try again","loop_detected":true}`, "correction", "try again", -0.75, true},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/feedback", strings.NewReader(tc.body)))
		e := rec.event
		if w.Code != http.StatusAccepted || e.TraceID != "t" || e.SignalType != tc.signal || e.ErrorType != tc.signal ||
			e.SignalValue != tc.value || e.CorrectionText != tc.correction || e.LoopDetected != tc.loop {
			t.Fatalf("status %d event %+v", w.Code, e)
		}
	}
}

func TestAgentRedirect(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/agent" {
			w.Header().Set("Location", "/login")
			w.WriteHeader(http.StatusTemporaryRedirect)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()
	g := Gateway{UpstreamURL: up.URL + "/agent"}
	req := httptest.NewRequest("POST", "/v1/agent", strings.NewReader(`{"input":"hi","session_id":"s"}`))
	w := httptest.NewRecorder()
	g.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusTemporaryRedirect || w.Header().Get("Location") != "/login" {
		t.Fatalf("upstream redirect: %d %v", w.Code, w.Header())
	}
}

func TestInvalidFeedbackRoute(t *testing.T) {
	rec := &eventRecorder{}
	h := (&Gateway{Capture: rec}).Handler()
	for _, field := range []string{`"stage":-1`, `"stage":101`, `"cohort":"unknown"`} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/feedback", strings.NewReader(`{"trace_id":"t",`+field+`}`)))
		if w.Code != http.StatusBadRequest || rec.event.TraceID != "" {
			t.Errorf("%s: status=%d event=%+v", field, w.Code, rec.event)
		}
	}
}

func TestDefaultModelHeader(t *testing.T) {
	for _, want := range []string{"", "configured"} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if got := r.Header.Values("X-Config-Model"); len(got) == 0 != (want == "") || r.Header.Get("X-Config-Model") != want {
				t.Error(got, want)
			}
		}))
		defer srv.Close()
		g := Gateway{DefaultModel: want, UpstreamURL: srv.URL, HTTPClient: srv.Client()}
		w := httptest.NewRecorder()
		_, cfg := g.resolveRoute(w, requestMeta{})
		resp, err := g.forward(httptest.NewRequest("POST", "/", nil), nil, w.Header(), "s", cfg)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	}
}

func localRouter(t *testing.T) *configcenter.Router {
	t.Helper()
	path := filepath.Join(t.TempDir(), "stable.json")
	if err := os.WriteFile(path, []byte(`{"stable_version":"v1","stable_config":{"model":"test"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	router, err := configcenter.NewRouter(ctx, &clientv3.Client{KV: offlineKV{}}, path)
	if err != nil {
		t.Fatal(err)
	}
	return router
}

func TestReportRetriesMissedSecond(t *testing.T) {
	g := Gateway{Router: localRouter(t), Metrics: NewMetrics(prometheus.NewRegistry())}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ticks := make(chan time.Time, 3)
	for sec := int64(100); sec <= 102; sec++ {
		g.Metrics.Observe(protocol.RouteTag{Release: "r", Version: "v1", Cohort: "control"}, sec, 10, false, 0, 0)
		ticks <- time.Unix(sec+1, 0)
	}
	reports := make(chan protocol.GatewayReport, 3)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var report protocol.GatewayReport
		if err := json.NewDecoder(r.Body).Decode(&report); err != nil {
			t.Error(err)
		}
		reports <- report
		switch len(reports) {
		case 2:
			w.WriteHeader(http.StatusServiceUnavailable)
		case 3:
			cancel()
		}
	}))
	defer server.Close()
	g.reportLoop(ctx, server.URL, "gw", ticks)
	if len(reports) != 3 {
		t.Fatalf("reports=%d", len(reports))
	}
	<-reports
	failed, retry := <-reports, <-reports
	if len(failed.Rows) != 1 || failed.Rows[0].Unix != 101 || len(retry.Rows) != 2 || retry.Rows[0].Unix != 101 || retry.Rows[1].Unix != 102 {
		t.Fatalf("failed=%v retry=%v", failed.Rows, retry.Rows)
	}
}

func TestAgentTrailers(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Trailer", "X-Loop-Detected, X-Tool-Calls, X-Tool-Errors, X-Tool-Records")
		w.Header().Set("X-Error-Tool", "read")
		io.WriteString(w, "data: done\n\n")
		w.Header().Set("X-Loop-Detected", "true")
		w.Header().Set("X-Tool-Calls", "1")
		w.Header().Set("X-Tool-Errors", "1")
		w.Header().Set("X-Tool-Records", base64.StdEncoding.EncodeToString([]byte(`[{"name":"read","status":503}]`)))
	}))
	defer up.Close()
	rec := &eventRecorder{}
	g := Gateway{UpstreamURL: up.URL, Capture: rec}
	g.Handler().ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/v1/agent", strings.NewReader(`{"session_id":"s","input":"hi","stream":true}`)))
	if !rec.event.LoopDetected || rec.event.ToolName != "read" || len(rec.event.Tools) != 1 {
		t.Fatal(rec.event)
	}
}
