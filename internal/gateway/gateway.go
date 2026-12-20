// Package gateway implements the online Agent gateway with session-sticky canary
// routing, SSE streaming pass-through, full-traffic metrics, and non-blocking trace capture.
package gateway

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/collector"
	"github.com/Tsubaki-01/EvoHelix/internal/configcenter"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var streamBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 16<<10)
		return &buf
	},
}

var defaultHTTPClient = sync.OnceValue(func() *http.Client {
	return platform.NoRedirect(nil)
})

type requestMeta struct {
	SessionID string `json:"session_id"`
	Input     string `json:"input"`
	Stream    bool   `json:"stream"`
	Model     string `json:"model"`
	Messages  []struct {
		Content string `json:"content"`
	} `json:"messages"`
}

type Gateway struct {
	DefaultModel string
	UpstreamURL  string
	HTTPClient   *http.Client
	Capture      collector.Recorder
	Metrics      *Metrics
	Registry     *prometheus.Registry
	Router       *configcenter.Router
}

// Ready accepts either a live route or the local stable snapshot during etcd outages.
func (g *Gateway) Ready(context.Context) error {
	if g.Router != nil && g.Router.Current() == nil {
		return errors.New("route snapshot unavailable")
	}
	return nil
}

func (g *Gateway) Handler() http.Handler {
	if g.Registry == nil {
		g.Registry = prometheus.NewRegistry()
	}
	if g.Metrics == nil {
		g.Metrics = NewMetrics(g.Registry)
	}
	if g.Capture != nil {
		g.Capture.RegisterMetrics(g.Registry)
	}
	if g.Router != nil {
		g.Router.RegisterMetrics(g.Registry)
	}
	if g.HTTPClient == nil {
		g.HTTPClient = defaultHTTPClient()
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/agent", g.serveAgent)
	mux.HandleFunc("POST /v1/feedback", g.serveFeedback)
	mux.Handle("GET /metrics", promhttp.HandlerFor(g.Registry, promhttp.HandlerOpts{}))
	return mux
}

func (g *Gateway) resolveRoute(w http.ResponseWriter, meta requestMeta) (protocol.RouteTag, protocol.ConfigEnvelope) {
	route := protocol.RouteTag{Version: "stable", Cohort: "control"}
	var cfg protocol.ConfigEnvelope
	var revision int64
	if g.Router != nil {
		if snap := g.Router.Current(); snap != nil {
			route.Version, route.Cohort, cfg = snap.Choose(meta.SessionID)
			route.Release, route.Stage, revision = snap.Release, snap.Ratio, snap.Revision
		}
	}
	cfg.Model = cmp.Or(cfg.Model, meta.Model, g.DefaultModel)
	w.Header().Set("X-Route-Revision", strconv.FormatInt(revision, 10))
	w.Header().Set("X-Config-Version", route.Version)
	w.Header().Set("X-Release-ID", route.Release)
	w.Header().Set("X-Cohort", route.Cohort)
	w.Header().Set("X-Stage", strconv.Itoa(route.Stage))
	return route, cfg
}

func (g *Gateway) serveAgent(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	raw, err := platform.ReadBodyLimit(w, r, platform.DefaultMaxBodyBytes)
	var in requestMeta
	if err != nil || json.Unmarshal(raw, &in) != nil {
		platform.WriteDecodeError(w, err, "invalid agent request")
		return
	}
	if in.SessionID == "" {
		in.SessionID = r.Header.Get("X-Session-ID")
	}
	if in.SessionID == "" || (in.Input == "" && len(in.Messages) == 0) {
		platform.WriteError(w, http.StatusBadRequest, "session_id and input or messages required")
		return
	}
	route, cfg := g.resolveRoute(w, in)
	event := collector.Event{
		TraceID:        platform.TraceID(r.Context()),
		EventType:      "request_finished",
		SessionID:      in.SessionID,
		ConfigVersion:  route.Version,
		ReleaseID:      route.Release,
		Cohort:         route.Cohort,
		Stage:          route.Stage,
		Status:         "ok",
		OccurredAt:     start.UTC(),
		RecordingSetID: r.Header.Get("X-Recording-Set"),
	}

	var spanCap collector.SpanCapture
	if g.Capture != nil {
		spanCap = g.Capture.Begin(r.Context())
		input := in.Input
		if input == "" {
			input = in.Messages[len(in.Messages)-1].Content
		}
		spanCap.Field("input", []byte(input))
	}

	var calls, toolErrors int
	defer func() {
		event.LatencyMS = time.Since(start).Milliseconds()
		g.Metrics.Observe(route, time.Now().Unix(), event.LatencyMS, event.Status != "ok" || toolErrors > 0, calls, toolErrors)
		if spanCap != nil {
			spanCap.Finish(event)
		}
	}()

	upstream, err := g.forward(r, raw, w.Header(), in.SessionID, cfg)
	if err != nil {
		event.Status, event.ErrorType = "error", "upstream_error"
		platform.WriteError(w, http.StatusBadGateway, err.Error())
		return
	}
	defer upstream.Body.Close()
	calls, toolErrors = readToolHeaders(upstream.Header, &event)
	if upstream.StatusCode >= 400 {
		event.Status = "error"
	}
	for _, name := range []string{"Content-Type", "Cache-Control", "Retry-After", "Location"} {
		if value := upstream.Header.Get(name); value != "" {
			w.Header().Set(name, value)
		}
	}
	w.WriteHeader(upstream.StatusCode)
	stream := in.Stream || strings.HasPrefix(upstream.Header.Get("Content-Type"), "text/event-stream")
	g.streamUpstream(w, upstream.Body, stream, route, start, &event, spanCap)
	if len(upstream.Trailer) > 0 {
		tc, te := readToolHeaders(upstream.Trailer, &event)
		calls += tc
		toolErrors += te
	}
}

func (g *Gateway) forward(r *http.Request, raw []byte, route http.Header, sessionID string, cfg protocol.ConfigEnvelope) (*http.Response, error) {
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, g.UpstreamURL, bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	for _, name := range []string{"Content-Type", "X-Replay-Mode", "X-Recording-Set", "X-Case-ID", "X-Source-Trace", "X-Execution-ID", "X-Config-Ref"} {
		if value := r.Header.Get(name); value != "" {
			req.Header.Set(name, value)
		}
	}
	for _, name := range []string{"X-Config-Version", "X-Release-ID", "X-Cohort", "X-Stage"} {
		req.Header.Set(name, route.Get(name))
	}
	req.Header.Set("X-Session-ID", sessionID)
	if cfg.Model != "" {
		req.Header.Set("X-Config-Model", cfg.Model)
	}
	if len(cfg.Payload) > 0 {
		req.Header.Set("X-Config-Payload", base64.StdEncoding.EncodeToString(cfg.Payload))
	}
	return g.HTTPClient.Do(req)
}

func readToolHeaders(h http.Header, event *collector.Event) (calls, failures int) {
	calls, _ = strconv.Atoi(h.Get("X-Tool-Calls"))
	failures, _ = strconv.Atoi(h.Get("X-Tool-Errors"))
	if h.Get("X-Loop-Detected") == "true" {
		event.LoopDetected = true
	}
	if v := h.Get("X-Error-Type"); v != "" {
		event.ErrorType = v
	}
	if v := h.Get("X-Error-Tool"); v != "" {
		event.ToolName = v
	}
	if encoded := h.Get("X-Tool-Records"); encoded != "" {
		if raw, err := base64.StdEncoding.DecodeString(encoded); err == nil {
			_ = json.Unmarshal(raw, &event.Tools)
		}
	}
	return calls, failures
}

func (g *Gateway) streamUpstream(w http.ResponseWriter, body io.Reader, stream bool, route protocol.RouteTag, start time.Time, event *collector.Event, spanCap collector.SpanCapture) {
	ctrl := http.NewResponseController(w)
	bufPtr := streamBufPool.Get().(*[]byte)
	buf := *bufPtr
	defer streamBufPool.Put(bufPtr)

	gotFirst := false
	for {
		n, readErr := body.Read(buf)
		if n > 0 {
			if stream && !gotFirst {
				event.TTFTMS = time.Since(start).Milliseconds()
				g.Metrics.ObserveTTFT(route, event.TTFTMS)
				gotFirst = true
			}
			if spanCap != nil {
				spanCap.Field("output", buf[:n])
			}
			if _, writeErr := w.Write(buf[:n]); writeErr != nil {
				event.Status = "error"
				event.ErrorType = "stream_write"
				return
			}
			if stream {
				if flushErr := ctrl.Flush(); flushErr != nil {
					event.Status = "error"
					event.ErrorType = "stream_write"
					return
				}
			}
		}
		if readErr != nil {
			if readErr != io.EOF {
				event.Status = "error"
				event.ErrorType = "upstream_read"
			}
			return
		}
	}
}

func (g *Gateway) serveFeedback(w http.ResponseWriter, r *http.Request) {
	var in struct {
		protocol.RouteTag
		TraceID        string  `json:"trace_id"`
		SessionID      string  `json:"session_id"`
		SignalType     string  `json:"signal_type"`
		SignalValue    float64 `json:"signal_value"`
		CorrectionText string  `json:"correction_text"`
		LoopDetected   bool    `json:"loop_detected"`
	}
	if err := platform.DecodeJSON(r, &in); err != nil || strings.TrimSpace(in.TraceID) == "" {
		platform.WriteDecodeError(w, err, "source trace_id required")
		return
	}
	if in.Stage < 0 || in.Stage > 100 {
		platform.WriteError(w, http.StatusBadRequest, "stage must be between 0 and 100")
		return
	}
	if in.Cohort != "" && in.Cohort != "control" && in.Cohort != "candidate" {
		platform.WriteError(w, http.StatusBadRequest, "cohort must be empty, control or candidate")
		return
	}
	g.Metrics.Feedback(in.RouteTag)
	if g.Capture != nil {
		signalType := cmp.Or(in.SignalType, "thumbs_down")
		g.Capture.Begin(r.Context()).Finish(collector.Event{
			TraceID:        in.TraceID,
			OccurredAt:     time.Now().UTC(),
			EventType:      "feedback",
			SessionID:      in.SessionID,
			ErrorType:      signalType,
			SignalType:     signalType,
			SignalValue:    in.SignalValue,
			CorrectionText: in.CorrectionText,
			LoopDetected:   in.LoopDetected,
			ConfigVersion:  in.Version,
			ReleaseID:      in.Release,
			Cohort:         in.Cohort,
			Stage:          in.Stage,
			Status:         "feedback",
		})
	}
	w.WriteHeader(http.StatusAccepted)
}
