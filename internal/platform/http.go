package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

const (
	DefaultMaxBodyBytes int64 = 4 << 20
	LargeMaxBodyBytes   int64 = 32 << 20
)

var ErrBodyTooLarge = errors.New("request body too large")

// Handler wraps an HTTP handler with W3C OpenTelemetry trace propagation and
// X-Trace-ID response headers. Request logs emit at DEBUG level to avoid
// synchronous stderr contention on high-QPS paths.
func Handler(h http.Handler) http.Handler {
	return otelhttp.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		traceID := TraceID(r.Context())
		w.Header().Set("X-Trace-ID", traceID)
		if r.URL.Path != "/metrics" {
			slog.DebugContext(r.Context(), "http.request", "method", r.Method, "path", r.URL.Path, "trace_id", traceID)
		}
		h.ServeHTTP(w, r)
	}), "http.server", otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
		return r.Method + " " + r.URL.Path
	}))
}

var pooledTransport = sync.OnceValues(func() (*otelhttp.Transport, *http.Transport) {
	base := http.DefaultTransport.(*http.Transport).Clone()
	base.MaxIdleConns = 4096
	base.MaxIdleConnsPerHost = 2048
	base.IdleConnTimeout = 90 * time.Second
	return otelhttp.NewTransport(base), base
})

// Client returns a pooled HTTP client instrumented with OpenTelemetry trace propagation.
func Client(timeout time.Duration) *http.Client {
	transport, _ := pooledTransport()
	return &http.Client{
		Timeout:   timeout,
		Transport: transport,
	}
}

type HTTPError struct {
	StatusCode int
	Body       string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("HTTP %d: %s", e.StatusCode, strings.TrimSpace(e.Body))
}

func DoJSON(ctx context.Context, client *http.Client, method, endpoint string, in, out any) error {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if client == nil {
		client = Client(0)
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		raw, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
		if err != nil {
			return &HTTPError{resp.StatusCode, err.Error()}
		}
		return &HTTPError{resp.StatusCode, string(raw)}
	}
	if out == nil {
		_, err = io.Copy(io.Discard, resp.Body)
		return err
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func NoRedirect(client *http.Client) *http.Client {
	if client == nil {
		client = Client(0)
	}
	sender := *client
	sender.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &sender
}

type headerTransport struct {
	http.RoundTripper
	headers map[string]string
}

func (t headerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	req := r.Clone(r.Context())
	for name, value := range t.headers {
		req.Header.Set(name, value)
	}
	return t.RoundTripper.RoundTrip(req)
}

func WithHeaders(client *http.Client, headers map[string]string) *http.Client {
	if client == nil {
		client = Client(0)
	}
	sender := *client
	if sender.Transport == nil {
		sender.Transport = http.DefaultTransport
	}
	sender.Transport = headerTransport{sender.Transport, headers}
	return &sender
}

// QueryLimit reads a positive query parameter, clamped to [1, upper].
func QueryLimit(q url.Values, name string, fallback, upper int) (int, error) {
	if !q.Has(name) {
		return fallback, nil
	}
	n, err := strconv.Atoi(q.Get(name))
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer", name)
	}
	return min(max(n, 1), upper), nil
}

func TrimEscapedPath(r *http.Request, prefix, suffix string) (string, bool) {
	path, ok := strings.CutPrefix(r.URL.EscapedPath(), prefix)
	if !ok {
		return "", false
	}
	id, ok := strings.CutSuffix(path, suffix)
	if !ok || id == "" {
		return "", false
	}
	id, err := url.PathUnescape(id)
	return id, err == nil
}

// Serve starts an HTTP server until SIGINT/SIGTERM and shuts it down gracefully.
func Serve(addr string, h http.Handler) error {
	ctx, cancel := Signal()
	defer cancel()
	return ServeContext(ctx, addr, h)
}

// ServeContext runs an HTTP server until ctx is cancelled, then drains in-flight requests.
func ServeContext(ctx context.Context, addr string, h http.Handler) error {
	return ServeContextWithReady(ctx, addr, h, nil)
}

// WithProbes keeps liveness independent of dependencies and shutdown readiness.
func WithProbes(ctx context.Context, h http.Handler, readyCheck func(context.Context) error) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", h)
	ok := func(w http.ResponseWriter, _ *http.Request) {
		WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	}
	mux.HandleFunc("GET /healthz", ok)
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		var err error
		if ctx.Err() == nil && readyCheck != nil {
			checkCtx, cancel := context.WithTimeout(ctx, time.Second)
			err = readyCheck(checkCtx)
			cancel()
		}
		switch {
		case ctx.Err() != nil:
			WriteJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "draining"})
		case err != nil:
			WriteJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready", "error": err.Error()})
		default:
			ok(w, r)
		}
	})
	return mux
}

// ServeContextWithReady advertises draining before closing the HTTP listener.
func ServeContextWithReady(ctx context.Context, addr string, h http.Handler, readyCheck func(context.Context) error) error {
	delay, err := EnvDuration("SHUTDOWN_DRAIN_DELAY", 0)
	if err != nil {
		return err
	}
	srv := &http.Server{
		Addr:              addr,
		Handler:           Handler(WithProbes(ctx, h, readyCheck)),
		IdleTimeout:       120 * time.Second,
		ReadHeaderTimeout: 10 * time.Second,
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		time.Sleep(delay)
		drain, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		if err := srv.Shutdown(drain); err != nil {
			_ = srv.Close()
		}
	})
	defer stop()
	err = srv.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		<-done
		return nil
	}
	return err
}

// DecodeJSON decodes a single JSON value from r.Body into dst.
func DecodeJSON(r *http.Request, dst any) error {
	return DecodeJSONLimit(r, dst, DefaultMaxBodyBytes)
}

func DecodeJSONLimit(r *http.Request, dst any, maxBytes int64) error {
	raw, err := ReadBodyLimit(nil, r, maxBytes)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, dst)
}

func ReadBodyLimit(w http.ResponseWriter, r *http.Request, maxBytes int64) ([]byte, error) {
	if r.ContentLength > maxBytes {
		return nil, ErrBodyTooLarge
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBytes))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return nil, ErrBodyTooLarge
	}
	return raw, err
}

func WriteDecodeError(w http.ResponseWriter, err error, fallbackMsg string) {
	if errors.Is(err, ErrBodyTooLarge) {
		WriteError(w, http.StatusRequestEntityTooLarge, ErrBodyTooLarge.Error())
		return
	}
	WriteError(w, http.StatusBadRequest, fallbackMsg)
}

// WriteJSON encodes v as JSON with the given HTTP status code.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Warn("http.write_json", "error", err)
	}
}

// WriteError writes a plain-text HTTP error response.
func WriteError(w http.ResponseWriter, status int, msg string) {
	http.Error(w, msg, status)
}
