package platform

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

func TestTracingOutlivesAuxiliaryServer(t *testing.T) {
	t.Setenv("PLATFORM_PROBE_ADDR", "")
	t.Setenv("SHUTDOWN_DRAIN_DELAY", "0s")
	prev := otel.GetTracerProvider()
	defer otel.SetTracerProvider(prev)
	otel.SetTracerProvider(newTracerProvider())
	_, stop := Signal()
	defer stop()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := ServeContext(ctx, "127.0.0.1:0", http.NotFoundHandler()); err != nil {
		t.Fatal(err)
	}
	_, span := otel.Tracer("main").Start(context.Background(), "draining")
	if !span.IsRecording() {
		t.Error("auxiliary server shut down tracing")
	}
	span.End()
	stop()
	_, span = otel.Tracer("main").Start(context.Background(), "after shutdown")
	defer span.End()
	if span.IsRecording() {
		t.Error("process cleanup left tracing active")
	}
}

func TestOTLPErrorSnippet(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(502)
		w.Write([]byte("upstream " + strings.Repeat("x", 1024) + "end"))
	}))
	defer srv.Close()
	tp := sdktrace.NewTracerProvider()
	defer tp.Shutdown(context.Background())
	_, span := tp.Tracer("test").Start(context.Background(), "request")
	span.End()
	exporter := otlpHTTPExporter{endpoint: srv.URL, client: srv.Client()}
	err := exporter.ExportSpans(context.Background(), []sdktrace.ReadOnlySpan{span.(sdktrace.ReadOnlySpan)})
	if err == nil || !strings.Contains(err.Error(), "upstream") || strings.Contains(err.Error(), "end") {
		t.Fatal(err)
	}
}

func TestOTLPHTTPExport(t *testing.T) {
	type field struct {
		Key   string
		Value map[string]any
	}
	type span struct {
		Name, TraceID, SpanID, ParentSpanID string
		StartTimeUnixNano, EndTimeUnixNano  string
		Kind                                int
		Status                              struct {
			Code    int
			Message string
		}
		Attributes []field
	}
	type payload struct {
		ResourceSpans []struct {
			Resource   struct{ Attributes []field }
			ScopeSpans []struct {
				Scope struct{ Name string }
				Spans []span
			}
		}
	}
	received := make(chan payload, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/v1/traces" || r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Authorization") != "Bearer test" || r.Header.Get("X-Env") != "test" {
			t.Errorf("invalid export request %s %s %v", r.Method, r.URL, r.Header)
		}
		var p payload
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			t.Error(err)
		}
		received <- p
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
	}))
	defer server.Close()
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", server.URL+"/")
	t.Setenv("OTEL_SERVICE_NAME", "test-gateway")
	t.Setenv("OTEL_EXPORTER_OTLP_HEADERS", "Authorization=Bearer%20test,X-Env=test")
	t.Setenv("PLATFORM_PROBE_ADDR", "127.0.0.1:0")
	t.Setenv("SHUTDOWN_DRAIN_DELAY", "0s")
	prev := otel.GetTracerProvider()
	defer otel.SetTracerProvider(prev)
	otel.SetTracerProvider(newTracerProvider())
	_, stop := Signal()
	ctx, parent := otel.Tracer("ingress").Start(context.Background(), "parent", trace.WithSpanKind(trace.SpanKindServer))
	_, child := otel.Tracer("worker").Start(ctx, "child", trace.WithAttributes(
		attribute.String("model", "gpt4o"), attribute.Int64("count", 42), attribute.Bool("cached", false), attribute.Float64("score", 0.75), attribute.StringSlice("tags", []string{"a", "b"}),
	))
	child.SetStatus(codes.Error, "failed")
	child.End()
	parent.SetStatus(codes.Ok, "")
	parent.End()
	timeout, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stop()
	var p payload
	select {
	case p = <-received:
	case <-timeout.Done():
		t.Fatal("no spans flushed on shutdown")
	}
	if len(p.ResourceSpans) != 1 {
		t.Fatalf("resources=%d", len(p.ResourceSpans))
	}
	res := p.ResourceSpans[0]
	var service string
	for _, kv := range res.Resource.Attributes {
		if kv.Key == "service.name" {
			service, _ = kv.Value["stringValue"].(string)
		}
	}
	spans := map[string]span{}
	for _, scope := range res.ScopeSpans {
		for _, s := range scope.Spans {
			spans[s.Name] = s
		}
	}
	a, b := spans["parent"], spans["child"]
	if service != "test-gateway" || len(res.ScopeSpans) != 2 || len(spans) != 2 || a.TraceID != parent.SpanContext().TraceID().String() || a.TraceID != b.TraceID || a.SpanID != parent.SpanContext().SpanID().String() || a.ParentSpanID != "" || b.ParentSpanID != a.SpanID || b.SpanID != child.SpanContext().SpanID().String() {
		t.Fatalf("unexpected resource or span links: %+v", res)
	}
	if a.Kind != 2 || a.Status.Code != 1 || b.Status.Code != 2 || b.Status.Message != "failed" || b.StartTimeUnixNano == "" || b.EndTimeUnixNano < b.StartTimeUnixNano {
		t.Fatalf("invalid span fields: %+v", spans)
	}
	values := map[string]map[string]any{}
	for _, kv := range b.Attributes {
		values[kv.Key] = kv.Value
	}
	if values["model"]["stringValue"] != "gpt4o" || values["count"]["intValue"] != "42" || values["cached"]["boolValue"] != false || values["score"]["doubleValue"] != 0.75 || values["tags"]["arrayValue"] == nil {
		t.Fatal(values)
	}
	t.Logf("POST /v1/traces service=%s scopes=%d spans=%d parent_link=true typed_attributes=%d", service, len(res.ScopeSpans), len(spans), len(values))
}

func TestOTLPTracesEndpoint(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://base:4318")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "http://trace:4318/custom/traces")
	if got := tracesEndpoint(); got != "http://trace:4318/custom/traces" {
		t.Fatal(got)
	}
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	if got := tracesEndpoint(); got != "" {
		t.Fatal(got)
	}
}
