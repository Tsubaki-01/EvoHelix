package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func tracesEndpoint() string {
	if endpoint := Env("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", ""); endpoint != "" {
		return endpoint
	}
	if base := Env("OTEL_EXPORTER_OTLP_ENDPOINT", ""); base != "" {
		return strings.TrimRight(base, "/") + "/v1/traces"
	}
	return ""
}

func newTracerProvider() *sdktrace.TracerProvider {
	endpoint := tracesEndpoint()
	if endpoint == "" {
		return sdktrace.NewTracerProvider()
	}
	headers := make(http.Header)
	for _, pair := range strings.Split(os.Getenv("OTEL_EXPORTER_OTLP_HEADERS"), ",") {
		key, value, ok := strings.Cut(pair, "=")
		if !ok {
			continue
		}
		decoded, err := url.PathUnescape(strings.TrimSpace(value))
		if err == nil {
			headers.Set(strings.TrimSpace(key), decoded)
		}
	}
	headers.Set("Content-Type", "application/json")
	// The exporter must not instrument its own HTTP requests.
	exporter := &otlpHTTPExporter{endpoint: endpoint, headers: headers, client: &http.Client{Timeout: 5 * time.Second}}
	service := Env("OTEL_SERVICE_NAME", filepath.Base(os.Args[0]))
	return sdktrace.NewTracerProvider(
		sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", service))),
		sdktrace.WithSpanProcessor(sdktrace.NewBatchSpanProcessor(exporter)),
	)
}

// ShutdownTracing drains queued spans before the process exits.
func ShutdownTracing(ctx context.Context) error {
	if tp, ok := otel.GetTracerProvider().(*sdktrace.TracerProvider); ok {
		return tp.Shutdown(ctx)
	}
	return nil
}

type otlpHTTPExporter struct {
	endpoint string
	headers  http.Header
	client   *http.Client
}

type otlpAttribute struct {
	Key   string         `json:"key"`
	Value map[string]any `json:"value"`
}

func otlpArray[T any](items []T) map[string]any {
	values := make([]map[string]any, len(items))
	for i, v := range items {
		values[i] = otlpValue(v)
	}
	return map[string]any{"arrayValue": map[string]any{"values": values}}
}

func otlpValue(value any) map[string]any {
	switch v := value.(type) {
	case int64:
		return map[string]any{"intValue": strconv.FormatInt(v, 10)}
	case float64:
		return map[string]any{"doubleValue": v}
	case bool:
		return map[string]any{"boolValue": v}
	case []string:
		return otlpArray(v)
	case []int64:
		return otlpArray(v)
	case []float64:
		return otlpArray(v)
	case []bool:
		return otlpArray(v)
	default:
		return map[string]any{"stringValue": v}
	}
}

func otlpAttributes(attrs []attribute.KeyValue) []otlpAttribute {
	out := make([]otlpAttribute, len(attrs))
	for i, kv := range attrs {
		out[i] = otlpAttribute{Key: string(kv.Key), Value: otlpValue(kv.Value.AsInterface())}
	}
	return out
}

type otlpSpan struct {
	TraceID      string          `json:"traceId"`
	SpanID       string          `json:"spanId"`
	ParentSpanID string          `json:"parentSpanId,omitempty"`
	Name         string          `json:"name"`
	Kind         int             `json:"kind"`
	Start        int64           `json:"startTimeUnixNano,string"`
	End          int64           `json:"endTimeUnixNano,string"`
	Attributes   []otlpAttribute `json:"attributes"`
	Status       struct {
		Code    int    `json:"code"`
		Message string `json:"message,omitempty"`
	} `json:"status"`
	Events []map[string]any `json:"events,omitempty"`
	Links  []map[string]any `json:"links,omitempty"`
}

func encodeSpan(s sdktrace.ReadOnlySpan) otlpSpan {
	sc := s.SpanContext()
	span := otlpSpan{
		TraceID: sc.TraceID().String(), SpanID: sc.SpanID().String(),
		Name: s.Name(), Kind: int(s.SpanKind()), Start: s.StartTime().UnixNano(), End: s.EndTime().UnixNano(),
		Attributes: otlpAttributes(s.Attributes()),
	}
	if parent := s.Parent(); parent.IsValid() {
		span.ParentSpanID = parent.SpanID().String()
	}
	// The Go SDK's Ok and Error values are reversed relative to OTLP.
	switch status := s.Status(); status.Code {
	case codes.Ok:
		span.Status.Code = 1
	case codes.Error:
		span.Status.Code = 2
		span.Status.Message = status.Description
	}
	for _, event := range s.Events() {
		span.Events = append(span.Events, map[string]any{"name": event.Name, "timeUnixNano": strconv.FormatInt(event.Time.UnixNano(), 10), "attributes": otlpAttributes(event.Attributes)})
	}
	for _, link := range s.Links() {
		span.Links = append(span.Links, map[string]any{"traceId": link.SpanContext.TraceID().String(), "spanId": link.SpanContext.SpanID().String(), "attributes": otlpAttributes(link.Attributes)})
	}
	return span
}

func (e *otlpHTTPExporter) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	if len(spans) == 0 {
		return nil
	}
	type scope struct {
		Name    string `json:"name"`
		Version string `json:"version,omitempty"`
	}
	type scopeSpans struct {
		Scope scope      `json:"scope"`
		Spans []otlpSpan `json:"spans"`
	}
	// Each batch processor belongs to a single provider and resource.
	var groups []*scopeSpans
	byScope := make(map[scope]*scopeSpans)
	for _, s := range spans {
		info := s.InstrumentationScope()
		key := scope{info.Name, info.Version}
		group := byScope[key]
		if group == nil {
			group = &scopeSpans{Scope: key}
			byScope[key] = group
			groups = append(groups, group)
		}
		group.Spans = append(group.Spans, encodeSpan(s))
	}
	body, err := json.Marshal(map[string]any{"resourceSpans": []any{map[string]any{
		"resource":   map[string]any{"attributes": otlpAttributes(spans[0].Resource().Attributes())},
		"scopeSpans": groups,
	}}})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header = e.headers.Clone()
	resp, err := e.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		_, _ = io.Copy(io.Discard, resp.Body)
		return fmt.Errorf("OTLP trace export: %s: %s", resp.Status, strings.TrimSpace(string(snippet)))
	}
	_, err = io.Copy(io.Discard, resp.Body)
	return err
}

func (*otlpHTTPExporter) Shutdown(context.Context) error { return nil }
