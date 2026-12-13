package gateway

import (
	"runtime/metrics"
	"strconv"
	"sync"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/prometheus/client_golang/prometheus"
)

const secondRingSize = 64

var latencyBuckets = []float64{1, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10000, 30000, 60000}

type secondSlot struct {
	mu   sync.Mutex
	unix int64
	rows map[protocol.RouteTag]*protocol.GatewaySecond
}

// Metrics tracks full pre-sampling traffic via lock-free Prometheus counters/histograms
// plus a 64-slot ring array for 1-second fast-path canary reporting.
type Metrics struct {
	requests   *prometheus.CounterVec
	failed     *prometheus.CounterVec
	toolCalls  *prometheus.CounterVec
	toolErrors *prometheus.CounterVec
	feedback   *prometheus.CounterVec
	latencyMS  *prometheus.HistogramVec
	ttftMS     *prometheus.HistogramVec
	ring       [secondRingSize]secondSlot
}

func NewMetrics(reg prometheus.Registerer) *Metrics {
	labels := []string{"release", "stage", "version", "cohort"}
	m := &Metrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "evohelix_gateway_requests_total",
			Help: "Total agent requests completed by route cohort.",
		}, labels),
		failed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "evohelix_gateway_failed_requests_total",
			Help: "Total failed agent requests by route cohort.",
		}, labels),
		toolCalls: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "evohelix_gateway_tool_calls_total",
			Help: "Total tool calls invoked by route cohort.",
		}, labels),
		toolErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "evohelix_gateway_tool_errors_total",
			Help: "Total tool call errors by route cohort.",
		}, labels),
		feedback: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "evohelix_gateway_feedback_total",
			Help: "Total negative feedback reports by route cohort.",
		}, labels),
		ttftMS: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "evohelix_gateway_ttft_ms", Help: "Streaming time to first chunk in milliseconds.", Buckets: latencyBuckets}, labels),
		latencyMS: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "evohelix_gateway_latency_ms",
			Help:    "End-to-end gateway latency in milliseconds.",
			Buckets: latencyBuckets,
		}, labels),
	}
	if reg != nil {
		reg.MustRegister(m.requests, m.failed, m.toolCalls, m.toolErrors, m.feedback, m.latencyMS, m.ttftMS)
		registerRuntimeMetrics(reg)
	}
	return m
}

// registerRuntimeMetrics reads Go memory and GC stats via runtime/metrics without STW pauses.
func registerRuntimeMetrics(reg prometheus.Registerer) {
	readSample := func(name string) float64 {
		samples := []metrics.Sample{{Name: name}}
		metrics.Read(samples)
		switch samples[0].Value.Kind() {
		case metrics.KindUint64:
			return float64(samples[0].Value.Uint64())
		case metrics.KindFloat64:
			return samples[0].Value.Float64()
		default:
			return 0
		}
	}
	reg.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "evohelix_gateway_heap_bytes",
			Help: "Live heap object bytes sampled without STW via runtime/metrics.",
		}, func() float64 { return readSample("/memory/classes/heap/objects:bytes") }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "evohelix_gateway_alloc_bytes_total",
			Help: "Cumulative heap bytes allocated by the gateway process.",
		}, func() float64 { return readSample("/gc/heap/allocs:bytes") }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "evohelix_gateway_gc_cpu_fraction",
			Help: "Fraction of CPU time spent in GC sampled via runtime/metrics.",
		}, func() float64 {
			total := readSample("/cpu/classes/total:cpu-seconds")
			if total <= 0 {
				return 0
			}
			return readSample("/cpu/classes/gc/total:cpu-seconds") / total
		}),
	)
}

func (m *Metrics) Observe(route protocol.RouteTag, unixSec, latencyMS int64, failed bool, calls, toolErrors int) {
	if m == nil {
		return
	}
	stage := strconv.Itoa(route.Stage)
	m.requests.WithLabelValues(route.Release, stage, route.Version, route.Cohort).Inc()
	m.latencyMS.WithLabelValues(route.Release, stage, route.Version, route.Cohort).Observe(float64(latencyMS))
	if calls > 0 {
		m.toolCalls.WithLabelValues(route.Release, stage, route.Version, route.Cohort).Add(float64(calls))
	}
	if toolErrors > 0 {
		m.toolErrors.WithLabelValues(route.Release, stage, route.Version, route.Cohort).Add(float64(toolErrors))
	}
	if failed {
		m.failed.WithLabelValues(route.Release, stage, route.Version, route.Cohort).Inc()
	}

	if route.Release == "" {
		return
	}
	slot := &m.ring[unixSec&(secondRingSize-1)]
	slot.mu.Lock()
	if slot.unix != unixSec {
		slot.unix = unixSec
		if slot.rows == nil {
			slot.rows = make(map[protocol.RouteTag]*protocol.GatewaySecond, 4)
		} else {
			clear(slot.rows)
		}
	}
	row := slot.rows[route]
	if row == nil {
		row = &protocol.GatewaySecond{RouteTag: route, Unix: unixSec}
		slot.rows[route] = row
	}
	row.Completed++
	if failed {
		row.Failed++
	}
	slot.mu.Unlock()
}

func (m *Metrics) ObserveTTFT(route protocol.RouteTag, ttftMS int64) {
	if m == nil {
		return
	}
	m.ttftMS.WithLabelValues(route.Release, strconv.Itoa(route.Stage), route.Version, route.Cohort).Observe(float64(ttftMS))
}

func (m *Metrics) Feedback(route protocol.RouteTag) {
	if m == nil {
		return
	}
	m.feedback.WithLabelValues(route.Release, strconv.Itoa(route.Stage), route.Version, route.Cohort).Inc()
}

// Seconds returns a snapshot of completed counts for the requested Unix second.
func (m *Metrics) Seconds(unixSec int64) []protocol.GatewaySecond {
	if m == nil {
		return nil
	}
	slot := &m.ring[unixSec&(secondRingSize-1)]
	slot.mu.Lock()
	defer slot.mu.Unlock()
	if slot.unix != unixSec || len(slot.rows) == 0 {
		return nil
	}
	out := make([]protocol.GatewaySecond, 0, len(slot.rows))
	for _, row := range slot.rows {
		out = append(out, *row)
	}
	return out
}
