package collector

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/errgroup"
)

// Options configures memory budget, slow-request classification, and ring sizing.
type Options struct {
	Budget    int64
	Slow      time.Duration
	QueueSize int
}

type lane struct {
	ring         *ringBuffer
	notify       chan struct{}
	enqueued     atomic.Int64
	queueDrops   atomic.Int64
	budgetDrops  atomic.Int64
	writeErrors  atomic.Int64
	invalidDrops atomic.Int64
}

// Collector manages dual lock-free ring buffers (high/normal), byte-level memory
// accounting, async Kafka batching, and local WAL spillover.
type Collector struct {
	cfg        Options
	objects    ObjectWriter
	sink       Sink
	wal        *WAL
	high       lane
	normal     lane
	wg         sync.WaitGroup
	used       atomic.Int64
	peak       atomic.Int64
	sampledOut atomic.Int64
	stop       chan struct{}
	done       chan struct{}
	stopOnce   sync.Once
	cancel     context.CancelFunc
}

func New(sink Sink, wal *WAL, objects ObjectWriter, cfg Options) *Collector {
	if cfg.Budget <= 0 {
		cfg.Budget = 256 << 20
	}
	if cfg.Slow <= 0 {
		cfg.Slow = time.Second
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 4096
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &Collector{
		cfg:     cfg,
		objects: objects,
		sink:    sink,
		wal:     wal,
		high:    lane{ring: newRingBuffer(uint64(cfg.QueueSize)), notify: make(chan struct{}, 1)},
		normal:  lane{ring: newRingBuffer(uint64(cfg.QueueSize)), notify: make(chan struct{}, 1)},
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
		cancel:  cancel,
	}
	go c.run(ctx)
	return c
}

// limit reserves the top 10% of the memory budget exclusively for high-priority events.
func (c *Collector) limit(high bool) int64 {
	if high {
		return c.cfg.Budget
	}
	return c.cfg.Budget - c.cfg.Budget/10
}

func (c *Collector) reserve(n int64, high bool) bool {
	if n <= 0 {
		return true
	}
	capLimit := c.limit(high)
	for {
		before := c.used.Load()
		after := before + n
		if after > capLimit {
			return false
		}
		if c.used.CompareAndSwap(before, after) {
			for peak := c.peak.Load(); after > peak && !c.peak.CompareAndSwap(peak, after); peak = c.peak.Load() {
			}
			return true
		}
	}
}

func (c *Collector) lane(high bool) *lane {
	if high {
		return &c.high
	}
	return &c.normal
}

func (c *Collector) submit(x *Capture) {
	l := c.lane(x.high)
	if l.ring.Offer(x) {
		l.enqueued.Add(1)
		select {
		case l.notify <- struct{}{}:
		default:
		}
		return
	}
	// Never block the request thread when the ring is saturated.
	l.queueDrops.Add(1)
	x.release()
}

// Close drains both rings after HTTP traffic stops. Unsent WAL segments survive restart.
func (c *Collector) Close(ctx context.Context) error {
	c.stopOnce.Do(func() { close(c.stop) })
	select {
	case <-c.done:
		return nil
	case <-ctx.Done():
		c.cancel()
		return ctx.Err()
	}
}

func (c *Collector) run(ctx context.Context) {
	for _, l := range []*lane{&c.high, &c.normal} {
		c.wg.Add(1)
		go func() {
			defer c.wg.Done()
			c.drainLoop(ctx, l)
		}()
	}

	if c.wal != nil {
		c.wg.Add(1)
		go func() {
			defer c.wg.Done()
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-c.stop:
					return
				case <-ticker.C:
					replayCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
					_ = c.wal.Replay(replayCtx, c.sink)
					cancel()
				}
			}
		}()
	}

	c.wg.Wait()
	c.cancel()
	close(c.done)
}

func (l *lane) pop() *Capture {
	return l.ring.Pop()
}

func (c *Collector) drainLoop(ctx context.Context, l *lane) {
	linger := time.NewTicker(20 * time.Millisecond)
	defer linger.Stop()
	batch := make([]*Capture, 0, 64)

	for {
		stopping := false
		select {
		case <-c.stop:
			stopping = true
		case <-l.notify:
		case <-linger.C:
		}

		for {
			for len(batch) < cap(batch) {
				next := l.pop()
				if next == nil {
					break
				}
				batch = append(batch, next)
			}
			if len(batch) == 0 {
				break
			}
			c.flushBatch(ctx, batch, l)
			clear(batch)
			batch = batch[:0]
		}

		if stopping {
			return
		}
	}
}

func (x *Capture) needsOffload() bool {
	for _, f := range x.fields {
		if !f.truncated && f.length > inlineLimit {
			return true
		}
	}
	return false
}

func (x *Capture) materialize(ctx context.Context) (Record, error) {
	defer x.release()
	if x.collector.objects != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
	}
	return x.materializeAndEncode(ctx)
}

func (c *Collector) flushBatch(ctx context.Context, batch []*Capture, l *lane) {
	records := make([]Record, 0, len(batch))
	collect := func(rec Record, err error) {
		switch {
		case err == nil:
			records = append(records, rec)
		case err == errBudget:
			l.budgetDrops.Add(1)
		default:
			l.invalidDrops.Add(1)
		}
	}
	if len(batch) > 1 && c.objects != nil && slices.ContainsFunc(batch, (*Capture).needsOffload) {
		type materialized struct {
			rec Record
			err error
		}
		slots := make([]materialized, len(batch))
		var g errgroup.Group
		g.SetLimit(8)
		for i, x := range batch {
			g.Go(func() error {
				slots[i].rec, slots[i].err = x.materialize(ctx)
				return nil // Each capture has its own outcome, independent of its neighbors.
			})
		}
		_ = g.Wait()
		for _, slot := range slots {
			collect(slot.rec, slot.err)
		}
	} else {
		for _, x := range batch {
			collect(x.materialize(ctx))
		}
	}
	if len(records) == 0 {
		return
	}
	defer func() {
		for _, rec := range records {
			c.used.Add(-rec.charge())
		}
	}()

	sendCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	errs := c.sink.Write(sendCtx, records)
	cancel()

	var failed []Record
	for i, err := range errs {
		if err == nil {
			continue
		}
		if permanentRecordError(err) {
			l.invalidDrops.Add(1)
		} else {
			failed = append(failed, records[i])
		}
	}
	if len(failed) == 0 {
		return
	}
	if c.wal == nil {
		l.writeErrors.Add(int64(len(failed)))
		return
	}
	if _, err := c.wal.Append(failed, l == &c.high); err != nil {
		l.writeErrors.Add(int64(len(failed)))
	}
}

// RegisterMetrics exports collector buffer, sampling, drop, and WAL gauges/counters.
func (c *Collector) RegisterMetrics(reg prometheus.Registerer) {
	reg.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "evohelix_collector_buffer_bytes", Help: "Current memory charged to trace collector."}, func() float64 { return float64(c.used.Load()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "evohelix_collector_peak_bytes", Help: "Peak memory charged to trace collector."}, func() float64 { return float64(c.peak.Load()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "evohelix_collector_budget_bytes", Help: "Configured memory budget in bytes."}, func() float64 { return float64(c.cfg.Budget) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "evohelix_collector_sampled_out_total", Help: "Normal traces dropped by adaptive tail sampling."}, func() float64 { return float64(c.sampledOut.Load()) }),
	)

	for _, entry := range []struct {
		name string
		lane *lane
	}{{"high", &c.high}, {"normal", &c.normal}} {
		l := entry.lane
		p := entry.name
		reg.MustRegister(
			prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "evohelix_collector_enqueued_total", Help: "Traces enqueued into ring buffer.", ConstLabels: prometheus.Labels{"priority": p}}, func() float64 { return float64(l.enqueued.Load()) }),
			prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "evohelix_collector_dropped_total", Help: "Traces dropped by collector.", ConstLabels: prometheus.Labels{"priority": p, "reason": "queues_full"}}, func() float64 { return float64(l.queueDrops.Load()) }),
			prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "evohelix_collector_dropped_total", Help: "Traces dropped by collector.", ConstLabels: prometheus.Labels{"priority": p, "reason": "budget"}}, func() float64 { return float64(l.budgetDrops.Load()) }),
			prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "evohelix_collector_dropped_total", Help: "Traces dropped by collector.", ConstLabels: prometheus.Labels{"priority": p, "reason": "storage_error"}}, func() float64 { return float64(l.writeErrors.Load()) }),
			prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "evohelix_collector_dropped_total", Help: "Traces dropped by collector.", ConstLabels: prometheus.Labels{"priority": p, "reason": "invalid_record"}}, func() float64 { return float64(l.invalidDrops.Load()) }),
		)
	}

	if c.wal != nil {
		w := c.wal
		reg.MustRegister(
			prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "evohelix_collector_wal_bytes", Help: "Bytes currently buffered in local WAL segments."}, func() float64 { return float64(w.Stats().Bytes) }),
			prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "evohelix_collector_wal_corrupt_total", Help: "Corrupt WAL segments moved to quarantine."}, func() float64 { return float64(w.corrupt.Load()) }),
			prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "evohelix_collector_replayed_total", Help: "Records replayed from local WAL to Kafka."}, func() float64 { return float64(w.Stats().Replayed) }),
			prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "evohelix_collector_wal_dropped_total", Help: "Records dropped or evicted at WAL capacity.", ConstLabels: prometheus.Labels{"priority": "high"}}, func() float64 { return float64(w.Stats().DroppedHigh) }),
			prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "evohelix_collector_wal_dropped_total", Help: "Records dropped or evicted at WAL capacity.", ConstLabels: prometheus.Labels{"priority": "normal"}}, func() float64 { return float64(w.Stats().DroppedNormal) }),
		)
	}
}
