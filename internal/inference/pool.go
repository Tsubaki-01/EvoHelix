package inference

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"
)

const maxUpstreamRetries = 5

type workItem struct {
	attempts int
	request  protocol.InferenceRequest
	queued   time.Time
	ctx      context.Context
	ack      func(error)
}

type retrySignal struct {
	lane int
	item *workItem
}

type modelStats struct {
	running  [2]atomic.Int64
	starts   [2]atomic.Int64
	rejected [2]atomic.Int64
	tokens   [2]atomic.Int64
	waitMS   [2]atomic.Int64
}

// Consumer runs physically isolated per-model pull loops backed by FairSlotScheduler
// and distributed Redis Lua RPM/TPM token buckets.
type Consumer struct {
	bus         *Bus
	limiter     QuotaLimiter
	models      *model.Registry
	httpClient  *http.Client
	slotCfg     SlotConfig
	stats       map[string]*modelStats
	queueWaitMS *prometheus.HistogramVec
}

func NewConsumer(b *Bus, models *model.Registry, slotCfg SlotConfig) *Consumer {
	specs := models.List()
	stats := make(map[string]*modelStats, len(specs))
	for _, spec := range specs {
		stats[spec.ID] = &modelStats{}
	}
	return &Consumer{
		bus:         b,
		limiter:     RedisQuotaLimiter{Client: b.cache},
		models:      models,
		httpClient:  platform.Client(0),
		slotCfg:     slotCfg.normalized(),
		stats:       stats,
		queueWaitMS: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "inference_queue_wait_ms", Help: "Time from enqueue to admission in milliseconds.", Buckets: []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000}}, []string{"model", "lane", "size_bucket"}),
	}
}

// RegisterMetrics exports per-model, per-lane Prometheus inference counters and gauges.
func (c *Consumer) RegisterMetrics(reg prometheus.Registerer) {
	c.bus.RegisterMetrics(reg)
	reg.MustRegister(c.queueWaitMS)
	for id, st := range c.stats {
		modelID, s := id, st
		for lane, name := range laneNames {
			l, laneName := lane, name
			labels := prometheus.Labels{"model": modelID, "lane": laneName}
			reg.MustRegister(
				prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "inference_inflight", Help: "In-flight upstream model calls.", ConstLabels: labels}, func() float64 { return float64(s.running[l].Load()) }),
				prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "inference_starts_total", Help: "Admitted upstream model calls.", ConstLabels: labels}, func() float64 { return float64(s.starts[l].Load()) }),
				prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "inference_reserved_tokens_total", Help: "Total estimated tokens admitted.", ConstLabels: labels}, func() float64 { return float64(s.tokens[l].Load()) }),
				prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "inference_http_429_total", Help: "Upstream HTTP 429 rate-limit errors.", ConstLabels: labels}, func() float64 { return float64(s.rejected[l].Load()) }),
				prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "inference_quota_wait_ms_total", Help: "Cumulative quota wait time in milliseconds.", ConstLabels: labels}, func() float64 { return float64(s.waitMS[l].Load()) }),
			)
		}
	}
}

// Run launches one independent worker pool per registered model.
func (c *Consumer) Run(ctx context.Context) error {
	group, ctx := errgroup.WithContext(ctx)
	for _, spec := range c.models.List() {
		modelSpec := spec
		group.Go(func() error {
			for ctx.Err() == nil {
				if err := c.runModel(ctx, modelSpec); err != nil && ctx.Err() == nil {
					slog.Warn("inference.model_reconnect", "model", modelSpec.ID, "error", err)
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(time.Second):
				}
			}
			return ctx.Err()
		})
	}
	return group.Wait()
}

func (c *Consumer) runModel(parent context.Context, spec model.Spec) error {
	lifeCtx, stop := context.WithCancel(parent)
	defer stop()

	group, ctx := errgroup.WithContext(lifeCtx)
	var readers [2]*laneReader
	for lane := range readers {
		reader, err := openLane(ctx, c.bus, spec.ID, lane)
		if err != nil {
			return err
		}
		defer reader.client.CloseAllowingRebalance()
		readers[lane] = reader
	}
	var queues [2]chan *workItem
	for lane, reader := range readers {
		queues[lane] = make(chan *workItem, lanePrefetch)
		group.Go(func() error { return reader.run(ctx, queues[lane]) })
	}

	group.Go(func() error { return c.scheduleModel(ctx, spec, queues, stop) })
	return group.Wait()
}

type laneState struct {
	queue     <-chan *workItem
	head      *workItem
	retries   []*workItem
	inflight  int
	timer     *time.Timer
	backoff   <-chan time.Time
	until     time.Time
	quotaWait time.Duration
}

func (l *laneState) clearBackoff() {
	if l.timer != nil {
		l.timer.Stop()
	}
	l.backoff = nil
}

func (l *laneState) setBackoff(delay time.Duration) {
	if l.timer == nil {
		l.timer = time.NewTimer(delay)
	} else {
		l.timer.Reset(delay)
	}
	l.backoff = l.timer.C
	l.until = time.Now().Add(delay)
	l.quotaWait += delay
}

func (l *laneState) popHead() *workItem {
	if l.head != nil {
		return l.head
	}
	if len(l.retries) == 0 {
		select {
		case l.head = <-l.queue:
		default:
		}
		return l.head
	}
	l.head = l.retries[0]
	l.retries[0] = nil
	if len(l.retries) == 1 {
		l.retries = l.retries[:0]
	} else {
		l.retries = l.retries[1:]
	}
	return l.head
}

func (l *laneState) ready() bool {
	for h := l.popHead(); h != nil && h.ctx.Err() != nil; h = l.popHead() {
		l.clearBackoff()
		l.quotaWait = 0
		l.head = nil
	}
	// A runnable peer may keep the scheduler out of its blocking select.
	if l.backoff != nil && !time.Now().Before(l.until) {
		l.clearBackoff()
	}
	return l.head != nil && l.backoff == nil
}

type modelPool struct {
	bus    *Bus
	spec   model.Spec
	client model.Client
	stats  *modelStats
	lanes  [2]laneState
	done   chan int
	retry  chan retrySignal
}

func (p *modelPool) drainSignals() {
	for {
		select {
		case lane := <-p.done:
			p.lanes[lane].inflight--
		case r := <-p.retry:
			l := &p.lanes[r.lane]
			l.retries = append(l.retries, r.item)
		default:
			return
		}
	}
}

func (p *modelPool) wait(ctx context.Context) {
	var queues [2]<-chan *workItem
	var revoked [2]<-chan struct{}
	for i := range p.lanes {
		l := &p.lanes[i]
		if l.head == nil {
			queues[i] = l.queue
		} else {
			revoked[i] = l.head.ctx.Done()
		}
	}
	select {
	case lane := <-p.done:
		p.lanes[lane].inflight--
	case r := <-p.retry:
		l := &p.lanes[r.lane]
		l.retries = append(l.retries, r.item)
	case p.lanes[onlineLane].head = <-queues[onlineLane]:
	case p.lanes[evalLane].head = <-queues[evalLane]:
	case <-p.lanes[onlineLane].backoff:
		p.lanes[onlineLane].backoff = nil
	case <-p.lanes[evalLane].backoff:
		p.lanes[evalLane].backoff = nil
	case <-revoked[onlineLane]:
	case <-revoked[evalLane]:
	case <-ctx.Done():
	}
}

type admission struct {
	cost         int
	rejectReason string
	selectedAt   time.Time
	bothReady    bool
	waited       time.Duration
}

func (c *Consumer) scheduleModel(ctx context.Context, spec model.Spec, queues [2]chan *workItem, stop context.CancelFunc) error {
	fair := NewFairSlotScheduler(c.slotCfg)
	client, _ := c.models.ClientFor(spec.ID, c.httpClient)
	p := modelPool{
		bus: c.bus, spec: spec, client: client, stats: c.stats[spec.ID],
		done: make(chan int, fair.TotalSlots()), retry: make(chan retrySignal, fair.TotalSlots()),
	}
	var activeCalls sync.WaitGroup
	defer activeCalls.Wait()
	defer stop()
	for i, q := range queues {
		p.lanes[i].queue = q
		defer p.lanes[i].clearBackoff()
	}
	for ctx.Err() == nil {
		p.drainSignals()
		online, eval := &p.lanes[onlineLane], &p.lanes[evalLane]
		onlineReady, evalReady := online.ready(), eval.ready()
		lane := fair.Choose(onlineReady, evalReady, online.inflight, eval.inflight)
		if lane < 0 {
			p.wait(ctx)
			continue
		}
		l := &p.lanes[lane]
		item := l.head
		a := admission{
			selectedAt: time.Now(), cost: model.ReserveTokens(item.request.Input),
			bothReady: onlineReady && evalReady, waited: l.quotaWait,
		}
		a.rejectReason = validateRequest(item.request, spec.Limits(), a.cost)
		if a.rejectReason == "" {
			delay, err := c.limiter.Reserve(item.ctx, spec.Provider, spec.ID, spec.Limits(), a.cost)
			if item.ctx.Err() != nil {
				continue
			}
			if err != nil {
				return err
			}
			if delay > 0 {
				if time.Now().Add(delay).Before(item.request.Deadline) {
					l.setBackoff(delay)
					continue
				}
				a.rejectReason = "model request deadline exceeded"
			}
		}
		p.stats.waitMS[lane].Add(a.waited.Milliseconds())
		l.quotaWait = 0
		l.head = nil
		l.inflight++
		fair.RecordGrant(lane, a.bothReady)
		if a.rejectReason == "" {
			sizeBucket := "short"
			if a.cost >= 512 {
				sizeBucket = "long"
			}
			c.queueWaitMS.WithLabelValues(spec.ID, laneNames[lane], sizeBucket).Observe(float64(time.Since(item.queued).Milliseconds()))
			p.stats.running[lane].Add(1)
			p.stats.starts[lane].Add(1)
			p.stats.tokens[lane].Add(int64(a.cost))
		}
		activeCalls.Add(1)
		go func() {
			defer activeCalls.Done()
			p.executeItem(ctx, lane, item, a)
		}()
	}
	return ctx.Err()
}

func validateRequest(req protocol.InferenceRequest, limits model.Limits, cost int) string {
	switch {
	case !req.Deadline.After(time.Now()):
		return "model request deadline exceeded"
	case cost > limits.TPM:
		return "request exceeds model TPM capacity"
	case cost <= 0 || req.Input.MaxTokens < 0 || req.Input.MaxTokens > model.MaxOutputTokens:
		return "invalid max_tokens"
	default:
		return ""
	}
}

func (p *modelPool) executeItem(ctx context.Context, lane int, item *workItem, a admission) {
	stats := p.stats
	callCtx, span := otel.Tracer("model-consumer").Start(item.ctx, "inference.attempt", trace.WithAttributes(
		attribute.String("request", item.request.RequestID),
		attribute.String("model", p.spec.ID),
		attribute.String("lane", laneNames[lane]),
		attribute.Int("reserved", a.cost),
		attribute.Int64("queued_ms", item.queued.UnixMilli()),
		attribute.Int64("selection_ns", a.selectedAt.UnixNano()),
		attribute.Bool("both_backlogged", a.bothReady),
		attribute.Int64("quota_wait_ms", a.waited.Milliseconds()),
		attribute.Int64("online_inflight", stats.running[onlineLane].Load()),
		attribute.Int64("eval_inflight", stats.running[evalLane].Load()),
	))
	defer span.End()

	reply := protocol.InferenceReply{InferenceRequest: item.request, Error: a.rejectReason}
	if a.rejectReason == "" {
		reqCtx, cancel := context.WithDeadline(callCtx, item.request.Deadline)
		comp, err := p.client.Complete(reqCtx, item.request.Input)
		cancel()
		stats.running[lane].Add(-1)

		if err != nil {
			span.RecordError(err)
			item.attempts++
			if retry, backoff := classifyRetry(err, stats, lane, item.attempts); retry && time.Now().Add(backoff).Before(item.request.Deadline) {
				span.SetAttributes(attribute.String("error", err.Error()), attribute.Bool("retry", true))
				select {
				case p.done <- lane:
				case <-ctx.Done():
					return
				}
				timer := time.NewTimer(backoff)
				select {
				case <-timer.C:
				case <-item.ctx.Done():
					timer.Stop()
					return
				}
				select {
				case p.retry <- retrySignal{lane: lane, item: item}:
				case <-item.ctx.Done():
				}
				return
			}
			reply.Error = err.Error()
		} else {
			reply.Output = comp.Content
			reply.ToolCalls = comp.ToolCalls
			reply.FinishReason = comp.FinishReason
			reply.Usage = comp.Usage
		}
	}

	if reply.Error != "" {
		span.SetAttributes(attribute.String("error", reply.Error))
	}
	err := p.bus.respond(callCtx, reply)
	item.ack(err)
	select {
	case p.done <- lane:
	case <-ctx.Done():
	}
}

func classifyRetry(err error, stats *modelStats, lane, attempt int) (bool, time.Duration) {
	base := 100 * time.Millisecond << min(attempt-1, 4)
	backoff := base + rand.N(base/4)
	var httpErr *model.HTTPError
	if errors.As(err, &httpErr) {
		if httpErr.Status == http.StatusTooManyRequests {
			stats.rejected[lane].Add(1)
		}
		if httpErr.Status == http.StatusTooManyRequests || httpErr.Status >= 500 {
			return attempt <= maxUpstreamRetries, max(backoff, httpErr.RetryAfter)
		}
		return false, 0
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return attempt <= maxUpstreamRetries, backoff
	}
	return false, 0
}
