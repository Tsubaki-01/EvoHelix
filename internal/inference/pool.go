package inference

import (
	"context"
	"errors"
	"log/slog"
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

type workItem struct {
	request protocol.InferenceRequest
	queued  time.Time
	ctx     context.Context
	ack     func(error)
}

type completedSignal struct {
	lane int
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

func (c *Consumer) scheduleModel(ctx context.Context, spec model.Spec, queues [2]chan *workItem, stop context.CancelFunc) error {
	fair := NewFairSlotScheduler(c.slotCfg)
	stats := c.stats[spec.ID]
	client, _ := c.models.ClientFor(spec.ID, c.httpClient)

	var heads [2]*workItem
	var retries [2][]*workItem
	var inflight [2]int
	var backoffTimer [2]*time.Timer
	var backoffCh [2]<-chan time.Time
	var backoffUntil [2]time.Time
	var quotaWait [2]time.Duration
	var activeCalls sync.WaitGroup
	defer activeCalls.Wait()
	defer stop()

	clearBackoff := func(lane int) {
		if timer := backoffTimer[lane]; timer != nil && !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		backoffCh[lane] = nil
	}
	defer func() {
		for lane := range backoffTimer {
			clearBackoff(lane)
		}
	}()

	doneCh := make(chan completedSignal, fair.TotalSlots())
	retryCh := make(chan retrySignal, fair.TotalSlots())

	popHead := func(lane int) *workItem {
		if heads[lane] != nil {
			return heads[lane]
		}
		if len(retries[lane]) > 0 {
			heads[lane] = retries[lane][0]
			retries[lane] = retries[lane][1:]
			return heads[lane]
		}
		select {
		case heads[lane] = <-queues[lane]:
		default:
		}
		return heads[lane]
	}

	for ctx.Err() == nil {
		// Drain any non-blocking completion/retry signals first so slot counts stay fresh.
		for draining := true; draining; {
			select {
			case sig := <-doneCh:
				inflight[sig.lane]--
			case r := <-retryCh:
				retries[r.lane] = append(retries[r.lane], r.item)
			default:
				draining = false
			}
		}

		var revoked [2]<-chan struct{}
		for i := range heads {
			for h := popHead(i); h != nil && h.ctx.Err() != nil; h = popHead(i) {
				clearBackoff(i)
				quotaWait[i] = 0
				heads[i] = nil
			}
			if heads[i] != nil {
				revoked[i] = heads[i].ctx.Done()
			}
			// A continuously runnable peer can keep us out of the blocking select.
			if backoffCh[i] != nil && !time.Now().Before(backoffUntil[i]) {
				clearBackoff(i)
			}
		}

		onlineReady := heads[onlineLane] != nil && backoffCh[onlineLane] == nil
		evalReady := heads[evalLane] != nil && backoffCh[evalLane] == nil
		lane := fair.Choose(onlineReady, evalReady, inflight[onlineLane], inflight[evalLane])
		if lane < 0 {
			var onlineCh, evalCh <-chan *workItem
			if heads[onlineLane] == nil {
				onlineCh = queues[onlineLane]
			}
			if heads[evalLane] == nil {
				evalCh = queues[evalLane]
			}
			select {
			case heads[onlineLane] = <-onlineCh:
			case heads[evalLane] = <-evalCh:
			case <-backoffCh[onlineLane]:
				backoffCh[onlineLane] = nil
			case <-backoffCh[evalLane]:
				backoffCh[evalLane] = nil
			case <-revoked[onlineLane]:
			case <-revoked[evalLane]:
			case sig := <-doneCh:
				inflight[sig.lane]--
			case r := <-retryCh:
				retries[r.lane] = append(retries[r.lane], r.item)
			case <-ctx.Done():
				return ctx.Err()
			}
			continue
		}

		item := heads[lane]
		selectedAt := time.Now()
		cost := model.ReserveTokens(item.request.Input)
		rejectReason := validateRequest(item.request, spec.Limits(), cost)

		if rejectReason == "" {
			delay, err := c.bus.limiter.Reserve(item.ctx, spec.Provider, spec.ID, spec.Limits(), cost)
			if item.ctx.Err() != nil {
				continue
			}
			if err != nil {
				return err
			}
			if delay > 0 {
				backoffUntil[lane] = time.Now().Add(delay)
				if backoffUntil[lane].Before(item.request.Deadline) {
					if backoffTimer[lane] == nil {
						backoffTimer[lane] = time.NewTimer(delay)
					} else {
						backoffTimer[lane].Reset(delay)
					}
					backoffCh[lane] = backoffTimer[lane].C
					quotaWait[lane] += delay
					continue
				}
				rejectReason = "model request deadline exceeded"
			}
		}

		waited := quotaWait[lane]
		quotaWait[lane] = 0
		stats.waitMS[lane].Add(waited.Milliseconds())
		bothReady := onlineReady && evalReady
		heads[lane] = nil
		fair.RecordGrant(lane, bothReady)
		inflight[lane]++

		if rejectReason == "" {
			sizeBucket := "short"
			if cost >= 512 {
				sizeBucket = "long"
			}
			c.queueWaitMS.WithLabelValues(spec.ID, laneNames[lane], sizeBucket).Observe(float64(time.Since(item.queued).Milliseconds()))
			stats.running[lane].Add(1)
			stats.starts[lane].Add(1)
			stats.tokens[lane].Add(int64(cost))
		}

		activeCalls.Add(1)
		go func() {
			defer activeCalls.Done()
			c.executeItem(ctx, spec, client, lane, item, cost, rejectReason, selectedAt, bothReady, waited, stats, doneCh, retryCh)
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

func (c *Consumer) executeItem(
	ctx context.Context,
	spec model.Spec,
	client model.Client,
	lane int,
	item *workItem,
	cost int,
	rejectReason string,
	selectedAt time.Time,
	bothReady bool,
	waited time.Duration,
	stats *modelStats,
	doneCh chan<- completedSignal,
	retryCh chan<- retrySignal,
) {
	callCtx, span := otel.Tracer("model-consumer").Start(item.ctx, "inference.attempt", trace.WithAttributes(
		attribute.String("request", item.request.RequestID),
		attribute.String("model", spec.ID),
		attribute.String("lane", laneNames[lane]),
		attribute.Int("reserved", cost),
		attribute.Int64("queued_ms", item.queued.UnixMilli()),
		attribute.Int64("selection_ns", selectedAt.UnixNano()),
		attribute.Bool("both_backlogged", bothReady),
		attribute.Int64("quota_wait_ms", waited.Milliseconds()),
		attribute.Int64("online_inflight", stats.running[onlineLane].Load()),
		attribute.Int64("eval_inflight", stats.running[evalLane].Load()),
	))
	defer span.End()

	reply := protocol.InferenceReply{InferenceRequest: item.request, Error: rejectReason}
	if rejectReason == "" {
		reqCtx, cancel := context.WithDeadline(callCtx, item.request.Deadline)
		comp, err := client.Complete(reqCtx, item.request.Input)
		cancel()
		stats.running[lane].Add(-1)

		if err != nil {
			span.RecordError(err)
			if retry, backoff := classifyRetry(err, stats, lane); retry && time.Now().Add(backoff).Before(item.request.Deadline) {
				span.SetAttributes(attribute.String("error", err.Error()), attribute.Bool("retry", true))
				select {
				case doneCh <- completedSignal{lane: lane}:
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
				case retryCh <- retrySignal{lane: lane, item: item}:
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
	err := c.bus.respond(callCtx, reply)
	item.ack(err)
	select {
	case doneCh <- completedSignal{lane: lane}:
	case <-ctx.Done():
	}
}

func classifyRetry(err error, stats *modelStats, lane int) (bool, time.Duration) {
	backoff := 100 * time.Millisecond
	var httpErr *model.HTTPError
	if errors.As(err, &httpErr) {
		if httpErr.Status == http.StatusTooManyRequests {
			stats.rejected[lane].Add(1)
		}
		if httpErr.Status == http.StatusTooManyRequests || httpErr.Status >= 500 {
			return true, max(backoff, httpErr.RetryAfter)
		}
		return false, 0
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true, backoff
	}
	return false, 0
}
