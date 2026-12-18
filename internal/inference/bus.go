// Package inference implements the Kafka pull-based LLM inference bus with
// per-model topic isolation, Redis Lua dual token-bucket rate limiting,
// 9:1 guaranteed-quota fair scheduling, and Pub/Sub synchronous reply wakeup.
package inference

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"log/slog"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/bus"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
)

const (
	onlineTopic         = "llm.req.online"
	repliesTopic        = "llm.reply.events"
	evalTopicPrefix     = "llm.req.eval."
	DLQTopic            = "llm.dlq"
	gatewayNotifyPrefix = "inference:notify:gw:"
)

func (b *Bus) replyPartition(replyTarget, key string) int32 {
	if replyTarget != "" {
		return hashPartition(key, b.syncReplyPartitions)
	}
	return b.syncReplyPartitions + hashPartition(key, b.evalReplyPartitions)
}

func hashPartition(key string, numPartitions int32) int32 {
	return int32(crc32.ChecksumIEEE([]byte(key)) % uint32(numPartitions))
}

type recordWriter interface {
	ProduceSync(context.Context, ...*kgo.Record) kgo.ProduceResults
	Close()
}

// Bus produces inference requests/replies over Kafka and wakes synchronous callers via Redis.
type Bus struct {
	syncReplyPartitions, evalReplyPartitions int32

	brokers     []string
	writer      recordWriter
	cache       *redis.Client
	models      *model.Registry
	poisonPills *prometheus.CounterVec

	gatewayID string
	waiters   sync.Map // request ID -> chan struct{}
	muxMu     sync.Mutex
	muxCtx    context.Context
	stopMux   context.CancelFunc
	sub       *redis.PubSub
	ready     chan struct{}
	muxDone   chan struct{}
}

// Open constructs a Bus with explicit Kafka brokers, Redis client, and model registry.
func Open(brokers []string, cache *redis.Client, models *model.Registry) (*Bus, error) {
	syncN, err := platform.EnvInt("REPLY_SYNC_PARTITIONS", 2)
	if err != nil || syncN <= 0 || syncN > math.MaxInt32 {
		return nil, errors.New("REPLY_SYNC_PARTITIONS must be a positive int32")
	}
	evalN, err := platform.EnvInt("REPLY_EVAL_PARTITIONS", 2)
	if err != nil || evalN <= 0 || evalN > math.MaxInt32-syncN {
		return nil, errors.New("REPLY_EVAL_PARTITIONS must be positive and total reply partitions must fit int32")
	}
	writer, err := bus.Producer(brokers, kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		return nil, err
	}
	b := newBus(brokers, writer, cache, models)
	b.syncReplyPartitions, b.evalReplyPartitions = int32(syncN), int32(evalN)
	return b, nil
}

func newBus(brokers []string, writer recordWriter, cache *redis.Client, models *model.Registry) *Bus {
	ctx, cancel := context.WithCancel(context.Background())
	return &Bus{
		syncReplyPartitions: 2,
		evalReplyPartitions: 2,

		muxCtx:    ctx,
		stopMux:   cancel,
		brokers:   append([]string(nil), brokers...),
		writer:    writer,
		cache:     cache,
		models:    models,
		gatewayID: uuid.NewString(),
		poisonPills: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "inference_poison_pill_total",
			Help: "Malformed Kafka records successfully forwarded to the inference DLQ.",
		}, []string{"topic", "group"}),
	}
}

func (b *Bus) RegisterMetrics(reg prometheus.Registerer) {
	reg.MustRegister(b.poisonPills)
}

func (b *Bus) Close() {
	b.stopMux()
	b.muxMu.Lock()
	sub := b.sub
	b.muxMu.Unlock()
	if sub != nil {
		_ = sub.Close() // Unblock Receive, which can outlive context cancellation.
		<-b.muxDone
	}
	b.writer.Close()
}

func (b *Bus) onlineReady() <-chan struct{} {
	b.muxMu.Lock()
	defer b.muxMu.Unlock()
	if b.sub == nil && b.muxCtx.Err() == nil {
		b.ready = make(chan struct{})
		b.muxDone = make(chan struct{})
		b.sub = b.cache.Subscribe(b.muxCtx)
		go b.readNotifications()
	}
	return b.ready
}

func (b *Bus) readNotifications() {
	defer close(b.muxDone)
	const initial = 100 * time.Millisecond
	backoff := initial
	connected := false
	// go-redis retains the channel and resubscribes on the next connection.
	err := b.sub.Subscribe(b.muxCtx, gatewayNotifyPrefix+b.gatewayID)
	for b.muxCtx.Err() == nil {
		if err != nil {
			if connected {
				b.muxMu.Lock()
				b.ready = make(chan struct{})
				b.muxMu.Unlock()
				connected = false
			}
			select {
			case <-b.muxCtx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(2*backoff, time.Second)
		}
		var event any
		event, err = b.sub.Receive(b.muxCtx)
		if err != nil {
			continue
		}
		switch msg := event.(type) {
		case *redis.Subscription:
			if !connected && msg.Kind == "subscribe" {
				close(b.ready)
				connected = true
				backoff = initial
			}
		case *redis.Message:
			if waiter, ok := b.waiters.Load(msg.Payload); ok {
				select {
				case waiter.(chan struct{}) <- struct{}{}:
				default:
				}
			}
		}
	}
}

func (b *Bus) produce(ctx context.Context, rec *kgo.Record) error {
	bus.Inject(ctx, rec)
	return b.writer.ProduceSync(ctx, rec).FirstErr()
}

// PublishDLQ preserves the original bytes and confirms the write before the source can advance.
func (b *Bus) PublishDLQ(ctx context.Context, group string, rec *kgo.Record, reason string) error {
	err := b.produce(bus.Extract(ctx, rec), &kgo.Record{
		Topic: DLQTopic, Partition: hashPartition(string(rec.Key), 4),
		Key: rec.Key, Value: rec.Value,
		Headers: []kgo.RecordHeader{
			{Key: "dlq_source_topic", Value: []byte(rec.Topic)},
			{Key: "dlq_source_partition", Value: []byte(strconv.Itoa(int(rec.Partition)))},
			{Key: "dlq_source_offset", Value: []byte(strconv.FormatInt(rec.Offset, 10))},
			{Key: "dlq_consumer_group", Value: []byte(group)},
			{Key: "dlq_error", Value: []byte(reason)},
		},
	})
	if err != nil {
		return err
	}
	b.poisonPills.WithLabelValues(rec.Topic, group).Inc()
	slog.Warn("inference.poison_pill", "topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset, "group", group, "error", reason)
	return nil
}

func (b *Bus) send(ctx context.Context, topic, key string, part int32, value any) error {
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return b.produce(ctx, &kgo.Record{
		Topic:     topic,
		Partition: part,
		Key:       []byte(key),
		Value:     payload,
	})
}

func (b *Bus) respond(ctx context.Context, reply protocol.InferenceReply) error {
	key := cmp.Or(reply.TaskID(), reply.RequestID)
	if reply.ReplyTarget != "" {
		key = cmp.Or(reply.SessionKey, key)
	}
	reply.Input = model.Request{}
	return b.send(ctx, repliesTopic, key, b.replyPartition(reply.ReplyTarget, key), reply)
}

// PublishEval sends a single evaluation request to its model topic.
func (b *Bus) PublishEval(ctx context.Context, req protocol.InferenceRequest) error {
	ctx = propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": req.Traceparent})
	if _, ok := b.models.Get(req.ModelID); !ok {
		return b.respond(ctx, protocol.InferenceReply{InferenceRequest: req, Error: "unknown model " + req.ModelID})
	}
	key := req.TaskID()
	if key == "" {
		key = req.RequestID
	}
	return b.send(ctx, evalTopicPrefix+req.ModelID, key, hashPartition(key, 4), req)
}

// SubmitSync publishes on the requested lane and waits for the cached reply.
func (b *Bus) SubmitSync(ctx context.Context, lane, sessionKey string, input model.Request) (model.Completion, error) {
	if lane != protocol.LaneOnline && lane != protocol.LaneEval {
		return model.Completion{}, fmt.Errorf("unknown inference lane %q", lane)
	}
	spec, ok := b.models.Get(input.Model)
	if !ok {
		return model.Completion{}, fmt.Errorf("unknown model %q", input.Model)
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
	}
	select {
	case <-b.onlineReady():
	case <-ctx.Done():
		return model.Completion{}, ctx.Err()
	case <-b.muxCtx.Done():
		return model.Completion{}, b.muxCtx.Err()
	}
	deadline, _ := ctx.Deadline()
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	req := protocol.InferenceRequest{
		Traceparent: carrier.Get("traceparent"),
		Lane:        lane,
		RequestID:   uuid.NewString(),
		ReplyTarget: b.gatewayID,
		SessionKey:  sessionKey,
		ModelID:     input.Model,
		Provider:    spec.Provider,
		Input:       input,
		Deadline:    deadline,
	}

	replyKey := "inference:reply:" + req.RequestID
	ch := make(chan struct{}, 1)
	b.waiters.Store(req.RequestID, ch)
	defer b.waiters.Delete(req.RequestID)

	topic := onlineTopic
	if lane == protocol.LaneEval {
		topic = evalTopicPrefix + spec.ID
	}
	key := cmp.Or(sessionKey, req.RequestID)
	pubCtx, span := otel.Tracer("inference-proxy").Start(ctx, "inference.sync_publish")
	span.SetAttributes(attribute.String("request", req.RequestID), attribute.String("model", spec.ID), attribute.String("lane", lane))
	err := b.send(pubCtx, topic, key, hashPartition(key, 4), req)
	span.SetAttributes(attribute.Bool("confirmed", err == nil))
	span.End()
	if err != nil {
		return model.Completion{}, err
	}

	fallback := time.NewTicker(time.Second)
	defer fallback.Stop()
	for {
		raw, err := b.cache.Get(ctx, replyKey).Bytes()
		if errors.Is(err, redis.Nil) {
			select {
			case <-ctx.Done():
				return model.Completion{}, ctx.Err()
			case <-b.muxCtx.Done():
				return model.Completion{}, b.muxCtx.Err()
			case <-ch:
			case <-fallback.C:
			}
			continue
		}
		if err != nil {
			return model.Completion{}, err
		}
		var reply protocol.InferenceReply
		if err := json.Unmarshal(raw, &reply); err != nil {
			return model.Completion{}, err
		}
		if reply.Error != "" {
			return model.Completion{}, errors.New(reply.Error)
		}
		return model.Completion{
			Model: reply.ModelID, Content: reply.Output, Usage: reply.Usage,
			ToolCalls: reply.ToolCalls, FinishReason: reply.FinishReason,
		}, nil
	}
}

func (b *Bus) consumeReplies(ctx context.Context, group string, wantSync bool, process func(context.Context, protocol.InferenceReply) error) error {
	client, err := bus.Consumer(b.brokers, group, []string{repliesTopic})
	if err != nil {
		return err
	}
	defer client.CloseAllowingRebalance()

	for ctx.Err() == nil {
		fetches := client.PollRecords(ctx, 32)
		if errs := fetches.Errors(); len(errs) > 0 {
			return errs[0].Err
		}
		records := fetches.Records()
		if len(records) > 0 {
			if err := b.consumeReplyBatch(ctx, group, wantSync, records, process, client.CommitRecords); err != nil {
				return err
			}
		}
		client.AllowRebalance()
	}
	return ctx.Err()
}

func (b *Bus) consumeReplyBatch(ctx context.Context, group string, wantSync bool, records []*kgo.Record,
	process func(context.Context, protocol.InferenceReply) error, commit func(context.Context, ...*kgo.Record) error) error {
	for _, rec := range records {
		var reply protocol.InferenceReply
		if err := json.Unmarshal(rec.Value, &reply); err != nil {
			if err := b.PublishDLQ(ctx, group, rec, err.Error()); err != nil {
				return err
			}
			continue
		}
		if (reply.ReplyTarget != "") != wantSync {
			continue
		}
		if err := process(bus.Extract(ctx, rec), reply); err != nil {
			return err
		}
	}
	return commit(ctx, records...)
}

// SyncReplies wakes HTTP waiters on both request lanes.
func (b *Bus) SyncReplies(ctx context.Context) error {
	return b.consumeReplies(ctx, "inference-sync-replies", true, b.cacheSyncReply)
}

func (b *Bus) cacheSyncReply(ctx context.Context, r protocol.InferenceReply) error {
	ttl := time.Until(r.Deadline)
	if ttl <= 0 {
		return nil
	}
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}
	replyKey := "inference:reply:" + r.RequestID
	if err := b.cache.SetNX(ctx, replyKey, raw, ttl+time.Second).Err(); err != nil {
		return err
	}
	return b.cache.Publish(ctx, gatewayNotifyPrefix+r.ReplyTarget, r.RequestID).Err()
}

// EvalReplies delivers evaluation replies to workers with manual commit after PG durability.
func (b *Bus) EvalReplies(ctx context.Context, process func(context.Context, protocol.InferenceReply) error) error {
	return b.consumeReplies(ctx, "eval-workers", false, process)
}
