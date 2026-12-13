// Package inference implements the Kafka pull-based LLM inference bus with
// per-model topic isolation, Redis Lua dual token-bucket rate limiting,
// 9:1 guaranteed-quota fair scheduling, and Pub/Sub online reply wakeup.
package inference

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/bus"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
)

const (
	onlineTopic     = "llm.req.online"
	repliesTopic    = "llm.reply.events"
	evalTopicPrefix = "llm.req.eval."
)

// replyPartition keeps online replies on partitions [0,1] and eval replies on [2,3]
// so KEDA wakes Eval Workers exclusively on evaluation reply lag.
func replyPartition(lane, key string) int32 {
	offset := int32(2)
	if lane == protocol.LaneOnline {
		offset = 0
	}
	return offset + int32(crc32.ChecksumIEEE([]byte(key))%2)
}

func hashPartition(key string, numPartitions int32) int32 {
	return int32(crc32.ChecksumIEEE([]byte(key)) % uint32(numPartitions))
}

// Bus produces inference requests/replies over Kafka and coordinates online reply wakeup via Redis.
type Bus struct {
	brokers []string
	writer  *kgo.Client
	cache   *redis.Client
	models  *model.Registry
	limiter QuotaLimiter
}

// Open constructs a Bus with explicit Kafka brokers, Redis client, and model registry.
func Open(brokers []string, cache *redis.Client, models *model.Registry) (*Bus, error) {
	writer, err := bus.Producer(brokers, kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		return nil, err
	}
	return &Bus{
		brokers: append([]string(nil), brokers...),
		writer:  writer,
		cache:   cache,
		models:  models,
		limiter: RedisQuotaLimiter{Client: cache},
	}, nil
}

func (b *Bus) Close() {
	b.writer.Close()
}

func (b *Bus) send(ctx context.Context, topic, key string, part int32, value any) error {
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return bus.Send(ctx, b.writer, &kgo.Record{
		Topic:     topic,
		Partition: part,
		Key:       []byte(key),
		Value:     payload,
	})
}

func (b *Bus) respond(ctx context.Context, reply protocol.InferenceReply) error {
	key := reply.TaskID()
	if reply.Lane == protocol.LaneOnline {
		key = reply.SessionKey
	}
	if key == "" {
		key = reply.RequestID
	}
	reply.Input = model.Request{}
	return b.send(ctx, repliesTopic, key, replyPartition(reply.Lane, key), reply)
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

// Online enqueues a high-priority online request to Kafka and awaits the reply
// via Redis Pub/Sub notification (with a single cache check to close the subscribe race).
func (b *Bus) Online(ctx context.Context, sessionID string, input model.Request) (model.Completion, error) {
	spec, ok := b.models.Get(input.Model)
	if !ok {
		return model.Completion{}, fmt.Errorf("unknown model %q", input.Model)
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
	}
	deadline, _ := ctx.Deadline()
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	req := protocol.InferenceRequest{
		Traceparent: carrier.Get("traceparent"),
		Lane:        protocol.LaneOnline,
		RequestID:   uuid.NewString(),
		SessionKey:  sessionID,
		ModelID:     input.Model,
		Provider:    spec.Provider,
		Input:       input,
		Deadline:    deadline,
	}

	replyKey := "inference:reply:" + req.RequestID
	notifyCh := "inference:notify:" + req.RequestID

	// Subscribe BEFORE producing to Kafka so we never miss the wakeup event.
	pubsub := b.cache.Subscribe(ctx, notifyCh)
	defer pubsub.Close()
	if _, err := pubsub.Receive(ctx); err != nil {
		return model.Completion{}, fmt.Errorf("subscribe reply channel: %w", err)
	}

	pubCtx, span := otel.Tracer("gateway").Start(ctx, "inference.online_publish")
	span.SetAttributes(attribute.String("request", req.RequestID), attribute.String("model", spec.ID))
	err := b.send(pubCtx, onlineTopic, sessionID, hashPartition(sessionID, 4), req)
	span.SetAttributes(attribute.Bool("confirmed", err == nil))
	span.End()
	if err != nil {
		return model.Completion{}, err
	}

	checkCache := func() (model.Completion, bool, error) {
		raw, err := b.cache.Get(ctx, replyKey).Bytes()
		if errors.Is(err, redis.Nil) {
			return model.Completion{}, false, nil
		}
		if err != nil {
			return model.Completion{}, false, err
		}
		var reply protocol.InferenceReply
		if err := json.Unmarshal(raw, &reply); err != nil {
			return model.Completion{}, true, err
		}
		if reply.Error != "" {
			return model.Completion{}, true, errors.New(reply.Error)
		}
		return model.Completion{Model: reply.ModelID, Content: reply.Output, Usage: reply.Usage}, true, nil
	}

	if comp, ready, err := checkCache(); ready || err != nil {
		return comp, err
	}

	msgCh := pubsub.Channel()
	fallback := time.NewTicker(time.Second)
	defer fallback.Stop()

	for {
		select {
		case <-ctx.Done():
			return model.Completion{}, ctx.Err()
		case <-msgCh:
			if comp, ready, err := checkCache(); ready || err != nil {
				return comp, err
			}
		case <-fallback.C:
			if comp, ready, err := checkCache(); ready || err != nil {
				return comp, err
			}
		}
	}
}

func (b *Bus) consumeReplies(ctx context.Context, group, lane string, process func(context.Context, protocol.InferenceReply) error) error {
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
			for _, rec := range records {
				var reply protocol.InferenceReply
				if err := json.Unmarshal(rec.Value, &reply); err != nil {
					return err
				}
				if reply.Lane != lane {
					continue
				}
				if err := process(bus.Extract(ctx, rec), reply); err != nil {
					return err
				}
			}
			if err := client.CommitRecords(ctx, records...); err != nil {
				return err
			}
		}
		client.AllowRebalance()
	}
	return ctx.Err()
}

// OnlineReplies caches incoming online replies in Redis and publishes wakeup signals.
func (b *Bus) OnlineReplies(ctx context.Context) error {
	return b.consumeReplies(ctx, "online-gateways", protocol.LaneOnline, func(ctx context.Context, r protocol.InferenceReply) error {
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
		_ = b.cache.Publish(ctx, "inference:notify:"+r.RequestID, "1").Err()
		return nil
	})
}

// EvalReplies delivers evaluation replies to workers with manual commit after PG durability.
func (b *Bus) EvalReplies(ctx context.Context, process func(context.Context, protocol.InferenceReply) error) error {
	return b.consumeReplies(ctx, "eval-workers", protocol.LaneEval, process)
}
