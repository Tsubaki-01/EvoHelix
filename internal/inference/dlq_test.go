package inference

import (
	"bytes"
	"context"

	"errors"
	"fmt"
	"strconv"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
)

type testProducer func(*kgo.Record) error

func (p testProducer) ProduceSync(_ context.Context, records ...*kgo.Record) kgo.ProduceResults {
	r := records[0]
	return kgo.ProduceResults{{Record: r, Err: p(r)}}
}

func (testProducer) Close() {}

func testBus(t *testing.T, cache *redis.Client, produce testProducer) *Bus {
	t.Helper()
	models, err := model.NewRegistry([]model.Spec{{ID: "test", Provider: "test", BaseURL: "http://test", RPM: 100, TPM: 10000}})
	if err != nil {
		t.Fatal(err)
	}
	b := newBus([]string{"localhost:9092"}, produce, cache, models)
	t.Cleanup(b.Close)
	return b
}

func TestPoisonPillDLQ(t *testing.T) {
	ctx, stop := context.WithCancelCause(context.Background())
	defer stop(nil)
	var dlq []*kgo.Record
	b := testBus(t, nil, func(r *kgo.Record) error {
		dlq = append(dlq, r)
		return nil
	})
	reg := prometheus.NewRegistry()
	NewConsumer(b, b.models, DefaultSlotConfig()).RegisterMetrics(reg)
	reader, err := openLane(ctx, b, "test", onlineLane)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.client.CloseAllowingRebalance()
	p := &partitionState{ctx: ctx, permits: make(chan struct{}, 10)}
	out := make(chan *workItem, 10)
	revoked, cancel := context.WithCancel(ctx)
	cancel()
	if err := reader.enqueue(ctx, stop, &partitionState{ctx: revoked}, &kgo.Record{Value: []byte("{")}, out); err != nil || len(dlq) != 0 {
		t.Fatalf("revoked partition published to DLQ: %v %v", dlq, err)
	}
	const replyGroup = "inference-sync-replies"
	for _, topic := range []string{onlineTopic, syncRepliesTopic, evalRepliesTopic} {
		dlq = nil
		var records []*kgo.Record
		for i := 0; i < 20; i++ {
			value := []byte(fmt.Sprintf(`{"lane":"online","reply_target":"proxy","model_id":"test","request_id":"%d"}`, i))
			if i%2 == 1 {
				value = []byte(fmt.Sprintf("{bad-%d", i))
			}
			records = append(records, &kgo.Record{Topic: topic, Partition: 2, Offset: int64(i), Key: []byte(strconv.Itoa(i)), Value: value})
		}
		group := reader.group
		var delivered []string
		var next int64
		if topic == onlineTopic {
			for _, rec := range records {
				if err := reader.enqueue(ctx, stop, p, rec, out); err != nil {
					t.Fatal(err)
				}
			}
			if len(out) != 10 {
				t.Fatalf("healthy requests=%d", len(out))
			}
			var pending []*workItem
			for len(out) > 0 {
				item := <-out
				delivered = append(delivered, item.request.RequestID)
				pending = append(pending, item)
			}
			for i := len(pending) - 1; i > 0; i-- {
				pending[i].ack(nil)
			}
			if len(reader.client.MarkedOffsets()) != 0 {
				t.Fatal("committed past an unacknowledged head")
			}
			pending[0].ack(nil)
			next = reader.client.MarkedOffsets()[topic][2].Offset
		} else {
			group = replyGroup
			if topic == evalRepliesTopic {
				group = "eval-workers"
			}
			err := b.consumeReplyBatch(ctx, group, records, func(_ context.Context, reply protocol.InferenceReply) error {
				delivered = append(delivered, reply.RequestID)
				return nil
			}, func(_ context.Context, batch ...*kgo.Record) error {
				if len(batch) != len(records) {
					t.Fatalf("committed %d records", len(batch))
				}
				next = batch[len(batch)-1].Offset + 1
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		if len(dlq) != 10 || len(delivered) != 10 || next != 20 {
			t.Fatalf("%s dlq=%d healthy=%d next=%d", topic, len(dlq), len(delivered), next)
		}
		for i, rec := range dlq {
			src := records[2*i+1]
			headers := map[string]string{}
			for _, h := range rec.Headers {
				headers[h.Key] = string(h.Value)
			}
			if rec.Topic != "llm.dlq" || !bytes.Equal(rec.Key, src.Key) || !bytes.Equal(rec.Value, src.Value) ||
				headers["dlq_source_topic"] != topic || headers["dlq_source_partition"] != "2" || headers["dlq_source_offset"] != strconv.FormatInt(src.Offset, 10) ||
				headers["dlq_consumer_group"] != group || headers["dlq_error"] == "" || delivered[i] != strconv.Itoa(2*i) {
				t.Fatalf("index %d: DLQ=%+v healthy=%v", i, rec, delivered)
			}
		}
		t.Logf("%s group=%s DLQ=%d/10 healthy=%d/10 next_offset=%d", topic, group, len(dlq), len(delivered), next)
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]float64{}
	for _, f := range families {
		if f.GetName() != "inference_poison_pill_total" {
			continue
		}
		for _, m := range f.Metric {
			labels := map[string]string{}
			for _, l := range m.Label {
				labels[l.GetName()] = l.GetValue()
			}
			counts[labels["topic"]+"/"+labels["group"]] = m.GetCounter().GetValue()
		}
	}
	if counts[onlineTopic+"/"+reader.group] != 10 || counts[syncRepliesTopic+"/"+replyGroup] != 10 || counts[evalRepliesTopic+"/eval-workers"] != 10 {
		t.Fatal(counts)
	}
	t.Logf("inference_poison_pill_total=%v", counts)

	failure := errors.New("DLQ unavailable")
	b.writer = testProducer(func(*kgo.Record) error { return failure })
	bad := &kgo.Record{Topic: onlineTopic, Partition: 2, Offset: 20, Value: []byte("{")}
	if err := reader.enqueue(ctx, stop, p, bad, out); !errors.Is(err, failure) || reader.client.MarkedOffsets()[onlineTopic][2].Offset != 20 {
		t.Fatalf("failed DLQ publish advanced request offset or lost error: %v", err)
	}
	bad.Topic = syncRepliesTopic
	if err := b.consumeReplyBatch(ctx, replyGroup, []*kgo.Record{bad}, nil, func(context.Context, ...*kgo.Record) error {
		t.Fatal("committed reply after failed DLQ publish")
		return nil
	}); !errors.Is(err, failure) {
		t.Fatal(err)
	}
}
