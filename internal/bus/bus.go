// Package bus provides shared Kafka client constructors and W3C TraceContext propagation.
package bus

import (
	"context"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/propagation"
)

// Producer opens a Kafka producer configured with acks=all by default.
func Producer(brokers []string, opts ...kgo.Opt) (*kgo.Client, error) {
	defaults := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	}
	return kgo.NewClient(append(defaults, opts...)...)
}

// Consumer opens a manual-commit Kafka consumer group starting from the earliest offset.
func Consumer(brokers []string, group string, topics []string, opts ...kgo.Opt) (*kgo.Client, error) {
	defaults := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topics...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.FetchMaxWait(50 * time.Millisecond),
		kgo.FetchMaxBytes(2 << 20),
	}
	return kgo.NewClient(append(defaults, opts...)...)
}

// Inject writes W3C trace headers from ctx into record, updating existing keys in place.
func Inject(ctx context.Context, record *kgo.Record) {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	for key, value := range carrier {
		updated := false
		for i := range record.Headers {
			if record.Headers[i].Key == key {
				record.Headers[i].Value = []byte(value)
				updated = true
				break
			}
		}
		if !updated {
			record.Headers = append(record.Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
		}
	}
}

// Extract reconstructs the W3C trace context carried by record headers.
func Extract(ctx context.Context, record *kgo.Record) context.Context {
	carrier := make(propagation.MapCarrier, len(record.Headers))
	for _, header := range record.Headers {
		carrier[header.Key] = string(header.Value)
	}
	return propagation.TraceContext{}.Extract(ctx, carrier)
}
