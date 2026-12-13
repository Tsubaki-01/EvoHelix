// trace-ingester consumes prod.traces batches from Kafka and appends them into ClickHouse.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/bus"
	"github.com/Tsubaki-01/EvoHelix/internal/collector"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
)

func insertBatch(ctx context.Context, ck *storage.ClickHouse, records []*kgo.Record) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	links := make([]trace.Link, 0, len(records))

	for _, rec := range records {
		var row map[string]json.RawMessage
		if err := json.Unmarshal(rec.Value, &row); err != nil {
			return err
		}
		tools := row["tools"]
		if len(tools) == 0 || string(tools) == "null" {
			tools = json.RawMessage("[]")
		}
		encodedTools, err := json.Marshal(string(tools))
		if err != nil {
			return err
		}
		row["tools"] = encodedTools
		switch string(row["loop_detected"]) {
		case "true":
			row["loop_detected"] = json.RawMessage("1")
		case "false":
			row["loop_detected"] = json.RawMessage("0")
		}
		if len(row["input_ref"]) == 0 || string(row["input_ref"]) == `""` {
			row["input_ref"] = json.RawMessage("null")
		}
		delete(row, "traceparent")
		if err := enc.Encode(row); err != nil {
			return err
		}
		if sc := trace.SpanContextFromContext(bus.Extract(ctx, rec)); sc.IsValid() {
			links = append(links, trace.Link{SpanContext: sc})
		}
	}

	ctx, span := otel.Tracer("trace-ingester").Start(ctx, "clickhouse.insert_traces", trace.WithLinks(links...))
	defer span.End()
	return ck.InsertJSONEachRow(ctx, "traces", &buf)
}

func run(ctx context.Context, brokers []string, ck *storage.ClickHouse) error {
	client, err := bus.Consumer(brokers, "trace-ingesters", []string{collector.TraceTopic})
	if err != nil {
		return err
	}
	defer client.CloseAllowingRebalance()

	for ctx.Err() == nil {
		fetches := client.PollRecords(ctx, 256)
		if ctx.Err() != nil {
			break
		}
		for _, fetchErr := range fetches.Errors() {
			slog.Warn("kafka.fetch", "topic", fetchErr.Topic, "partition", fetchErr.Partition, "error", fetchErr.Err)
		}
		records := fetches.Records()
		if len(records) > 0 {
			if err := insertBatch(ctx, ck, records); err != nil {
				return err
			}
			if err := client.CommitRecords(ctx, records...); err != nil {
				return err
			}
		}
		client.AllowRebalance()
	}
	return ctx.Err()
}

func main() {
	ctx, cancel := platform.Signal()
	defer cancel()

	brokers := platform.KafkaBrokers()
	ck := storage.NewClickHouse(storage.ClickHouseConfigFromEnv(), platform.Client(20*time.Second))

	for ctx.Err() == nil {
		if err := run(ctx, brokers, ck); err != nil && ctx.Err() == nil {
			slog.Error("trace.ingest", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}
