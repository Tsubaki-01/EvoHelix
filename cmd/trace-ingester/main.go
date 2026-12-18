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

type traceRow struct {
	collector.Event
	Tools        string  `json:"tools"`
	LoopDetected uint8   `json:"loop_detected"`
	OutputRef    *string `json:"output_ref"`
	InputRef     *string `json:"input_ref"`
}

func insertBatch(ctx context.Context, ck *storage.ClickHouse, records []*kgo.Record) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	links := make([]trace.Link, 0, len(records))

	for _, rec := range records {
		var ev collector.Event
		if err := json.Unmarshal(rec.Value, &ev); err != nil {
			slog.Warn("trace.malformed", "partition", rec.Partition, "offset", rec.Offset, "error", err)
			continue
		}
		if ev.Stage < 0 || ev.Stage > 255 {
			slog.Warn("trace.invalid_stage", "partition", rec.Partition, "offset", rec.Offset, "stage", ev.Stage)
			continue
		}
		row := traceRow{Event: ev, Tools: "[]"}
		if len(ev.Tools) > 0 {
			tools, err := json.Marshal(ev.Tools)
			if err != nil {
				return err
			}
			row.Tools = string(tools)
		}
		if ev.LoopDetected {
			row.LoopDetected = 1
		}
		if ev.OutputRef != "" {
			row.OutputRef = &ev.OutputRef
		}
		if ev.InputRef != "" {
			row.InputRef = &ev.InputRef
		}
		if err := enc.Encode(row); err != nil {
			return err
		}
		if sc := trace.SpanContextFromContext(bus.Extract(ctx, rec)); sc.IsValid() {
			links = append(links, trace.Link{SpanContext: sc})
		}
	}

	if buf.Len() == 0 {
		return nil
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
