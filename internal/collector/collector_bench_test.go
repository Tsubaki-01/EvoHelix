package collector

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"
)

type discardSink struct{}

func (discardSink) Write(context.Context, []Record) []error { return nil }

func benchmarkEvent() Event {
	return Event{EventID: "event", TraceID: "trace", EventType: "request_finished", Status: "ok", OccurredAt: time.Unix(1, 0).UTC()}
}

// Drain synchronously per parallel worker so every iteration includes encoding
// and sink delivery, without measuring queue overflow or unfinished background work.
func BenchmarkCollectorOptimized(b *testing.B) {
	payload := bytes.Repeat([]byte("x"), 4<<10)
	event := benchmarkEvent()
	ctx := context.Background()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		c := &Collector{cfg: Options{Budget: 256 << 20, Slow: time.Second}, sink: discardSink{}, normal: lane{ring: newRingBuffer(1), notify: make(chan struct{}, 1)}}
		for pb.Next() {
			span := c.Begin(ctx)
			span.Field("input", payload)
			span.Finish(event)
			c.flushBatch(ctx, []*Capture{c.normal.ring.Pop()}, &c.normal)
		}
	})
}

func BenchmarkCollectorNaive(b *testing.B) {
	payload := bytes.Repeat([]byte("x"), 4<<10)
	event := benchmarkEvent()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			data := make([]byte, len(payload))
			copy(data, payload)
			e := event
			e.Input, e.InputState, e.OriginalLength = string(data), "inline", int64(len(data))
			raw, err := json.Marshal(&e)
			if err != nil {
				b.Error(err)
				return
			}
			discardSink{}.Write(context.Background(), []Record{{Key: []byte(e.TraceID), Value: raw}})
		}
	})
}

func benchmarkWAL(b *testing.B, replay bool) {
	records := make([]Record, 64)
	var size int64
	for i := range records {
		records[i] = Record{Key: []byte("trace"), Value: bytes.Repeat([]byte("x"), 4<<10)}
		size += frameSize(records[i])
	}
	wal, err := OpenWAL(b.TempDir(), 4<<20, 0)
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(size)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if replay {
			b.StopTimer()
		}
		dropped, err := wal.Append(records, false)
		if err != nil || dropped != 0 {
			b.Fatalf("append: dropped=%d err=%v", dropped, err)
		}
		if replay {
			b.StartTimer()
		} else {
			b.StopTimer()
		}
		if err := wal.Replay(context.Background(), discardSink{}); err != nil {
			b.Fatal(err)
		}
		if !replay {
			b.StartTimer()
		}
	}
}
func BenchmarkWALAppend(b *testing.B) { benchmarkWAL(b, false) }
func BenchmarkWALReplay(b *testing.B) { benchmarkWAL(b, true) }
