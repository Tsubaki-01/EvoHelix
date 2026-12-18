package collector

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type objectWriterFunc func(context.Context, string, io.Reader, int64) error

func (f objectWriterFunc) StreamPut(ctx context.Context, key string, body io.Reader, size int64) error {
	return f(ctx, key, body, size)
}

type sinkFunc func([]Record) []error

func (f sinkFunc) Write(_ context.Context, records []Record) []error { return f(records) }

func TestConcurrentOffloadAndHighPriorityIsolation(t *testing.T) {
	ctx := context.Background()
	payload := make([]byte, inlineLimit+1)
	for _, n := range []int{8, 16} {
		t.Run(fmt.Sprintf("batch-%d", n), func(t *testing.T) {
			var active, peak atomic.Int32
			c := &Collector{cfg: Options{Budget: 16 << 20}}
			c.objects = objectWriterFunc(func(ctx context.Context, _ string, body io.Reader, size int64) error {
				now := active.Add(1)
				defer active.Add(-1)
				for prev := peak.Load(); now > prev && !peak.CompareAndSwap(prev, now); prev = peak.Load() {
				}
				if read, err := io.Copy(io.Discard, body); err != nil || read != size {
					t.Errorf("uploaded %d of %d bytes: %v", read, size, err)
				}
				select {
				case <-time.After(150 * time.Millisecond):
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
			var delivered int
			c.sink = sinkFunc(func(records []Record) []error {
				for i, rec := range records {
					var e Event
					if err := json.Unmarshal(rec.Value, &e); err != nil || e.InputState != "object" || e.TraceID != fmt.Sprint(i) {
						t.Fatalf("slot %d: trace=%q state=%q err=%v", i, e.TraceID, e.InputState, err)
					}
				}
				delivered += len(records)
				return nil
			})
			batch := make([]*Capture, n)
			for i := range batch {
				x := c.Begin(ctx).(*Capture)
				x.Field("input", payload)
				x.event = Event{TraceID: fmt.Sprint(i), EventID: fmt.Sprint(i)}
				batch[i] = x
			}
			start := time.Now()
			c.flushBatch(ctx, batch, &c.normal)
			elapsed := time.Since(start)
			t.Logf("uploads=%d/%d elapsed=%s peak=%d charged=%d", delivered, n, elapsed, peak.Load(), c.used.Load())
			if (n == 8 && elapsed >= 450*time.Millisecond) || peak.Load() != 8 || delivered != n || c.used.Load() != 0 {
				t.Fatal("unexpected offload concurrency, delivery or memory balance")
			}
		})
	}

	t.Run("isolated-lanes", func(t *testing.T) {
		const normal, high = 24, 16
		started, unblock := make(chan struct{}, normal), make(chan struct{})
		objects := objectWriterFunc(func(ctx context.Context, _ string, _ io.Reader, _ int64) error {
			started <- struct{}{}
			select {
			case <-unblock:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		delivered := make(chan string, normal+high)
		c := New(sinkFunc(func(records []Record) []error {
			for _, rec := range records {
				delivered <- string(rec.Key)
			}
			return nil
		}), nil, objects, Options{})
		limit, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		defer func() {
			close(unblock)
			if err := c.Close(limit); err != nil {
				t.Error(err)
			}
			if len(delivered) != normal || c.used.Load() != 0 {
				t.Errorf("normal_drained=%d/%d charged=%d", len(delivered), normal, c.used.Load())
			}
		}()
		for i := range normal {
			x := c.Begin(ctx)
			x.Field("input", payload)
			x.Finish(Event{TraceID: fmt.Sprintf("normal-%d", i)})
		}
		select {
		case <-started:
		case <-limit.Done():
			t.Fatal("normal offload did not start")
		}
		start := time.Now()
		for i := range high {
			c.Begin(ctx).Finish(Event{TraceID: fmt.Sprintf("high-%d", i), ErrorType: "anomaly"})
		}
		for i := range high {
			select {
			case got := <-delivered:
				if got != fmt.Sprintf("high-%d", i) {
					t.Fatalf("unexpected key %q", got)
				}
			case <-limit.Done():
				t.Fatalf("high lane blocked by normal uploads after %d/%d", i, high)
			}
		}
		t.Logf("high=%d/%d before normal release elapsed=%s", high, high, time.Since(start))
	})
}

func TestOffloadMixedBatchAccounting(t *testing.T) {
	ctx := context.Background()
	var keys []string
	c := &Collector{
		cfg:     Options{Budget: 128 << 10},
		objects: objectWriterFunc(func(context.Context, string, io.Reader, int64) error { return nil }),
		sink: sinkFunc(func(records []Record) []error {
			for _, rec := range records {
				keys = append(keys, string(rec.Key))
			}
			return nil
		}),
	}
	batch := make([]*Capture, 4)
	for i := range batch {
		batch[i] = c.Begin(ctx).(*Capture)
		batch[i].event.TraceID = fmt.Sprint(i)
	}
	batch[0].Field("input", make([]byte, inlineLimit+1))
	batch[1].event.SessionID = strings.Repeat("x", 128<<10)
	batch[2].event.OccurredAt = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC) // JSON encoding fails.
	c.flushBatch(ctx, batch, &c.normal)
	budget, invalid := c.normal.budgetDrops.Load(), c.normal.invalidDrops.Load()
	t.Logf("delivered=%v budget_drops=%d invalid_drops=%d charged=%d", keys, budget, invalid, c.used.Load())
	if !slices.Equal(keys, []string{"0", "3"}) || budget != 1 || invalid != 1 || c.used.Load() != 0 {
		t.Fatal("incorrect mixed-batch accounting")
	}
}

func TestWALSegmentMetadata(t *testing.T) {
	for _, name := range []string{"1-2-1.wal", "1-1--1.wal"} {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := OpenWAL(dir, 1024, 0); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
	dir := t.TempDir()
	for _, name := range []string{"9-0-1.wal", "10-1-1.wal"} {
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	w, err := OpenWAL(dir, 1024, 0)
	if err != nil {
		t.Fatal(err)
	}
	if w.sequence != 10 {
		t.Fatal(w.sequence)
	}
}

func TestWALCorruptSegmentQuarantine(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenWAL(dir, 1<<20, 0)
	if err != nil {
		t.Fatal(err)
	}
	appendSegment := func(key string, high bool) {
		t.Helper()
		if dropped, err := w.Append([]Record{{Key: []byte(key), Value: []byte("value")}}, high); err != nil || dropped != 0 {
			t.Fatalf("append %s: dropped=%d err=%v", key, dropped, err)
		}
	}
	for _, key := range []string{"high1", "high2", "high3"} {
		appendSegment(key, true)
	}
	head := w.high.Front().Value.(segmentMeta)
	if err := os.Truncate(filepath.Join(dir, head.name), head.size-1); err != nil {
		t.Fatal(err)
	}
	var got []string
	sink := sinkFunc(func(records []Record) []error {
		for _, r := range records {
			got = append(got, string(r.Key))
		}
		return nil
	})
	if err := w.Replay(context.Background(), sink); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []string{"high2", "high3"}) || w.Stats().Bytes != 0 || w.Stats().Replayed != 2 {
		t.Fatalf("replayed=%v stats=%+v", got, w.Stats())
	}
	if _, err := os.Stat(filepath.Join(dir, "quarantine", head.name)); err != nil {
		t.Fatal(err)
	}
	reg := prometheus.NewRegistry()
	(&Collector{wal: w}).RegisterMetrics(reg)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var corrupt float64
	for _, family := range families {
		if family.GetName() == "evohelix_collector_wal_corrupt_total" {
			corrupt = family.Metric[0].GetCounter().GetValue()
		}
	}
	if corrupt != 1 || w.Stats().Corrupt != 1 {
		t.Fatalf("corrupt counter=%g", corrupt)
	}
	t.Logf("quarantined=%g healthy_replayed=%d/2 (100%%) bytes=%d", corrupt, len(got), w.Stats().Bytes)

	appendSegment("normal", false)
	before := w.Stats()
	// A sink can itself return an EOF error. Only local frame reads imply corruption.
	err = w.Replay(context.Background(), sinkFunc(func([]Record) []error { return []error{io.ErrUnexpectedEOF} }))
	if !errors.Is(err, io.ErrUnexpectedEOF) || w.Stats() != before || w.normalBytes != before.Bytes {
		t.Fatalf("transient error=%v stats=%+v", err, w.Stats())
	}
	if err := w.Replay(context.Background(), sink); err != nil || len(got) != 3 || got[2] != "normal" || w.normalBytes != 0 {
		t.Fatalf("retry err=%v got=%v stats=%+v", err, got, w.Stats())
	}
	t.Logf("transient_kept=true retry=1/1 normal_bytes=%d", w.normalBytes)
}

func TestWALStructuralCorruption(t *testing.T) {
	for _, kind := range []string{"partial-header", "missing-frame", "oversize", "missing-payload"} {
		t.Run(kind, func(t *testing.T) {
			w, err := OpenWAL(t.TempDir(), 1<<20, 0)
			if err != nil {
				t.Fatal(err)
			}
			r := Record{Value: []byte("a")}
			records := []Record{r}
			if kind == "missing-frame" {
				records = append(records, r)
			}
			if _, err := w.Append(records, false); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(w.dir, w.normal.Front().Value.(segmentMeta).name)
			switch kind {
			case "partial-header":
				err = os.Truncate(path, 5)
			case "missing-frame":
				err = os.Truncate(path, frameSize(r))
			case "oversize":
				var header [walHeaderBytes]byte
				binary.BigEndian.PutUint32(header[8:], maxRecordBytes+1)
				err = os.WriteFile(path, append(header[:], make([]byte, maxRecordBytes+1)...), 0600)
			case "missing-payload":
				err = os.Truncate(path, walHeaderBytes)
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := w.Replay(context.Background(), discardSink{}); err != nil {
				t.Fatal(err)
			}
			if w.normalBytes != 0 || w.Stats().Bytes != 0 || w.Stats().Replayed != 0 || w.Stats().Corrupt != 1 {
				t.Fatalf("stats=%+v", w.Stats())
			}
			if _, err := os.Stat(filepath.Join(w.dir, "quarantine", filepath.Base(path))); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestOutputOffload(t *testing.T) {
	c := &Collector{cfg: Options{Budget: 16 << 20}}
	c.objects = objectWriterFunc(func(_ context.Context, key string, r io.Reader, _ int64) error {
		b, err := io.ReadAll(r)
		if key != "bodies/id/output" || string(b) != "ab" {
			t.Error(key, string(b))
		}
		return err
	})
	x := c.Begin(context.Background()).(*Capture)
	x.event.EventID = "id"
	x.Field("output", []byte("a"))
	x.Field("output", []byte("b"))
	if _, err := x.materializeAndEncode(context.Background()); err != nil || x.event.Output != "ab" || x.event.OutputState != "inline" {
		t.Fatal(x.event, err)
	}
	x.offloadExcessInline(context.Background())
	if x.event.Output != "" || x.event.OutputState != "object" || x.event.OutputRef != "bodies/id/output" {
		t.Fatal(x.event)
	}
}
