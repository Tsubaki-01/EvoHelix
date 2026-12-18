package collector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kerr"
	"go.opentelemetry.io/otel/propagation"
)

var (
	errBudget = errors.New("collector memory budget exhausted")

	blockPool = sync.Pool{
		New: func() any { return new([blockSize]byte) },
	}
	capturePool = sync.Pool{
		New: func() any { return &Capture{fields: make(map[string]*field, 4)} },
	}
	encodeBufPool = sync.Pool{
		New: func() any { return bytes.NewBuffer(make([]byte, 0, 4096)) },
	}
)

type field struct {
	chunks    []*[blockSize]byte
	length    int64
	truncated bool
}

// Capture buffers bounded payload chunks for one in-flight request before
// tail-sampling decides whether to retain or discard it.
type Capture struct {
	collector   *Collector
	traceparent string
	fields      map[string]*field
	event       Event
	high        bool
	charged     int64
}

// Begin acquires a pooled Capture and binds the active W3C traceparent.
func (c *Collector) Begin(ctx context.Context) SpanCapture {
	cap := capturePool.Get().(*Capture)
	cap.collector = c
	cap.high = false
	cap.event = Event{}
	cap.charged = 0
	if c.reserve(metadataCharge, false) {
		cap.charged = metadataCharge
	}

	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	cap.traceparent = carrier.Get("traceparent")
	return cap
}

func (x *Capture) discardChunks(f *field) {
	if len(f.chunks) == 0 {
		return
	}
	for _, chunk := range f.chunks {
		blockPool.Put(chunk)
	}
	freed := int64(len(f.chunks)) * blockSize
	x.collector.used.Add(-freed)
	x.charged -= freed
	f.chunks = nil
}

// Field appends a chunk for "input" or "tool.<index>" under the byte budget.
func (x *Capture) Field(name string, data []byte) {
	f := x.fields[name]
	if f == nil {
		f = &field{}
		x.fields[name] = f
	}
	offset := int(f.length % blockSize)
	f.length += int64(len(data))
	if f.truncated || len(data) == 0 {
		return
	}

	for len(data) > 0 {
		if offset == 0 {
			if x.charged == 0 || !x.collector.reserve(blockSize, false) {
				x.discardChunks(f)
				f.truncated = true
				return
			}
			x.charged += blockSize
			f.chunks = append(f.chunks, blockPool.Get().(*[blockSize]byte))
		}
		n := copy(f.chunks[len(f.chunks)-1][offset:], data)
		offset = (offset + n) % blockSize
		data = data[n:]
	}
}

// sampleRate computes the normal-traffic retention probability from memory fill ratio:
// <=60%: 100%, 60%..70%: linear to 20%, 70%..90%: linear to 0%, >=90%: 0%.
func sampleRate(fill float64) float64 {
	switch {
	case fill <= 0.6:
		return 1.0
	case fill <= 0.7:
		return 1.0 - (fill-0.6)*8.0
	case fill < 0.9:
		return 0.2 - (fill - 0.7)
	default:
		return 0.0
	}
}

func (x *Capture) release() {
	c := x.collector
	for _, f := range x.fields {
		x.discardChunks(f)
	}
	clear(x.fields) // Preserve underlying map buckets across pool reuse.
	c.used.Add(-x.charged)
	x.collector = nil
	x.traceparent = ""
	x.event = Event{}
	x.high = false
	x.charged = 0
	capturePool.Put(x)
}

func isHighPriority(e Event, slowThreshold time.Duration) bool {
	if e.EventType == "feedback" || e.ErrorType != "" || e.LatencyMS >= slowThreshold.Milliseconds() {
		return true
	}
	switch e.Status {
	case "", "ok", "success", "succeeded", "completed":
	default:
		return true
	}
	for _, tool := range e.Tools {
		if tool.ErrorType != "" {
			return true
		}
	}
	return false
}

// Finish performs tail sampling at request completion and enqueues retained events.
func (x *Capture) Finish(e Event) {
	c := x.collector
	high := isHighPriority(e, c.cfg.Slow)
	if !high {
		fill := float64(c.used.Load()) / float64(c.cfg.Budget)
		hash := float64(crc32.ChecksumIEEE([]byte(e.TraceID))) / (1 << 32)
		if hash >= sampleRate(fill) {
			c.sampledOut.Add(1)
			x.release()
			return
		}
	}

	if x.charged == 0 {
		if !c.reserve(metadataCharge, high) {
			c.lane(high).budgetDrops.Add(1)
			x.release()
			return
		}
		x.charged = metadataCharge
	}

	if e.EventID == "" {
		e.EventID = uuid.NewString()
	}
	if e.OccurredAt.IsZero() {
		e.OccurredAt = time.Now().UTC()
	}
	if e.EventType == "" {
		e.EventType = "request_finished"
	}
	e.Traceparent = x.traceparent
	x.event = e
	x.high = high
	c.submit(x)
}

func (x *Capture) uploadChunks(ctx context.Context, key string, f *field) bool {
	if x.collector.objects == nil {
		return false
	}
	parts := make([]io.Reader, 0, len(f.chunks))
	for i, chunk := range f.chunks {
		n := min(int64(blockSize), f.length-int64(i)*blockSize)
		parts = append(parts, bytes.NewReader(chunk[:n]))
	}
	return x.collector.objects.StreamPut(ctx, key, io.MultiReader(parts...), f.length) == nil
}

func (x *Capture) uploadString(ctx context.Context, key, body string) bool {
	if x.collector.objects == nil {
		return false
	}
	return x.collector.objects.StreamPut(ctx, key, strings.NewReader(body), int64(len(body))) == nil
}

func (x *Capture) materializeAndEncode(ctx context.Context) (Record, error) {
	c := x.collector
	for name, f := range x.fields {
		var state, body, ref string
		switch {
		case f.truncated:
			state = "truncated"
		case f.length > inlineLimit:
			key := "bodies/" + x.event.EventID + "/" + name
			if x.uploadChunks(ctx, key, f) {
				state, ref = "object", key
			} else {
				state = "truncated"
			}
		case c.reserve(f.length, x.high):
			x.charged += f.length
			var sb strings.Builder
			sb.Grow(int(f.length))
			for i, chunk := range f.chunks {
				n := min(int64(blockSize), f.length-int64(i)*blockSize)
				sb.Write(chunk[:n])
			}
			state, body = "inline", sb.String()
		default:
			state = "truncated"
		}
		x.discardChunks(f)
		x.assignField(name, body, ref, state, f.length)
	}

	encoded, err := marshalPooled(&x.event)
	if err != nil {
		return Record{}, err
	}

	// If many inline fields combine to exceed Kafka's record ceiling, shed later
	// inline bodies to object storage and re-encode once.
	if len(encoded)+len(x.event.TraceID)+len(x.event.Traceparent) > maxRecordBytes {
		x.offloadExcessInline(ctx)
		encoded, err = marshalPooled(&x.event)
		if err != nil {
			return Record{}, err
		}
	}

	totalBytes := len(encoded) + len(x.event.TraceID) + len(x.event.Traceparent)
	if totalBytes > maxRecordBytes {
		return Record{}, kerr.MessageTooLarge
	}

	charge := int64(totalBytes) + metadataCharge
	if !c.reserve(charge, x.high) {
		return Record{}, errBudget
	}

	rec := Record{
		Key:         []byte(x.event.TraceID),
		Traceparent: []byte(x.event.Traceparent),
		Value:       encoded,
	}
	// Reconcile reserved charge to exact slice capacity so release is always symmetric.
	c.used.Add(rec.charge() - charge)
	return rec, nil
}

func (x *Capture) assignField(name, body, ref, state string, length int64) {
	if name == "input" {
		x.event.Input = body
		x.event.InputRef = ref
		x.event.InputState = state
		x.event.OriginalLength = length
		return
	}
	if name == "output" {
		x.event.Output, x.event.OutputRef, x.event.OutputState = body, ref, state
		return
	}
	if idxStr, ok := strings.CutPrefix(name, "tool."); ok {
		if idx, err := strconv.Atoi(idxStr); err == nil && idx >= 0 && idx < len(x.event.Tools) {
			t := &x.event.Tools[idx]
			t.Body = body
			t.BodyRef = ref
			t.BodyState = state
			t.OriginalLength = length
		}
	}
}

func (x *Capture) offloadExcessInline(ctx context.Context) {
	offload := func(name string, body, ref, state *string) {
		if *state != "inline" || *body == "" {
			return
		}
		key := "bodies/" + x.event.EventID + "/" + name
		if x.uploadString(ctx, key, *body) {
			*ref, *state = key, "object"
		} else {
			*state = "truncated"
		}
		*body = ""
	}
	for i := len(x.event.Tools) - 1; i >= 0; i-- {
		t := &x.event.Tools[i]
		offload("tool."+strconv.Itoa(i), &t.Body, &t.BodyRef, &t.BodyState)
	}
	ev := &x.event
	offload("output", &ev.Output, &ev.OutputRef, &ev.OutputState)
	offload("input", &ev.Input, &ev.InputRef, &ev.InputState)
}

func marshalPooled(v any) ([]byte, error) {
	buf := encodeBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer func() {
		if buf.Cap() <= 128<<10 {
			encodeBufPool.Put(buf)
		}
	}()
	enc := json.NewEncoder(buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	raw := bytes.TrimSuffix(buf.Bytes(), []byte{'\n'})
	out := make([]byte, len(raw))
	copy(out, raw)
	return out, nil
}
