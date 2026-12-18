package inference

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/twmb/franz-go/pkg/kgo"
)

type delayedQuota struct {
	first        chan time.Time
	large, small int
}

func (q *delayedQuota) Reserve(_ context.Context, _, _ string, _ model.Limits, cost int) (time.Duration, error) {
	if cost < 512 {
		q.small++
		return 0, nil
	}
	q.large++
	if q.large == 1 {
		q.first <- time.Now()
		return 200 * time.Millisecond, nil
	}
	return 0, nil
}

type instantModel struct{}

func (instantModel) RoundTrip(*http.Request) (*http.Response, error) {
	body := strings.NewReader(`{"choices":[{"message":{"content":"ok"}}]}`)
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(body)}, nil
}

func TestNonBlockingLaneQuotaBackoff(t *testing.T) {
	b := testBus(t, nil, func(rec *kgo.Record) error {
		var reply protocol.InferenceReply
		if err := json.Unmarshal(rec.Value, &reply); err != nil {
			return err
		}
		if reply.Output != "ok" {
			return fmt.Errorf("unexpected reply: %s", rec.Value)
		}
		return nil
	})
	spec, _ := b.models.Get("test")
	q := &delayedQuota{first: make(chan time.Time, 1)}
	c := NewConsumer(b, b.models, DefaultSlotConfig())
	c.limiter = q
	c.httpClient.Transport = instantModel{}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	queues := [2]chan *workItem{make(chan *workItem, 1), make(chan *workItem, 1)}
	type completion struct {
		lane int
		at   time.Time
		err  error
	}
	done := make(chan completion, 2)
	submit := func(lane, tokens int) {
		req := protocol.InferenceRequest{Lane: laneNames[lane], ModelID: spec.ID, Input: model.Request{Model: spec.ID, MaxTokens: tokens}, Deadline: time.Now().UTC().Add(time.Second)}
		queues[lane] <- &workItem{request: req, queued: time.Now(), ctx: ctx, ack: func(err error) { done <- completion{lane, time.Now(), err} }}
	}
	stopped := make(chan error, 1)
	go func() { stopped <- c.scheduleModel(ctx, spec, queues, cancel) }()
	submit(evalLane, 1024)
	var start time.Time
	select {
	case start = <-q.first:
	case <-ctx.Done():
		t.Fatal("eval never requested quota")
	}
	submit(onlineLane, 32)
	var elapsed [2]time.Duration
	for range 2 {
		select {
		case result := <-done:
			if result.err != nil {
				t.Fatal(result.err)
			}
			elapsed[result.lane] = result.at.Sub(start)
		case <-ctx.Done():
			t.Fatal("scheduler stalled", elapsed)
		}
	}
	cancel()
	if err := <-stopped; err != context.Canceled {
		t.Fatal(err)
	}
	wait := c.stats[spec.ID].waitMS[evalLane].Load()
	t.Logf("online=%s eval=%s backoff=200ms quota_wait=%dms reserves(online/eval)=%d/%d", elapsed[onlineLane], elapsed[evalLane], wait, q.small, q.large)
	if elapsed[onlineLane] >= 50*time.Millisecond || elapsed[evalLane] < 200*time.Millisecond || wait < 200 || q.small != 1 || q.large != 2 {
		t.Fatal("expected immediate online completion and exactly one eval retry after backoff")
	}
}

func TestQuotaRejection(t *testing.T) {
	replies := make(chan protocol.InferenceReply, 2)
	b := testBus(t, nil, func(rec *kgo.Record) error {
		var reply protocol.InferenceReply
		if err := json.Unmarshal(rec.Value, &reply); err != nil {
			return err
		}
		replies <- reply
		return nil
	})
	q := &delayedQuota{first: make(chan time.Time, 1)}
	c := NewConsumer(b, b.models, DefaultSlotConfig())
	c.limiter = q
	spec, _ := b.models.Get("test")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	queues := [2]chan *workItem{make(chan *workItem, 2), make(chan *workItem, 1)}
	acked := make(chan error, 2)
	for _, tokens := range []int{1024, -1} {
		req := protocol.InferenceRequest{Input: model.Request{MaxTokens: tokens}, Deadline: time.Now().UTC().Add(150 * time.Millisecond)}
		queues[0] <- &workItem{ctx: ctx, request: req, ack: func(err error) { acked <- err }}
	}
	stopped := make(chan error, 1)
	start := time.Now()
	go func() { stopped <- c.scheduleModel(ctx, spec, queues, cancel) }()
	errorsSeen := map[string]bool{}
	for range 2 {
		select {
		case err := <-acked:
			if err != nil {
				t.Fatal(err)
			}
			errorsSeen[(<-replies).Error] = true
		case <-ctx.Done():
			t.Fatal("rejections stalled")
		}
	}
	cancel()
	<-stopped
	if !errorsSeen["model request deadline exceeded"] || !errorsSeen["invalid max_tokens"] || q.small != 0 || q.large != 1 || time.Since(start) >= 100*time.Millisecond {
		t.Fatalf("rejections=%v reserves=%d/%d elapsed=%s", errorsSeen, q.small, q.large, time.Since(start))
	}
}

func TestUpstreamBackoff(t *testing.T) {
	stats := &modelStats{}
	e := &model.HTTPError{Status: 503}
	for attempt := 1; attempt <= 5; attempt++ {
		base := 100 * time.Millisecond << (attempt - 1)
		retry, d := classifyRetry(e, stats, onlineLane, attempt)
		if !retry || d < base || d >= base+base/4 {
			t.Fatalf("attempt %d: %v %v", attempt, retry, d)
		}
	}
	e.RetryAfter = time.Minute
	if _, d := classifyRetry(e, stats, onlineLane, 1); d != time.Minute {
		t.Fatal(d)
	}
	if retry, _ := classifyRetry(e, stats, onlineLane, 6); retry {
		t.Fatal("retry limit exceeded")
	}
}

func TestReplyPartitions(t *testing.T) {
	for _, tc := range []struct {
		syncCount, evalCount string
		syncN, evalN         int32
	}{{"", "", 2, 2}, {"3", "5", 3, 5}} {
		t.Setenv("REPLY_SYNC_PARTITIONS", tc.syncCount)
		t.Setenv("REPLY_EVAL_PARTITIONS", tc.evalCount)
		b, err := Open([]string{"localhost:9092"}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(b.Close)
		for _, key := range []string{"a", "b", "c", "d"} {
			if b.replyPartition("gw", key) != hashPartition(key, tc.syncN) || b.replyPartition("", key) != tc.syncN+hashPartition(key, tc.evalN) {
				t.Fatal(tc, key)
			}
		}
	}
}

func TestInvalidReplyPartitions(t *testing.T) {
	for _, name := range []string{"REPLY_SYNC_PARTITIONS", "REPLY_EVAL_PARTITIONS"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, "0")
			if b, err := Open([]string{"localhost:9092"}, nil, nil); err == nil {
				b.Close()
				t.Fatal("accepted zero partitions")
			}
		})
	}
}
