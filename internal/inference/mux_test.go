package inference

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Fake RESP server with a real go-redis client and one net.Pipe per connection.
type muxRedis struct {
	values     sync.Map
	misses     chan string
	subs       atomic.Int32
	mu         sync.Mutex
	hashes     map[string]map[string]int64
	channel    string
	sub        net.Conn
	closed     chan struct{}
	subscribed chan string
	published  chan [2]string
}

func newMuxRedis(t *testing.T) (*muxRedis, *redis.Client) {
	t.Helper()
	s := &muxRedis{
		hashes:     make(map[string]map[string]int64),
		misses:     make(chan string, 4096),
		closed:     make(chan struct{}, 2),
		subscribed: make(chan string, 2),
		published:  make(chan [2]string, 2),
	}
	cache := redis.NewClient(&redis.Options{Dialer: s.dial, Protocol: 2, DisableIdentity: true, PoolSize: 32})
	t.Cleanup(func() { cache.Close() })
	return s, cache
}

func (s *muxRedis) dial(context.Context, string, string) (net.Conn, error) {
	client, server := net.Pipe()
	go s.serve(server)
	return client, nil
}

func (s *muxRedis) serve(conn net.Conn) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	for {
		var n int
		if _, err := fmt.Fscanf(r, "*%d\n", &n); err != nil {
			return
		}
		args := make([]string, n)
		for i := range args {
			var size int
			if _, err := fmt.Fscanf(r, "$%d\n", &size); err != nil {
				return
			}
			data := make([]byte, size+2)
			if _, err := io.ReadFull(r, data); err != nil {
				return
			}
			args[i] = string(data[:size])
		}
		switch strings.ToLower(args[0]) {
		case "hello":
			fmt.Fprint(conn, "-ERR unknown command\r\n")
		case "ping":
			fmt.Fprint(conn, "+PONG\r\n")
		case "hincrby":
			delta, err := strconv.ParseInt(args[3], 10, 64)
			if err != nil {
				fmt.Fprint(conn, "-ERR invalid integer\r\n")
				continue
			}
			s.mu.Lock()
			if s.hashes[args[1]] == nil {
				s.hashes[args[1]] = make(map[string]int64)
			}
			s.hashes[args[1]][args[2]] += delta
			v := s.hashes[args[1]][args[2]]
			s.mu.Unlock()
			fmt.Fprintf(conn, ":%d\r\n", v)
		case "hget":
			s.mu.Lock()
			v, ok := s.hashes[args[1]][args[2]]
			s.mu.Unlock()
			if ok {
				text := strconv.FormatInt(v, 10)
				fmt.Fprintf(conn, "$%d\r\n%s\r\n", len(text), text)
			} else {
				fmt.Fprint(conn, "$-1\r\n")
			}
		case "hgetall":
			var result strings.Builder
			s.mu.Lock()
			fields := s.hashes[args[1]]
			fmt.Fprintf(&result, "*%d\r\n", len(fields)*2)
			for field, value := range fields {
				text := strconv.FormatInt(value, 10)
				fmt.Fprintf(&result, "$%d\r\n%s\r\n$%d\r\n%s\r\n", len(field), field, len(text), text)
			}
			s.mu.Unlock()
			io.WriteString(conn, result.String())
		case "expire":
			s.values.Store("ttl:"+args[1], args[2])
			fmt.Fprint(conn, ":1\r\n")
		case "subscribe":
			s.mu.Lock()
			s.subs.Add(1)
			s.sub, s.channel = conn, args[1]
			s.mu.Unlock()
			defer func() { s.closed <- struct{}{} }()
			fmt.Fprintf(conn, "*3\r\n$9\r\nsubscribe\r\n$%d\r\n%s\r\n:1\r\n", len(args[1]), args[1])
			s.subscribed <- args[1]
		case "get":
			if v, ok := s.values.Load(args[1]); ok {
				fmt.Fprintf(conn, "$%d\r\n%s\r\n", len(v.(string)), v)
			} else {
				fmt.Fprint(conn, "$-1\r\n")
				s.misses <- args[1]
			}
		case "set":
			s.values.LoadOrStore(args[1], args[2])
			fmt.Fprint(conn, "+OK\r\n")
		case "publish":
			s.published <- [2]string{args[1], args[2]}
			s.mu.Lock()
			sub, channel := s.sub, s.channel
			s.mu.Unlock()
			if channel == args[1] {
				fmt.Fprintf(sub, "*3\r\n$7\r\nmessage\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(channel), channel, len(args[2]), args[2])
				fmt.Fprint(conn, ":1\r\n")
			} else {
				fmt.Fprint(conn, ":0\r\n")
			}
		default:
			fmt.Fprint(conn, "-ERR unsupported command\r\n")
		}
	}
}

func (s *muxRedis) onlineBus(t *testing.T, cache *redis.Client, n int) (*Bus, <-chan protocol.InferenceRequest) {
	t.Helper()
	requests := make(chan protocol.InferenceRequest, n)
	b := testBus(t, cache, func(rec *kgo.Record) error {
		var req protocol.InferenceRequest
		if err := json.Unmarshal(rec.Value, &req); err != nil {
			return err
		}
		if rec.Topic != onlineTopic || s.subs.Load() == 0 {
			return fmt.Errorf("published before subscribing or wrong topic: %s", rec.Topic)
		}
		requests <- req
		return nil
	})
	return b, requests
}

func onlineCall(ctx context.Context, b *Bus, id string, results chan<- error) {
	reply, err := b.Online(ctx, id, model.Request{Model: "test"})
	if err == nil && reply.Content != id {
		err = fmt.Errorf("session %s received %q", id, reply.Content)
	}
	results <- err
}

func TestReplyRouting(t *testing.T) {
	ctx := context.Background()
	var records []*kgo.Record
	b := testBus(t, nil, func(rec *kgo.Record) error {
		records = append(records, rec)
		return nil
	})
	for _, tc := range []struct {
		id, lane, target, session, task, key string
		offset                               int32
	}{
		{"sync-eval", "eval", "proxy", "session", "task", "session", 0},
		{"sync-online", "online", "proxy", "", "task", "task", 0},
		{"sync-no-key", "eval", "proxy", "", "", "sync-no-key", 0},
		{"async-eval", "eval", "", "session", "task", "task", 2},
		{"async-no-key", "eval", "", "session", "", "async-no-key", 2},
	} {
		req := protocol.InferenceRequest{RequestID: tc.id, Lane: tc.lane, ReplyTarget: tc.target, SessionKey: tc.session}
		req.SetTaskMeta(tc.task, 1, 0, "test")
		if err := b.respond(ctx, protocol.InferenceReply{InferenceRequest: req}); err != nil {
			t.Fatal(err)
		}
		rec := records[len(records)-1]
		if rec.Topic != repliesTopic || string(rec.Key) != tc.key || rec.Partition != tc.offset+hashPartition(tc.key, 2) {
			t.Errorf("%s: topic=%s key=%s partition=%d", tc.id, rec.Topic, rec.Key, rec.Partition)
		}
	}
	for _, tc := range []struct {
		group string
		sync  bool
		want  string
	}{
		{"inference-sync-replies", true, "sync-eval,sync-online,sync-no-key"},
		{"eval-workers", false, "async-eval,async-no-key"},
	} {
		var ids []string
		err := b.consumeReplyBatch(ctx, tc.group, tc.sync, records, func(_ context.Context, r protocol.InferenceReply) error {
			ids = append(ids, r.RequestID)
			return nil
		}, func(context.Context, ...*kgo.Record) error { return nil })
		if err != nil || strings.Join(ids, ",") != tc.want {
			t.Errorf("%s received %v, err=%v", tc.group, ids, err)
		}
	}
}

func TestSubmitSyncToolCalls(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var input model.Request
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			t.Error(err)
			return
		}
		if input.Temperature == nil || *input.Temperature != 0 || string(input.ToolChoice) != `"auto"` ||
			string(input.Tools) != `[{"type":"function"}]` || len(input.Messages) != 2 || len(input.Messages[0].ToolCalls) != 1 ||
			input.Messages[0].ToolCalls[0].ID != "prev" || input.Messages[1].ToolCallID != "prev" || input.Messages[1].Name != "read" {
			t.Errorf("lost tool input: %+v", input)
		}
		io.WriteString(w, `{"model":"test","choices":[{"message":{"content":null,"tool_calls":[{"id":"next","type":"function","function":{"name":"read","arguments":"{}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":8,"completion_tokens":3,"total_tokens":11}}`)
	}))
	defer upstream.Close()
	for _, tc := range []struct{ lane, session, topic string }{
		{protocol.LaneEval, "session", "llm.req.eval.test"},
		{protocol.LaneOnline, "", onlineTopic},
	} {
		t.Run(tc.lane, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, cache := newMuxRedis(t)
			var b *Bus
			b = testBus(t, cache, func(rec *kgo.Record) error {
				if rec.Topic == repliesTopic {
					if rec.Partition < 0 || rec.Partition > 1 {
						return fmt.Errorf("sync reply partition %d", rec.Partition)
					}
					return b.consumeReplyBatch(ctx, "inference-sync-replies", true, []*kgo.Record{rec}, b.cacheSyncReply,
						func(context.Context, ...*kgo.Record) error { return nil })
				}
				var req protocol.InferenceRequest
				if err := json.Unmarshal(rec.Value, &req); err != nil {
					return err
				}
				key := tc.session
				if key == "" {
					key = req.RequestID
				}
				if rec.Topic != tc.topic || string(rec.Key) != key || rec.Partition != hashPartition(key, 4) ||
					req.Lane != tc.lane || req.ReplyTarget != "proxy" || req.Provider != "test" || req.SessionKey != tc.session {
					return fmt.Errorf("wrong routing: %s/%d %s %+v", rec.Topic, rec.Partition, rec.Key, req)
				}
				var ackErr error
				item := &workItem{request: req, ctx: ctx, ack: func(err error) { ackErr = err }}
				spec, _ := b.models.Get("test")
				c := NewConsumer(b, b.models, DefaultSlotConfig())
				lane := evalLane
				if tc.lane == protocol.LaneOnline {
					lane = onlineLane
				}
				c.executeItem(ctx, spec, model.Client{BaseURL: upstream.URL}, lane, item, model.ReserveTokens(req.Input), "",
					time.Now(), false, 0, c.stats["test"], make(chan completedSignal, 1), nil)
				return ackErr
			})
			b.SetGatewayID("proxy")
			zero := 0.0
			input := model.Request{Model: "test", Temperature: &zero, ToolChoice: json.RawMessage(`"auto"`), Tools: json.RawMessage(`[{"type":"function"}]`),
				Messages: []model.Message{
					{Role: "assistant", ToolCalls: []model.ToolCall{{ID: "prev", Type: "function", Function: model.ToolFunctionCall{Name: "read", Arguments: "{}"}}}},
					{Role: "tool", ToolCallID: "prev", Name: "read", Content: "ok"},
				},
			}
			if got := model.ReserveTokens(input); got != model.DefaultMaxTokens+11 {
				t.Fatalf("reserved %d tokens", got)
			}
			comp, err := b.SubmitSync(ctx, tc.lane, tc.session, input)
			if err != nil || comp.Model != "test" || comp.FinishReason != "tool_calls" || comp.Usage.TotalTokens != 11 ||
				len(comp.ToolCalls) != 1 || comp.ToolCalls[0].ID != "next" || comp.ToolCalls[0].Function != (model.ToolFunctionCall{Name: "read", Arguments: "{}"}) {
				t.Fatalf("completion=%+v err=%v", comp, err)
			}
		})
	}
}

func TestOnlinePubSubMultiplexing(t *testing.T) {
	const n = 2000
	s, cache := newMuxRedis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	b, requests := s.onlineBus(t, cache, n)
	b.SetGatewayID("gateway-test")
	// A different member of the Kafka group can consume any online reply.
	peer := testBus(t, cache, nil)
	peer.SetGatewayID("gateway-peer")
	results := make(chan error, n)
	for i := range n {
		go onlineCall(ctx, b, strconv.Itoa(i), results)
	}
	// Hold all replies until every request has registered and missed its initial GET.
	missed := map[string]bool{}
	for len(missed) < n {
		select {
		case key := <-s.misses:
			missed[key] = true
		case err := <-results:
			t.Fatalf("early completion: %v", err)
		case <-ctx.Done():
			t.Fatalf("only %d initial cache reads", len(missed))
		}
	}
	waiterCount := func() int {
		count := 0
		b.waiters.Range(func(_, _ any) bool { count++; return true })
		return count
	}
	if got := waiterCount(); got != n {
		t.Fatalf("waiters=%d", got)
	}
	channel := <-s.subscribed
	if channel != "inference:notify:gw:gateway-test" {
		t.Fatalf("channel=%q", channel)
	}
	start := time.Now()
	for range n {
		req := <-requests
		if err := peer.cacheSyncReply(ctx, protocol.InferenceReply{InferenceRequest: req, Output: req.SessionKey}); err != nil {
			t.Fatal(err)
		}
		if msg := <-s.published; msg != [2]string{channel, req.RequestID} {
			t.Fatalf("misrouted reply for %s: %v", req.RequestID, msg)
		}
	}
	for range n {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	elapsed := time.Since(start)
	cancelCtx, stop := context.WithCancel(ctx)
	go onlineCall(cancelCtx, b, "cancel", results)
	select {
	case <-requests:
	case err := <-results:
		t.Fatal(err)
	}
	stop()
	if err := <-results; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if s.subs.Load() != 1 || waiterCount() != 0 {
		t.Fatalf("subscriptions=%d waiters=%d", s.subs.Load(), waiterCount())
	}
	b.Close()
	select {
	case <-s.closed:
	case <-ctx.Done():
		t.Fatal("subscriber connection left open")
	}
	t.Logf("concurrent=%d SUBSCRIBE=%d channel=%s correct_replies=%d cross_talk=0 remaining_waiters=%d delivery=%s", n, s.subs.Load(), channel, n, waiterCount(), elapsed)
}

func TestOnlineMuxReconnect(t *testing.T) {
	s, cache := newMuxRedis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	b, requests := s.onlineBus(t, cache, 1)
	done := make(chan error, 1)
	go onlineCall(ctx, b, "missed", done)
	select {
	case <-s.misses:
	case err := <-done:
		t.Fatal(err)
	}
	req := <-requests
	channel := <-s.subscribed
	if req.ReplyTarget == "" || channel != gatewayNotifyPrefix+req.ReplyTarget {
		t.Fatal("missing generated gateway ID")
	}
	s.mu.Lock()
	_ = s.sub.Close()
	s.mu.Unlock()
	// Persist the reply without any notification to exercise the one-second fallback.
	s.values.Store("inference:reply:"+req.RequestID, `{"output":"missed"}`)
	select {
	case next := <-s.subscribed:
		if next != channel {
			t.Fatalf("changed subscription: %s", next)
		}
	case <-ctx.Done():
		t.Fatal("subscriber did not reconnect")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	go onlineCall(ctx, b, "restored", done)
	select {
	case <-s.misses:
	case err := <-done:
		t.Fatal(err)
	}
	req = <-requests
	if err := b.cacheSyncReply(ctx, protocol.InferenceReply{InferenceRequest: req, Output: "restored"}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("no notification after reconnect")
	}
	t.Logf("subscriptions=%d missed_reply_recovered=true notification_after_reconnect=true", s.subs.Load())
}
