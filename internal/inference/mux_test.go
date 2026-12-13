package inference

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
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
	channel    string
	sub        net.Conn
	closed     chan struct{}
	subscribed chan string
	published  chan [2]string
}

func newMuxRedis(t *testing.T) (*muxRedis, *redis.Client) {
	t.Helper()
	s := &muxRedis{
		misses:     make(chan string, 4096),
		closed:     make(chan struct{}, 2),
		subscribed: make(chan string, 2),
		published:  make(chan [2]string, 1),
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
		if err := peer.cacheOnlineReply(ctx, protocol.InferenceReply{InferenceRequest: req, Output: req.SessionKey}); err != nil {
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
	legacy := protocol.InferenceRequest{RequestID: "legacy", Deadline: time.Now().Add(time.Minute)}
	if err := peer.cacheOnlineReply(ctx, protocol.InferenceReply{InferenceRequest: legacy}); err != nil {
		t.Fatal(err)
	}
	if msg := <-s.published; msg != [2]string{"inference:notify:legacy", "legacy"} {
		t.Fatalf("legacy notification: %v", msg)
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
	if err := b.cacheOnlineReply(ctx, protocol.InferenceReply{InferenceRequest: req, Output: "restored"}); err != nil {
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
