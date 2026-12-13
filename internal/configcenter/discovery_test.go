package configcenter

import (
	"context"
	"reflect"
	"slices"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type gatewayWatch struct {
	op     clientv3.Op
	events chan clientv3.WatchResponse
}

type gatewayRegistry struct {
	clientv3.KV
	clientv3.Lease
	clientv3.Watcher
	t         *testing.T
	snapshots chan *clientv3.GetResponse
	watches   chan gatewayWatch
	lease     clientv3.LeaseID
	revoked   clientv3.LeaseID
	heartbeat clientv3.LeaseID
}

func (f *gatewayRegistry) Close() error { return nil }

func (f *gatewayRegistry) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	if key != GatewayKeyPrefix || len(clientv3.OpGet(key, opts...).RangeBytes()) == 0 {
		f.t.Errorf("expected prefix snapshot, got %q", key)
	}
	select {
	case snapshot := <-f.snapshots:
		return snapshot, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (f *gatewayRegistry) Watch(ctx context.Context, key string, opts ...clientv3.OpOption) clientv3.WatchChan {
	w := gatewayWatch{op: clientv3.OpGet(key, opts...), events: make(chan clientv3.WatchResponse)}
	select {
	case f.watches <- w:
	case <-ctx.Done():
	}
	return w.events
}

func (f *gatewayRegistry) nextWatch(ctx context.Context, key string, rev int64) chan clientv3.WatchResponse {
	f.t.Helper()
	select {
	case w := <-f.watches:
		if string(w.op.KeyBytes()) != key || w.op.Rev() != rev || (len(w.op.RangeBytes()) > 0) != (key == GatewayKeyPrefix) {
			f.t.Fatalf("unexpected watch: key=%q rev=%d", w.op.KeyBytes(), w.op.Rev())
		}
		return w.events
	case <-ctx.Done():
		f.t.Fatal("timed out waiting for watch")
		return nil
	}
}

func TestGatewayWatcher(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := &gatewayRegistry{t: t, snapshots: make(chan *clientv3.GetResponse, 1), watches: make(chan gatewayWatch)}
	w := NewGatewayWatcher(ctx, &clientv3.Client{KV: f, Watcher: f})
	if w.Ready() || len(w.Active()) != 0 {
		t.Fatal("ready before initial snapshot")
	}
	kv := func(id string) *mvccpb.KeyValue {
		return &mvccpb.KeyValue{Key: []byte(GatewayKeyPrefix + id), Value: []byte(id)}
	}
	f.snapshots <- &clientv3.GetResponse{Header: &etcdserverpb.ResponseHeader{Revision: 10}, Kvs: []*mvccpb.KeyValue{kv("gw-2"), kv("gw-1")}}
	events := f.nextWatch(ctx, GatewayKeyPrefix, 11)
	check := func(ids ...string) {
		t.Helper()
		got := w.Active()
		if !w.Ready() || !slices.Equal(got, ids) {
			t.Fatalf("ready=%v active=%v want=%v", w.Ready(), got, ids)
		}
		t.Logf("ready=true active=%v", got)
	}
	check("gw-1", "gw-2")
	send := func(event clientv3.WatchResponse) {
		t.Helper()
		select {
		case events <- event:
		case <-ctx.Done():
			t.Fatal("watch stalled")
		}
	}
	for _, change := range []struct {
		kind mvccpb.Event_EventType
		id   string
		want []string
	}{
		{clientv3.EventTypePut, "gw-3", []string{"gw-1", "gw-2", "gw-3"}},
		{clientv3.EventTypeDelete, "gw-1", []string{"gw-2", "gw-3"}},
	} {
		send(clientv3.WatchResponse{Events: []*clientv3.Event{{Type: change.kind, Kv: kv(change.id)}}})
		send(clientv3.WatchResponse{}) // Receiving the next batch confirms the previous one was processed.
		check(change.want...)
	}
	send(clientv3.WatchResponse{Canceled: true, CompactRevision: 30})
	f.snapshots <- &clientv3.GetResponse{Header: &etcdserverpb.ResponseHeader{Revision: 31}, Kvs: []*mvccpb.KeyValue{kv("gw-4")}}
	f.nextWatch(ctx, GatewayKeyPrefix, 32)
	check("gw-4")
}

func (f *gatewayRegistry) Grant(_ context.Context, ttl int64) (*clientv3.LeaseGrantResponse, error) {
	if ttl != 6 {
		f.t.Errorf("ttl=%d", ttl)
	}
	f.lease++
	return &clientv3.LeaseGrantResponse{ID: f.lease, TTL: ttl}, nil
}

func (f *gatewayRegistry) Put(_ context.Context, key, value string, opts ...clientv3.OpOption) (*clientv3.PutResponse, error) {
	want := clientv3.OpPut(GatewayKeyPrefix+"gw-2", "gw-2", clientv3.WithLease(f.lease))
	if !reflect.DeepEqual(clientv3.OpPut(key, value, opts...), want) {
		f.t.Errorf("wrong leased registration: %s=%s", key, value)
	}
	return &clientv3.PutResponse{Header: &etcdserverpb.ResponseHeader{Revision: int64(f.lease)}}, nil
}

func (f *gatewayRegistry) KeepAliveOnce(_ context.Context, id clientv3.LeaseID) (*clientv3.LeaseKeepAliveResponse, error) {
	f.heartbeat = id
	return &clientv3.LeaseKeepAliveResponse{ID: id, TTL: 0}, nil
}

func (f *gatewayRegistry) Revoke(ctx context.Context, id clientv3.LeaseID) (*clientv3.LeaseRevokeResponse, error) {
	if d, ok := ctx.Deadline(); !ok || time.Until(d) > 4*time.Second || ctx.Err() != nil {
		f.t.Error("missing independent cleanup deadline")
	}
	f.revoked = id
	return &clientv3.LeaseRevokeResponse{}, nil
}

func TestGatewayLeaseReregistration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	f := &gatewayRegistry{t: t, watches: make(chan gatewayWatch)}
	client := &clientv3.Client{KV: f, Watcher: f, Lease: f}
	done := make(chan error, 1)
	go func() { done <- RegisterGateway(ctx, client, "gw-2", 0) }()
	key := GatewayKeyPrefix + "gw-2"
	first := f.nextWatch(ctx, key, 2)
	first <- clientv3.WatchResponse{Events: []*clientv3.Event{{Type: clientv3.EventTypeDelete, Kv: &mvccpb.KeyValue{Key: []byte(key)}}}}
	f.nextWatch(ctx, key, 3)
	// The next real heartbeat receives a zero TTL and must obtain a fresh lease.
	f.nextWatch(ctx, key, 4)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if f.heartbeat != 2 || f.lease != 3 || f.revoked != 3 {
		t.Fatalf("heartbeats=%d leases=%d revoked=%d", f.heartbeat, f.lease, f.revoked)
	}
	t.Logf("ttl=6s heartbeat=2s delete/expiry registrations=%d revoked=%d", f.lease, f.revoked)
}
