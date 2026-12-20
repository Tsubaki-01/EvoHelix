package eval

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/jackc/pgx/v5/pgproto3"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type workerRegistry struct {
	clientv3.KV
	clientv3.Lease
	clientv3.Watcher
	watch    chan clientv3.WatchResponse
	watchCtx context.Context
}

func (*workerRegistry) Close() error { return nil }

func (*workerRegistry) Grant(context.Context, int64) (*clientv3.LeaseGrantResponse, error) {
	return &clientv3.LeaseGrantResponse{ID: 1, TTL: 6}, nil
}

func (*workerRegistry) Put(context.Context, string, string, ...clientv3.OpOption) (*clientv3.PutResponse, error) {
	return &clientv3.PutResponse{Header: &etcdserverpb.ResponseHeader{Revision: 1}}, nil
}

func (r *workerRegistry) Watch(ctx context.Context, _ string, _ ...clientv3.OpOption) clientv3.WatchChan {
	r.watchCtx = ctx
	return r.watch
}

func (*workerRegistry) Get(context.Context, string, ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	return &clientv3.GetResponse{Kvs: []*mvccpb.KeyValue{{Lease: 2}}}, nil
}

func (*workerRegistry) Revoke(context.Context, clientv3.LeaseID) (*clientv3.LeaseRevokeResponse, error) {
	return nil, rpctypes.ErrLeaseNotFound
}

func TestWorkerLosesLeaseDuringDrain(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reg := &workerRegistry{watch: make(chan clientv3.WatchResponse)}
	drained := make(chan struct{})
	store := evalStore(t, func(q string, b *pgproto3.Backend) {
		if strings.Contains(q, "WHERE status = 'RUNNING' AND worker_id") {
			select {
			case <-drained:
			default:
				t.Error("released tasks before draining")
			}
		}
		b.Send(&pgproto3.CommandComplete{CommandTag: []byte("UPDATE 0")})
	})
	w := Worker{Engine: &Engine{Store: &store}, Registry: &clientv3.Client{KV: reg, Lease: reg, Watcher: reg}, ID: "w", Slots: 1, DrainTimeout: time.Second}
	w.Replies = func(intake context.Context, _ func(context.Context, protocol.InferenceReply) error) error {
		w.active.Add(1)
		go func() {
			defer w.active.Done()
			<-w.work.Done()
			close(drained)
		}()
		cancel()
		<-intake.Done()
		close(reg.watch) // A new owner took over while the worker was draining.
		return intake.Err()
	}
	err := w.Run(ctx)
	if err == nil || !strings.Contains(err.Error(), "registration lost") || errors.Is(err, rpctypes.ErrLeaseNotFound) {
		t.Fatalf("lease failure: %v", err)
	}
	if reg.watchCtx.Err() == nil {
		t.Fatal("watch still active")
	}
}

func TestWorkerRetriesReplies(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	reg := &workerRegistry{watch: make(chan clientv3.WatchResponse)}
	store := evalStore(t, func(_ string, b *pgproto3.Backend) {
		b.Send(&pgproto3.CommandComplete{CommandTag: []byte("UPDATE 0")})
	})
	w := Worker{Engine: &Engine{Store: &store}, Registry: &clientv3.Client{KV: reg, Lease: reg, Watcher: reg}, ID: "w", Slots: 1}
	calls := 0
	w.Replies = func(intake context.Context, _ func(context.Context, protocol.InferenceReply) error) error {
		calls++
		if calls == 1 {
			return errors.New("broker disconnected")
		}
		cancel()
		<-intake.Done()
		return intake.Err()
	}
	if err := w.Run(ctx); err != nil || calls != 2 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
}
