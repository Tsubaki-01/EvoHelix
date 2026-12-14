package configcenter

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const GatewayKeyPrefix = "/evohelix/gateways/"

// RegisterGateway keeps a gateway discoverable until shutdown, including across lease loss.
func RegisterGateway(ctx context.Context, etcd *clientv3.Client, gatewayID string, ttlSeconds int64) error {
	if ttlSeconds <= 0 {
		ttlSeconds = 6
	}
	key := GatewayKeyPrefix + gatewayID
	for ctx.Err() == nil {
		grant, err := etcd.Grant(ctx, ttlSeconds)
		if err == nil {
			var put *clientv3.PutResponse
			put, err = etcd.Put(ctx, key, gatewayID, clientv3.WithLease(grant.ID))
			if err == nil {
				_ = platform.KeepLeaseAlive(ctx, etcd, key, grant, put.Header.Revision)
			}
			if ctx.Err() != nil {
				cleanup, cancel := context.WithTimeout(context.Background(), 4*time.Second)
				defer cancel()
				_, err := etcd.Revoke(cleanup, grant.ID)
				return err
			}
			if err == nil {
				continue // Lost or expired lease. Publish a new registration immediately.
			}
		}
		if ctx.Err() != nil {
			break
		}
		slog.Warn("gateway.registration_failed", "gateway", gatewayID, "error", err)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Second):
		}
	}
	return nil
}

// GatewayWatcher publishes sorted membership snapshots from a single etcd watch.
type GatewayWatcher struct {
	active atomic.Pointer[[]string]
}

func NewGatewayWatcher(ctx context.Context, etcd *clientv3.Client) *GatewayWatcher {
	w := &GatewayWatcher{}
	go w.run(ctx, etcd)
	return w
}

func (w *GatewayWatcher) Ready() bool { return w.active.Load() != nil }

func (w *GatewayWatcher) Active() []string {
	if ids := w.active.Load(); ids != nil {
		return slices.Clone(*ids)
	}
	return nil
}

func (w *GatewayWatcher) publish(live map[string]struct{}) {
	ids := slices.Sorted(maps.Keys(live))
	w.active.Store(&ids)
}

func (w *GatewayWatcher) run(ctx context.Context, etcd *clientv3.Client) {
	for ctx.Err() == nil {
		snapshot, err := etcd.Get(ctx, GatewayKeyPrefix, clientv3.WithPrefix())
		if err != nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}
		live := make(map[string]struct{}, len(snapshot.Kvs))
		for _, kv := range snapshot.Kvs {
			live[strings.TrimPrefix(string(kv.Key), GatewayKeyPrefix)] = struct{}{}
		}
		w.publish(live)
		watchCtx, cancel := context.WithCancel(ctx)
		watch := etcd.Watch(watchCtx, GatewayKeyPrefix, clientv3.WithPrefix(), clientv3.WithRev(snapshot.Header.Revision+1))
	watching:
		for {
			select {
			case <-ctx.Done():
				break watching
			case change, ok := <-watch:
				if !ok || change.Err() != nil {
					break watching
				}
				for _, ev := range change.Events {
					id := strings.TrimPrefix(string(ev.Kv.Key), GatewayKeyPrefix)
					if ev.Type == clientv3.EventTypeDelete {
						delete(live, id)
					} else {
						live[id] = struct{}{}
					}
				}
				w.publish(live)
			}
		}
		cancel() // A closed or compacted watch needs a new snapshot and revision.
	}
}
