package platform

import (
	"context"
	"errors"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// KeepLeaseAlive renews a registration until its key or lease is lost.
func KeepLeaseAlive(ctx context.Context, etcd *clientv3.Client, key string, grant *clientv3.LeaseGrantResponse, rev int64) error {
	watchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	ttl := time.Duration(grant.TTL) * time.Second
	ticker := time.NewTicker(max(ttl/3, 200*time.Millisecond))
	defer ticker.Stop()
	expiry := time.NewTimer(ttl)
	defer expiry.Stop()
	watch := etcd.Watch(watchCtx, key, clientv3.WithRev(rev+1))
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-expiry.C:
			return errors.New("registration lease expired")
		case change, ok := <-watch:
			if !ok || change.Err() != nil {
				probe, stop := context.WithTimeout(ctx, time.Second)
				resp, err := etcd.Get(probe, key)
				stop()
				if err != nil {
					return err
				}
				if len(resp.Kvs) == 0 || resp.Kvs[0].Lease != int64(grant.ID) {
					return errors.New("registration lost")
				}
				watch = etcd.Watch(watchCtx, key, clientv3.WithRev(resp.Header.Revision+1))
				continue
			}
			for _, ev := range change.Events {
				if ev.Type == clientv3.EventTypeDelete || ev.Kv.Lease != int64(grant.ID) {
					return errors.New("registration lost")
				}
			}
		case <-ticker.C:
			hb, stop := context.WithTimeout(ctx, time.Second)
			ack, err := etcd.KeepAliveOnce(hb, grant.ID)
			stop()
			if errors.Is(err, rpctypes.ErrLeaseNotFound) {
				return err
			}
			if err == nil {
				if ack.TTL <= 0 {
					return rpctypes.ErrLeaseNotFound
				}
				expiry.Reset(time.Duration(ack.TTL) * time.Second)
			}
		}
	}
}
