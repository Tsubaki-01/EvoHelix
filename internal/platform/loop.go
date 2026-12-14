package platform

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

// RunPeriodic runs fn immediately and then on every tick until ctx is cancelled.
func RunPeriodic(ctx context.Context, interval time.Duration, name string, fn func(context.Context) error) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := fn(ctx); err != nil && ctx.Err() == nil {
			slog.Error(name, "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// RunLeader campaigns for etcd leadership under prefix and executes onElected
// with a child context scoped to the active leadership lease. If the etcd
// session expires or disconnects, the child context is cancelled immediately
// and the node re-campaigns until ctx ends.
func RunLeader(ctx context.Context, etcd *clientv3.Client, prefix string, ttlSeconds int, onElected func(context.Context)) error {
	nodeID := uuid.NewString()
	for ctx.Err() == nil {
		err := campaignOnce(ctx, etcd, prefix, nodeID, ttlSeconds, onElected)
		if err != nil && ctx.Err() == nil {
			slog.Error("leader.election", "prefix", prefix, "error", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return ctx.Err()
}

func campaignOnce(ctx context.Context, etcd *clientv3.Client, prefix, nodeID string, ttlSeconds int, onElected func(context.Context)) error {
	session, err := concurrency.NewSession(etcd, concurrency.WithTTL(ttlSeconds), concurrency.WithContext(ctx))
	if err != nil {
		return err
	}
	defer func() {
		if ctx.Err() == nil {
			_ = session.Close()
			return
		}
		session.Orphan()
		cleanup, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		if _, err := etcd.Revoke(cleanup, session.Lease()); err != nil {
			slog.Warn("leader.revoke_failed", "prefix", prefix, "error", err)
		}
	}()

	election := concurrency.NewElection(session, prefix)
	if err := election.Campaign(ctx, nodeID); err != nil {
		return err
	}
	slog.Info("leader.elected", "prefix", prefix, "node_id", nodeID)

	activeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-session.Done():
			slog.Warn("leader.session_lost", "prefix", prefix, "node_id", nodeID)
			cancel()
		case <-activeCtx.Done():
		}
	}()

	onElected(activeCtx)
	return nil
}
