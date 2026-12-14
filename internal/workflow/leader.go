package workflow

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const WorkerKeyPrefix = "/workers/"

// Leader runs single-active scheduler control loops guarded by etcd leader election.
type Leader struct {
	Store
	Etcd          *clientv3.Client
	ReconcileJobs func(context.Context) error
	Publish       func(context.Context) error
	Pool          func(context.Context) error
}

// Run campaigns for etcd leadership and coordinates job splitting, lease recovery,
// outbox publishing, sandbox reconciliation, and instant dead-worker reclamation.
func (l Leader) Run(ctx context.Context) error {
	return platform.RunLeader(ctx, l.Etcd, "/evohelix/scheduler/leader", 6, func(activeCtx context.Context) {
		var wg sync.WaitGroup
		launchPeriodic := func(interval time.Duration, name string, fn func(context.Context) error) {
			if fn == nil {
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				platform.RunPeriodic(activeCtx, interval, name, fn)
			}()
		}

		launchPeriodic(500*time.Millisecond, "scheduler.jobs", l.ReconcileJobs)
		launchPeriodic(500*time.Millisecond, "scheduler.lease_recovery", l.RecoverExpired)
		launchPeriodic(200*time.Millisecond, "scheduler.outbox_publish", l.Publish)
		launchPeriodic(500*time.Millisecond, "scheduler.sandbox_pool", l.Pool)

		for activeCtx.Err() == nil {
			if err := l.watchWorkers(activeCtx); err != nil && activeCtx.Err() == nil {
				slog.Error("scheduler.worker_watch", "error", err)
				select {
				case <-activeCtx.Done():
				case <-time.After(time.Second):
				}
			}
		}
		wg.Wait()
	})
}

// watchWorkers reconciles already-dead owners on startup and watches etcd /workers/
// DELETE events to reclaim killed workers within seconds.
func (l Leader) watchWorkers(ctx context.Context) error {
	snapshot, err := l.Etcd.Get(ctx, WorkerKeyPrefix, clientv3.WithPrefix())
	if err != nil {
		return err
	}
	alive := make(map[string]bool, len(snapshot.Kvs))
	for _, kv := range snapshot.Kvs {
		alive[strings.TrimPrefix(string(kv.Key), WorkerKeyPrefix)] = true
	}

	rows, err := l.DB.Query(ctx, `SELECT DISTINCT worker_id FROM eval_tasks WHERE status = 'RUNNING' AND worker_id IS NOT NULL`)
	if err != nil {
		return err
	}
	var missing []string
	for rows.Next() {
		var workerID string
		if err := rows.Scan(&workerID); err != nil {
			rows.Close()
			return err
		}
		if !alive[workerID] {
			missing = append(missing, workerID)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}

	for _, workerID := range missing {
		check, err := l.Etcd.Get(ctx, WorkerKeyPrefix+workerID)
		if err != nil {
			return err
		}
		if len(check.Kvs) == 0 {
			if err := l.RecoverDeadWorker(ctx, workerID); err != nil {
				return err
			}
		}
	}

	watchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	watchCh := l.Etcd.Watch(watchCtx, WorkerKeyPrefix, clientv3.WithPrefix(), clientv3.WithRev(snapshot.Header.Revision+1))
	for resp := range watchCh {
		if err := resp.Err(); err != nil {
			return err
		}
		for _, ev := range resp.Events {
			if ev.Type != clientv3.EventTypeDelete {
				continue
			}
			workerID := strings.TrimPrefix(string(ev.Kv.Key), WorkerKeyPrefix)
			slog.Info("scheduler.worker_deleted", "worker_id", workerID)
			if err := l.RecoverDeadWorker(ctx, workerID); err != nil {
				return err
			}
			slog.Info("scheduler.worker_reclaimed", "worker_id", workerID)
		}
	}
	return fmt.Errorf("worker watch closed: %w", ctx.Err())
}
