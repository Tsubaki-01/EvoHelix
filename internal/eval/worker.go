package eval

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/workflow"
	"github.com/google/uuid"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// ReplyConsumer delivers model replies from Kafka and commits offsets only when accept returns nil.
type ReplyConsumer func(ctx context.Context, accept func(context.Context, protocol.InferenceReply) error) error

// Worker pulls PENDING tasks, consumes Kafka model replies, maintains a 6s etcd
// node lease, and drains in-flight steps cleanly on SIGTERM.
type Worker struct {
	Engine       *Engine
	Registry     *clientv3.Client
	ID           string
	Slots        int
	Replies      ReplyConsumer
	DrainTimeout time.Duration

	slots  chan struct{}
	active sync.WaitGroup
	work   context.Context
}

func (w *Worker) drainTimeout() time.Duration {
	if w.DrainTimeout <= 0 {
		return 90 * time.Second
	}
	return w.DrainTimeout
}

func (w *Worker) dispatch(task *workflow.Task) {
	w.active.Add(1)
	go func() {
		defer w.active.Done()
		defer func() { <-w.slots }()
		w.Engine.Run(w.work, *task)
	}()
}

func (w *Worker) acquireSlot(ctx context.Context) error {
	select {
	case w.slots <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-w.slots
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// HandleReply acquires a local execution slot before resuming PG ownership so
// backpressure propagates cleanly to Kafka manual offset commits.
func (w *Worker) HandleReply(ctx context.Context, reply protocol.InferenceReply) error {
	if err := w.acquireSlot(ctx); err != nil {
		return err
	}
	task, err := w.Engine.Store.Resume(ctx, reply, w.ID, ReduceReply)
	if err != nil || task == nil {
		<-w.slots
		return err
	}
	w.dispatch(task)
	return nil
}

func (w *Worker) claimLoop(ctx context.Context) {
	for w.acquireSlot(ctx) == nil {
		task, err := w.Engine.Store.Claim(ctx, w.ID)
		if err == nil && task != nil {
			slog.InfoContext(ctx, "task.claimed", "worker_id", w.ID, "task_id", task.ID, "attempt", task.Attempt)
			w.dispatch(task)
			continue
		}
		<-w.slots
		if err != nil && ctx.Err() == nil {
			slog.Warn("worker.claim_failed", "error", err)
		}
		timer := time.NewTimer(200 * time.Millisecond)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return
		}
	}
}

// Run registers the worker in etcd, runs task claim and Kafka reply loops,
// and performs graceful draining on context cancellation.
func (w *Worker) Run(ctx context.Context) error {
	if w.ID == "" {
		w.ID = uuid.NewString()
	}
	if w.Slots < 1 {
		return errors.New("worker slots must be positive")
	}
	if w.Replies == nil {
		return errors.New("worker reply consumer required")
	}

	w.slots = make(chan struct{}, w.Slots)
	grant, err := w.Registry.Grant(ctx, 6)
	if err != nil {
		return err
	}
	key := workflow.WorkerKeyPrefix + w.ID
	registered, err := w.Registry.Put(ctx, key, w.ID, clientv3.WithLease(grant.ID))
	if err != nil {
		return err
	}
	slog.Info("worker.registered", "worker_id", w.ID, "lease_ttl", grant.TTL, "revision", registered.Header.Revision)

	lifeCtx, stopLife := context.WithCancel(context.Background())
	var stopWork context.CancelFunc
	w.work, stopWork = context.WithCancel(lifeCtx)
	intakeCtx, stopIntake := context.WithCancel(w.work)

	var leaseErr error
	leaseDone := make(chan struct{})
	go func() {
		defer close(leaseDone)
		leaseErr = platform.KeepLeaseAlive(lifeCtx, w.Registry, key, grant, registered.Header.Revision)
	}()

	var pollers sync.WaitGroup
	pollers.Add(2)
	go func() { defer pollers.Done(); w.claimLoop(intakeCtx) }()
	go func() {
		defer pollers.Done()
		for intakeCtx.Err() == nil {
			if err := w.Replies(intakeCtx, w.HandleReply); err != nil && intakeCtx.Err() == nil {
				slog.Warn("worker.replies_error", "worker_id", w.ID, "error", err)
				select {
				case <-intakeCtx.Done():
					return
				case <-time.After(time.Second):
				}
			}
		}
	}()

	select {
	case <-ctx.Done():
	case <-leaseDone:
		stopWork()
	}

	// Stop intake before draining active steps and releasing remaining leases.
	stopIntake()
	pollers.Wait()

	drained := make(chan struct{})
	go func() { w.active.Wait(); close(drained) }()
	select {
	case <-drained:
	case <-time.After(w.drainTimeout()):
	case <-leaseDone:
	}
	stopWork()
	<-drained
	cleanupCtx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	releaseErr := w.Engine.Store.Release(cleanupCtx, w.ID)
	stopLife()
	<-leaseDone
	if errors.Is(leaseErr, context.Canceled) {
		leaseErr = nil
	}
	_, revokeErr := w.Registry.Revoke(cleanupCtx, grant.ID)
	if errors.Is(revokeErr, rpctypes.ErrLeaseNotFound) {
		revokeErr = nil
	}
	return errors.Join(leaseErr, releaseErr, revokeErr)
}
