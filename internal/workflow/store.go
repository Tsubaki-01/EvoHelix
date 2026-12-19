package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	maxStepRetries = 2 // 1 initial run + 2 retries = 3 executions per logical step.

	taskColumns = `
		t.task_id, t.job_id, t.case_id, j.config_version,
		coalesce(t.worker_id, ''), t.attempt_id, t.current_step, t.retries,
		t.case_json, t.step_context_json, t.trial_idx, j.mode, j.is_sealed`
	taskFrom = ` FROM eval_tasks t JOIN eval_jobs j ON j.job_id = t.job_id `

	// Fencing Token CAS guard: rejects zombie workers whose attempt or lease expired.
	ownerGuard = `
		task_id = $1 AND attempt_id = $2 AND current_step = $3
		AND worker_id = $4 AND t.status = 'RUNNING' AND lease_expire_at > clock_timestamp()`
)

type ReplyReducer func(task Task, reply protocol.InferenceReply) (nextState json.RawMessage, failReason string)
type FinishHook func(ctx context.Context, tx pgx.Tx, task Task, latencyMS int64) error
type TerminalFailHook func(ctx context.Context, tx pgx.Tx, task Task, latencyMS int64, reason string) error

// Store executes strong-consistency task transitions in PostgreSQL.
type Store struct {
	DB             *pgxpool.Pool
	Metrics        *StoreMetrics
	OnTerminalFail TerminalFailHook
	LeaseTTL       time.Duration
}

type StoreMetrics struct {
	fencingRejected *prometheus.CounterVec
	leaseReclaimed  *prometheus.CounterVec
}

func NewStoreMetrics() *StoreMetrics {
	m := &StoreMetrics{
		fencingRejected: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "evohelix_scheduler_fencing_rejected_total", Help: "Task transitions rejected by fencing."}, []string{"op"}),
		leaseReclaimed:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "evohelix_scheduler_lease_reclaimed_total", Help: "Task leases reclaimed after expiry."}, []string{"reason"}),
	}
	for _, op := range []string{"advance", "renew", "wait", "resume", "finish", "retry"} {
		m.fencingRejected.WithLabelValues(op)
	}
	for _, reason := range []string{"step_timeout", "dead_worker", "wait_timeout"} {
		m.leaseReclaimed.WithLabelValues(reason)
	}
	return m
}

func (m *StoreMetrics) RegisterMetrics(reg prometheus.Registerer) {
	reg.MustRegister(m.fencingRejected, m.leaseReclaimed)
}

func (s Store) LeaseDuration() time.Duration {
	if s.LeaseTTL > 0 {
		return s.LeaseTTL
	}
	return 30 * time.Second
}

func (s Store) recordFencingRejected(op string) {
	if s.Metrics != nil {
		s.Metrics.fencingRejected.WithLabelValues(op).Inc()
	}
}

func scanTaskRow(row pgx.Row, t *Task, extra ...any) error {
	fields := []any{
		&t.ID, &t.JobID, &t.ItemKey, &t.ConfigVersion,
		&t.WorkerID, &t.Attempt, &t.Step, &t.Retries,
		&t.SpecJSON, &t.StateJSON, &t.TrialIdx, &t.Mode, &t.IsSealed,
	}
	return row.Scan(append(fields, extra...)...)
}

func scanTask(row pgx.Row) (*Task, error) {
	var t Task
	err := scanTaskRow(row, &t)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &t, nil
}

// Claim dynamically steals one PENDING task, increments its Fencing Token (attempt_id),
// and grants an execution lease.
func (s Store) Claim(ctx context.Context, workerID string) (*Task, error) {
	const query = `
		WITH next AS (
			SELECT t.task_id, t.job_id FROM eval_tasks t
			WHERE status = 'PENDING'
			ORDER BY task_id
			LIMIT 1
			FOR UPDATE OF t SKIP LOCKED
		)
		UPDATE eval_tasks t
		SET worker_id       = $1,
		    status          = 'RUNNING',
		    attempt_id      = attempt_id + 1,
		    first_started   = coalesce(first_started, now()),
		    lease_expire_at = now() + make_interval(secs => $2),
		    heartbeat_at    = now()
		FROM next JOIN eval_jobs j ON j.job_id = next.job_id
		WHERE t.task_id = next.task_id
		RETURNING ` + taskColumns
	return scanTask(s.DB.QueryRow(ctx, query, workerID, s.LeaseDuration().Seconds()))
}

// Advance commits a completed step and renews the task lease via Fencing Token CAS.
func (s Store) Advance(ctx context.Context, task Task, state json.RawMessage) (bool, error) {
	const query = `
		UPDATE eval_tasks t
		SET current_step      = current_step + 1,
		    retries           = 0,
		    step_context_json = $5,
		    lease_expire_at   = now() + make_interval(secs => $6),
		    heartbeat_at      = now()
		WHERE ` + ownerGuard
	cmd, err := s.DB.Exec(ctx, query, task.ID, task.Attempt, task.Step, task.WorkerID, state, s.LeaseDuration().Seconds())
	if err == nil && cmd.RowsAffected() == 0 {
		s.recordFencingRejected("advance")
	}
	return cmd.RowsAffected() == 1, err
}

// RenewLease extends a running task's lease while the caller still owns the step.
func (s Store) RenewLease(ctx context.Context, task Task, ttl time.Duration) (bool, error) {
	if ttl <= 0 {
		return false, errors.New("lease TTL must be positive")
	}
	const query = `
		UPDATE eval_tasks t
		SET lease_expire_at = now() + make_interval(secs => $5),
		    heartbeat_at = now()
		WHERE ` + ownerGuard
	cmd, err := s.DB.Exec(ctx, query, task.ID, task.Attempt, task.Step, task.WorkerID, ttl.Seconds())
	if err == nil && cmd.RowsAffected() == 0 {
		s.recordFencingRejected("renew")
	}
	return cmd.RowsAffected() == 1, err
}

// AbortPendingTasks cancels unclaimed tasks for a single job.
func (s Store) AbortPendingTasks(ctx context.Context, jobID string) (int64, error) {
	cmd, err := s.DB.Exec(ctx, `
		UPDATE eval_tasks
		SET status = 'ABORTED', worker_id = NULL, lease_expire_at = NULL,
		    wait_id = NULL, wait_request = NULL, wait_deadline = NULL, published = false
		WHERE job_id = $1 AND status = 'PENDING'`, jobID)
	return cmd.RowsAffected(), err
}

// Wait transitions a RUNNING task to WAITING_LLM and persists the outbox request
// atomically in PostgreSQL so a crash before Kafka publication cannot drop the call.
func (s Store) Wait(ctx context.Context, task Task, req protocol.InferenceRequest) (bool, error) {
	const query = `
		UPDATE eval_tasks t
		SET status          = 'WAITING_LLM',
		    worker_id       = NULL,
		    wait_id         = $5,
		    wait_request    = $6,
		    wait_deadline   = $7,
		    step_context_json = $8,
		    published       = false,
		    lease_expire_at = least(now() + make_interval(secs => $9), $7)
		WHERE ` + ownerGuard
	cmd, err := s.DB.Exec(ctx, query, task.ID, task.Attempt, task.Step, task.WorkerID, req.RequestID, req, req.Deadline, task.StateJSON, s.LeaseDuration().Seconds())
	if err == nil && cmd.RowsAffected() == 0 {
		s.recordFencingRejected("wait")
	}
	return cmd.RowsAffected() == 1, err
}

// PendingOutbox fetches unpublished WAITING_LLM requests whose deadlines have not passed.
func (s Store) PendingOutbox(ctx context.Context, limit int) ([]protocol.InferenceRequest, error) {
	rows, err := s.DB.Query(ctx, `
		SELECT wait_request
		FROM eval_tasks
		WHERE status = 'WAITING_LLM' AND NOT published AND wait_deadline > now()
		ORDER BY wait_deadline
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []protocol.InferenceRequest
	for rows.Next() {
		var req protocol.InferenceRequest
		if err := rows.Scan(&req); err != nil {
			return nil, err
		}
		out = append(out, req)
	}
	return out, rows.Err()
}

// MarkPublished acknowledges that req has been durably produced to Kafka.
func (s Store) MarkPublished(ctx context.Context, req protocol.InferenceRequest) error {
	_, err := s.DB.Exec(ctx, `
		UPDATE eval_tasks
		SET published = true
		WHERE task_id = $1 AND attempt_id = $2 AND current_step = $3
		  AND wait_id = $4 AND status = 'WAITING_LLM'`,
		req.TaskID(), req.AttemptID(), req.Step(), req.RequestID)
	return err
}

// Resume matches a reply against (task_id, attempt_id, current_step, wait_id)
// under a row lock and hands execution to workerID. Stale/duplicate replies return (nil, nil).
func (s Store) Resume(ctx context.Context, reply protocol.InferenceReply, workerID string, reduce ReplyReducer) (*Task, error) {
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	task, err := scanTask(tx.QueryRow(ctx, `
		SELECT `+taskColumns+taskFrom+`
		WHERE task_id = $1 AND attempt_id = $2 AND current_step = $3
		  AND wait_id = $4 AND t.status = 'WAITING_LLM' AND wait_deadline > clock_timestamp()
		FOR UPDATE OF t`, reply.TaskID(), reply.AttemptID(), reply.Step(), reply.RequestID))
	if err != nil || task == nil {
		if err == nil {
			s.recordFencingRejected("resume")
		}
		return nil, err
	}

	nextState, failReason := reduce(*task, reply)
	if failReason != "" {
		if err := s.retryLocked(ctx, tx, *task, failReason); err != nil {
			return nil, err
		}
		return nil, tx.Commit(ctx)
	}

	task.StateJSON = nextState
	task.WorkerID = workerID
	task.Step++
	task.Retries = 0
	_, err = tx.Exec(ctx, `
		UPDATE eval_tasks
		SET worker_id         = $2,
		    current_step      = $3,
		    step_context_json = $4,
		    retries           = 0,
		    status            = 'RUNNING',
		    lease_expire_at   = now() + make_interval(secs => $5),
		    heartbeat_at      = now(),
		    wait_id           = NULL,
		    wait_request      = NULL,
		    wait_deadline     = NULL,
		    published         = false
		WHERE task_id = $1`, task.ID, workerID, task.Step, task.StateJSON, s.LeaseDuration().Seconds())
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return task, nil
}

func finishLocked(ctx context.Context, tx pgx.Tx, task Task, status string, onFinish FinishHook) error {
	var latencyMS int64
	err := tx.QueryRow(ctx, `
        UPDATE eval_tasks
        SET status = $2, worker_id = NULL, wait_request = NULL, wait_id = NULL, wait_deadline = NULL, lease_expire_at = NULL
        WHERE task_id = $1
        RETURNING greatest(0, (extract(epoch FROM clock_timestamp() - first_started) * 1000)::bigint)`,
		task.ID, status).Scan(&latencyMS)
	if err != nil {
		return err
	}
	return onFinish(ctx, tx, task, latencyMS)
}

func (s Store) withOwnedTask(ctx context.Context, task Task, op string, fn func(pgx.Tx, Task) error) (bool, error) {
	owned := false
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		locked, err := scanTask(tx.QueryRow(ctx, `SELECT `+taskColumns+taskFrom+`WHERE `+ownerGuard+` FOR UPDATE OF t`,
			task.ID, task.Attempt, task.Step, task.WorkerID))
		if err != nil {
			return err
		}
		if locked == nil {
			s.recordFencingRejected(op)
			return nil
		}
		owned = true
		return fn(tx, *locked)
	})
	return owned && err == nil, err
}

// Finish commits the terminal transition and its result under the same owner lock.
func (s Store) Finish(ctx context.Context, task Task, status string, onFinish FinishHook) (bool, error) {
	return s.withOwnedTask(ctx, task, "finish", func(tx pgx.Tx, locked Task) error {
		return finishLocked(ctx, tx, locked, status, onFinish)
	})
}

func (s Store) retryLocked(ctx context.Context, tx pgx.Tx, task Task, reason string) error {
	if task.Retries >= maxStepRetries {
		return finishLocked(ctx, tx, task, TaskFailed, func(ctx context.Context, tx pgx.Tx, task Task, latencyMS int64) error {
			return s.OnTerminalFail(ctx, tx, task, latencyMS, reason)
		})
	}
	_, err := tx.Exec(ctx, `
		UPDATE eval_tasks
		SET status          = 'PENDING',
		    worker_id       = NULL,
		    attempt_id      = attempt_id + 1,
		    retries         = retries + 1,
		    lease_expire_at = NULL,
		    wait_request    = NULL,
		    wait_id         = NULL,
		    wait_deadline   = NULL,
		    published       = false
		WHERE task_id = $1`, task.ID)
	return err
}

// Retry reschedules a task owned by task.WorkerID or transitions it to FAILED after max retries.
func (s Store) Retry(ctx context.Context, task Task, reason string) error {
	_, err := s.withOwnedTask(ctx, task, "retry", func(tx pgx.Tx, locked Task) error {
		return s.retryLocked(ctx, tx, locked, reason)
	})
	return err
}

// Release gracefully hands back all RUNNING tasks owned by workerID on shutdown.
func (s Store) Release(ctx context.Context, workerID string) error {
	_, err := s.DB.Exec(ctx, `
		UPDATE eval_tasks
		SET status = 'PENDING', worker_id = NULL, attempt_id = attempt_id + 1, lease_expire_at = NULL
		WHERE status = 'RUNNING' AND worker_id = $1`, workerID)
	return err
}

// RecoverExpired extends valid WAITING_LLM leases and re-queues expired RUNNING/WAITING_LLM tasks.
func (s Store) RecoverExpired(ctx context.Context) error {
	return s.recover(ctx, "")
}

// RecoverDeadWorker immediately reclaims all RUNNING tasks held by a dead worker.
func (s Store) RecoverDeadWorker(ctx context.Context, workerID string) error {
	return s.recover(ctx, workerID)
}

func (s Store) recover(ctx context.Context, deadWorker string) error {
	condition := `t.status IN ('RUNNING', 'WAITING_LLM') AND t.lease_expire_at <= now()`
	reason := "step lease expired"
	var args []any
	if deadWorker != "" {
		condition = `t.status = 'RUNNING' AND t.worker_id = $1`
		args = []any{deadWorker}
		reason = "worker registration expired"
	}

	for {
		var reclaimed string
		stepErr := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
			row := tx.QueryRow(ctx, `
				SELECT `+taskColumns+`, t.status`+taskFrom+`
				WHERE `+condition+`
				LIMIT 1
				FOR UPDATE OF t SKIP LOCKED`, args...)
			var task Task
			var status string
			if err := scanTaskRow(row, &task, &status); err != nil {
				return err
			}
			taskReason := reason
			if status == TaskWaitingLLM {
				cmd, err := tx.Exec(ctx, `
					UPDATE eval_tasks
					SET lease_expire_at = least(now() + make_interval(secs => $2), wait_deadline)
					WHERE task_id = $1 AND wait_deadline > now()`, task.ID, s.LeaseDuration().Seconds())
				if err != nil {
					return err
				}
				if cmd.RowsAffected() == 1 {
					return nil
				}
				taskReason = "model reply deadline exceeded"
			}
			reclaimed = "step_timeout"
			if deadWorker != "" {
				reclaimed = "dead_worker"
			} else if status == TaskWaitingLLM {
				reclaimed = "wait_timeout"
			}
			return s.retryLocked(ctx, tx, task, taskReason)
		})
		if errors.Is(stepErr, pgx.ErrNoRows) {
			return nil
		}
		if stepErr != nil {
			return fmt.Errorf("recover tasks (%s): %w", deadWorker, stepErr)
		}
		if s.Metrics != nil && reclaimed != "" {
			s.Metrics.leaseReclaimed.WithLabelValues(reclaimed).Inc()
		}
	}
}
