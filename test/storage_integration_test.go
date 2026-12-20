package integration_test

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/inference"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/proxy"
	"github.com/Tsubaki-01/EvoHelix/internal/workflow"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/errgroup"
)

type storagePublisher struct {
	requests []protocol.InferenceRequest
}

func (p *storagePublisher) PublishEval(_ context.Context, req protocol.InferenceRequest) error {
	p.requests = append(p.requests, req)
	return nil
}

func TestStorageIntegrationPostgres(t *testing.T) {
	url := os.Getenv("TEST_PG_URL")
	if url == "" {
		t.Skip("TEST_PG_URL unset")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Claim, outbox publication and lease recovery scan across jobs.
	// Give every connection in this pool the same private copy of the CI tables.
	job := uuid.NewString()
	schema := pgx.Identifier{"storage_" + job}.Sanitize()
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := db.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	}()

	t.Run("workflow", func(t *testing.T) {
		exec := func(query string, args ...any) {
			t.Helper()
			if _, err := db.Exec(ctx, query, args...); err != nil {
				t.Fatal(err)
			}
		}
		exec(`CREATE TABLE eval_jobs (LIKE public.eval_jobs INCLUDING ALL);
			CREATE TABLE eval_tasks (LIKE public.eval_tasks INCLUDING ALL);
			CREATE TABLE eval_results (LIKE public.eval_results INCLUDING ALL)`)
		exec(`INSERT INTO eval_jobs (job_id, dataset_version, config_version, case_count)
			VALUES ($1, 'dataset', 'config', 2)`, job)
		exec(`INSERT INTO eval_tasks (task_id, job_id, case_id)
			VALUES ($1 || '/a', $1, 'a'), ($1 || '/b', $1, 'b')`, job)

		store := workflow.Store{DB: db}
		var claims [2]*workflow.Task
		var group errgroup.Group
		for i, worker := range []string{"worker-a", "worker-b"} {
			group.Go(func() error {
				task, err := store.Claim(ctx, worker)
				claims[i] = task
				return err
			})
		}
		if err := group.Wait(); err != nil {
			t.Fatal(err)
		}
		a, b := claims[0], claims[1]
		if a == nil || b == nil || a.ID == b.ID || a.WorkerID != "worker-a" || b.WorkerID != "worker-b" {
			t.Fatalf("concurrent claims: %+v, %+v", a, b)
		}
		if extra, err := store.Claim(ctx, "worker-c"); err != nil || extra != nil {
			t.Fatalf("third claim = %+v, err = %v", extra, err)
		}

		if ok, err := store.RenewLease(ctx, *a, time.Minute); err != nil || !ok {
			t.Fatalf("renew owner = %v, err = %v", ok, err)
		}
		stale := *a
		stale.Attempt--
		if ok, err := store.RenewLease(ctx, stale, time.Minute); err != nil || ok {
			t.Fatalf("renew stale attempt = %v, err = %v", ok, err)
		}
		other := *a
		other.WorkerID = b.WorkerID
		if ok, err := store.RenewLease(ctx, other, time.Minute); err != nil || ok {
			t.Fatalf("renew other worker = %v, err = %v", ok, err)
		}

		req := protocol.InferenceRequest{RequestID: uuid.NewString(), Lane: protocol.LaneEval, Deadline: time.Now().Add(time.Minute)}
		req.SetTaskMeta(a.ID, a.Attempt, a.Step, "agent")
		if ok, err := store.Wait(ctx, *a, req); err != nil || !ok {
			t.Fatalf("wait = %v, err = %v", ok, err)
		}
		publisher := &storagePublisher{}
		bridge := workflow.OutboxBridge{Store: store, Publisher: publisher}
		for range 2 {
			if err := bridge.PublishPending(ctx); err != nil {
				t.Fatal(err)
			}
		}
		if len(publisher.requests) != 1 || publisher.requests[0].RequestID != req.RequestID {
			t.Fatalf("expected one publication, got %+v", publisher.requests)
		}
		reply := protocol.InferenceReply{InferenceRequest: publisher.requests[0], Output: `{"done":true}`}
		resumed, err := store.Resume(ctx, reply, "worker-c", func(_ workflow.Task, r protocol.InferenceReply) (json.RawMessage, string) {
			return json.RawMessage(r.Output), ""
		})
		if err != nil || resumed == nil || resumed.ID != a.ID || resumed.Step != a.Step+1 || resumed.WorkerID != "worker-c" {
			t.Fatalf("resume = %+v, err = %v", resumed, err)
		}
		insertResult := func(ctx context.Context, tx pgx.Tx, task workflow.Task, latencyMS int64) error {
			_, err := tx.Exec(ctx, `INSERT INTO eval_results (job_id, case_id, trial_idx, attempt_id, passed, latency_ms)
				VALUES ($1, $2, $3, $4, true, $5)`, task.JobID, task.ItemKey, task.TrialIdx, task.Attempt, latencyMS)
			return err
		}
		if ok, err := store.Finish(ctx, *resumed, workflow.TaskSucceeded, insertResult); err != nil || !ok {
			t.Fatalf("finish = %v, err = %v", ok, err)
		}

		exec("UPDATE eval_tasks SET lease_expire_at = now() - interval '1 second' WHERE task_id = $1", b.ID)
		if err := store.RecoverExpired(ctx); err != nil {
			t.Fatal(err)
		}
		// Hold the only pending row so a blocking FOR UPDATE cannot pass this check.
		err = pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
			var retries int
			err := tx.QueryRow(ctx, `SELECT retries FROM eval_tasks WHERE task_id = $1
				AND status = 'PENDING' AND worker_id IS NULL AND lease_expire_at IS NULL FOR UPDATE`, b.ID).Scan(&retries)
			if err != nil || retries != b.Retries+1 {
				t.Fatalf("recovered retries = %d, err = %v", retries, err)
			}
			lockCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			if task, err := store.Claim(lockCtx, "worker-d"); err != nil || task != nil {
				t.Fatalf("claim locked row = %+v, err = %v", task, err)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		// Reuse the worker ID so only the attempt distinguishes the zombie.
		reclaimed, err := store.Claim(ctx, b.WorkerID)
		if err != nil || reclaimed == nil || reclaimed.ID != b.ID || reclaimed.WorkerID != b.WorkerID || reclaimed.Attempt <= b.Attempt {
			t.Fatalf("reclaim = %+v, err = %v", reclaimed, err)
		}
		if ok, err := store.Finish(ctx, *b, workflow.TaskSucceeded, insertResult); err != nil || ok {
			t.Fatalf("zombie finish = %v, err = %v", ok, err)
		}
		if err := store.Release(ctx, b.WorkerID); err != nil {
			t.Fatal(err)
		}
		if n, err := store.AbortPendingTasks(ctx, job); err != nil || n != 1 {
			t.Fatalf("aborted = %d, err = %v", n, err)
		}
		var succeeded, aborted string
		var attempt int64
		err = db.QueryRow(ctx, `SELECT a.status, b.status, r.attempt_id FROM eval_tasks a
			JOIN eval_results r USING (job_id, case_id, trial_idx)
			JOIN eval_tasks b ON b.job_id = a.job_id
			WHERE a.task_id = $1 AND b.task_id = $2 AND r.passed`, a.ID, b.ID).Scan(&succeeded, &aborted, &attempt)
		if err != nil || succeeded != workflow.TaskSucceeded || aborted != workflow.TaskAborted || attempt != a.Attempt {
			t.Fatalf("final states = %s, %s, result attempt = %d, err = %v", succeeded, aborted, attempt, err)
		}
	})

	t.Run("record blocks seal", func(t *testing.T) {
		locker := proxy.NewPGSetLocker(db)
		set := uuid.NewString()
		sealed := make(chan error, 1)
		err := locker.WithLock(ctx, set, false, func() error {
			go func() {
				sealed <- locker.WithLock(ctx, set, true, func() error { return nil })
			}()
			// Observe the waiting exclusive lock before releasing the shared lock.
			for {
				var waiting bool
				err := db.QueryRow(ctx, `SELECT EXISTS (
					SELECT FROM pg_locks r JOIN pg_locks s USING (locktype, database, classid, objid, objsubid)
					WHERE locktype = 'advisory' AND objid = hashtext($1)::oid
					AND r.mode = 'ShareLock' AND r.granted AND s.mode = 'ExclusiveLock' AND NOT s.granted
				)`, set).Scan(&waiting)
				if err != nil || waiting {
					return err
				}
				select {
				case err := <-sealed:
					t.Fatalf("seal returned while recording: %v", err)
				case <-time.After(10 * time.Millisecond):
				}
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := <-sealed; err != nil {
			t.Fatal(err)
		}
	})
}

func TestStorageIntegrationRedisQuota(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("TEST_REDIS_ADDR unset")
	}
	ctx := context.Background()
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()
	limiter := inference.RedisQuotaLimiter{Client: client}
	provider := uuid.NewString()
	for _, tc := range []struct {
		name           string
		limits         model.Limits
		cost, capacity int
	}{
		{"RPM", model.Limits{RPM: 60, TPM: 600}, 1, 60},
		{"TPM", model.Limits{RPM: 60, TPM: 60}, 2, 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer client.Del(ctx, "inference:quota:"+provider+":"+tc.name)
			reserve := func() time.Duration {
				t.Helper()
				wait, err := limiter.Reserve(ctx, provider, tc.name, tc.limits, tc.cost)
				if err != nil {
					t.Fatal(err)
				}
				return wait
			}
			for i := range tc.capacity {
				if wait := reserve(); wait != 0 {
					t.Fatalf("request %d within capacity: wait = %v", i+1, wait)
				}
			}
			wait := reserve()
			if wait <= 0 || wait > 2*time.Second {
				t.Fatalf("exhausted bucket: wait = %v", wait)
			}
			time.Sleep(wait)
			if wait := reserve(); wait != 0 {
				t.Fatalf("refilled bucket: wait = %v", wait)
			}
		})
	}
}
