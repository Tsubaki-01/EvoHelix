package workflow

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/jackc/pgx/v5/pgproto3"
)

func TestLeaseHeartbeats(t *testing.T) {
	store := metricStore(t, func(query string, b *pgproto3.Backend) {
		q := strings.Join(strings.Fields(query), " ")
		if strings.Contains(q, "UPDATE eval_tasks") && !strings.Contains(q, "heartbeat_at = now()") {
			t.Errorf("missing heartbeat: %s", q)
		}
		switch {
		case strings.HasPrefix(q, "WITH"), strings.HasPrefix(q, "SELECT"):
			if !strings.Contains(q, "JOIN eval_jobs j ON j.job_id = ") || !strings.Contains(q, "FOR UPDATE OF t") {
				t.Errorf("expected joined task with task-only lock: %s", q)
			}
			sendRow(b, []string{"task", "job", "case", "stable", "worker", "3", "1", "0", "{}", "{}", "2", "prefix_fork", "t"})
		case strings.HasPrefix(q, "UPDATE eval_tasks t SET lease_expire_at"):
			for _, part := range []string{
				"make_interval(secs => '45.5'", "task_id = 'task'", "attempt_id = '3'", "current_step = '1'",
				"worker_id = 'worker'", "status = 'RUNNING'", "lease_expire_at > clock_timestamp()",
			} {
				if !strings.Contains(q, part) {
					t.Errorf("renew missing %q: %s", part, q)
				}
			}
		}
		b.Send(&pgproto3.CommandComplete{CommandTag: []byte("UPDATE 1")})
	})
	ctx := context.Background()
	task, err := store.Claim(ctx, "worker")
	if err != nil || task == nil || task.TrialIdx != 2 || task.Mode != protocol.EvalModePrefixFork || !task.IsSealed {
		t.Fatalf("claim: %v %v", task, err)
	}
	if ok, err := store.RenewLease(ctx, *task, 45500*time.Millisecond); !ok || err != nil {
		t.Fatalf("renew: %v %v", ok, err)
	}
	if ok, err := store.Advance(ctx, *task, task.StateJSON); !ok || err != nil {
		t.Fatalf("advance: %v %v", ok, err)
	}
	resumed, err := store.Resume(ctx, protocol.InferenceReply{}, "worker", func(task Task, _ protocol.InferenceReply) (json.RawMessage, string) {
		return task.StateJSON, ""
	})
	if err != nil || resumed == nil || resumed.TrialIdx != 2 || resumed.Mode != protocol.EvalModePrefixFork || !resumed.IsSealed {
		t.Fatalf("resume: %v %v", resumed, err)
	}
}

func TestRenewLeaseInvalidTTL(t *testing.T) {
	store := metricStore(t, func(query string, b *pgproto3.Backend) {
		t.Errorf("unexpected query: %s", query)
		b.Send(&pgproto3.CommandComplete{CommandTag: []byte("UPDATE 0")})
	})
	for _, ttl := range []time.Duration{0, -time.Second} {
		if ok, err := store.RenewLease(context.Background(), Task{}, ttl); ok || err == nil {
			t.Fatalf("ttl=%v: %v %v", ttl, ok, err)
		}
	}
}

func TestAbortPendingTasks(t *testing.T) {
	store := metricStore(t, func(query string, b *pgproto3.Backend) {
		q := strings.Join(strings.Fields(query), " ")
		if !strings.HasSuffix(q, "WHERE job_id = 'job' AND status = 'PENDING'") {
			t.Errorf("unexpected abort predicate: %s", q)
		}
		for _, part := range []string{
			"status = 'ABORTED'", "worker_id = NULL", "lease_expire_at = NULL",
			"wait_id = NULL", "wait_request = NULL", "wait_deadline = NULL", "published = false",
		} {
			if !strings.Contains(q, part) {
				t.Errorf("abort missing %q: %s", part, q)
			}
		}
		b.Send(&pgproto3.CommandComplete{CommandTag: []byte("UPDATE 4")})
	})
	if n, err := store.AbortPendingTasks(context.Background(), "job"); n != 4 || err != nil {
		t.Fatalf("abort: %d %v", n, err)
	}
}
