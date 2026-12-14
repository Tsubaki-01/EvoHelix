package runner

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

func TestHTTPRunner(t *testing.T) {
	for _, mode := range []string{protocol.EvalModeFull, protocol.EvalModePrefixFork} {
		t.Run(mode, func(t *testing.T) {
			req := protocol.InvokeRequest{ExecutionID: "t/2", JobID: "j", CaseID: "c", TrialIdx: 3, Mode: mode, Input: "question",
				ConfigModel: "m", ConfigPayload: json.RawMessage(`{"system":"s"}`), Budget: protocol.InvokeBudget{TimeoutSeconds: 3, MaxTurns: 5, MaxCostMicros: 20},
				InjectHeaders: map[string]string{"X-Execution-ID": "t/2"}}
			if mode == protocol.EvalModePrefixFork {
				req.PrefixHistory = []model.Message{{Role: "assistant", Content: "before"}}
			}
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var got protocol.InvokeRequest
				if err := json.NewDecoder(r.Body).Decode(&got); err != nil || !reflect.DeepEqual(req, got) ||
					r.Method != "POST" || r.URL.Path != "/v1/invoke" || r.Header.Get("Content-Type") != "application/json" {
					t.Errorf("invoke: %+v %v", got, err)
				}
				io.WriteString(w, `{"status":"ok","output":"done","artifacts":{"patch_files":{"a":"new"}}}`)
			}))
			defer s.Close()
			agent := HTTPRunner{Endpoint: s.URL + "/", HTTP: s.Client()}
			got, err := agent.Invoke(context.Background(), req)
			if err != nil || got.Status != "ok" || got.Output != "done" || got.Artifacts.PatchFiles["a"] != "new" {
				t.Fatalf("invoke = %+v, %v", got, err)
			}
		})
	}
}

func TestHTTPRunnerRejectsOversize(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"status":"ok"}`+strings.Repeat(" ", 16<<20))
	}))
	defer srv.Close()
	_, err := (HTTPRunner{Endpoint: srv.URL}).Invoke(context.Background(), protocol.InvokeRequest{})
	if err == nil || !strings.Contains(err.Error(), "too large") {
		t.Fatal(err)
	}
}

func TestHTTPRunnerRejectsBadResponses(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
	}{{502, `{"status":"ok"}`}, {200, "{"}, {200, "{}"}} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(tc.status)
			io.WriteString(w, tc.body)
		}))
		_, err := (HTTPRunner{Endpoint: s.URL, HTTP: s.Client()}).Invoke(context.Background(), protocol.InvokeRequest{})
		s.Close()
		if err == nil {
			t.Errorf("accepted %d %q", tc.status, tc.body)
		}
	}
}

func TestHTTPRunnerBudgetCancelsAgent(t *testing.T) {
	stopped := make(chan struct{})
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
		close(stopped)
	}))
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := (HTTPRunner{Endpoint: s.URL, HTTP: s.Client()}).Invoke(ctx, protocol.InvokeRequest{Budget: protocol.InvokeBudget{TimeoutSeconds: 1}})
	if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		t.Fatalf("err=%v parent=%v", err, ctx.Err())
	}
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("agent still running")
	}
}

func TestRunWithLease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	failure := errors.New("renew unavailable")
	if lost, err := RunWithLease(ctx, 0, nil, func(work context.Context) error {
		if work != ctx {
			t.Fatal("changed context without a lease")
		}
		return failure
	}); lost || !errors.Is(err, failure) {
		t.Fatalf("lost=%v err=%v", lost, err)
	}
	for _, renewErr := range []error{nil, failure} {
		lost, err := RunWithLease(ctx, time.Millisecond, func(context.Context) (bool, error) { return false, renewErr }, func(work context.Context) error {
			<-work.Done()
			return work.Err()
		})
		if lost != (renewErr == nil) || ctx.Err() != nil || (renewErr != nil && !errors.Is(err, renewErr)) {
			t.Fatalf("lost=%t err=%v parent=%v", lost, err, ctx.Err())
		}
	}
	started, stopped := make(chan struct{}), make(chan struct{})
	renewals := 0
	lost, err := RunWithLease(ctx, time.Millisecond, func(c context.Context) (bool, error) {
		renewals++
		if renewals == 1 {
			return true, nil
		}
		close(started)
		<-c.Done()
		close(stopped)
		return false, c.Err()
	}, func(work context.Context) error {
		select {
		case <-started:
			return nil
		case <-work.Done():
			return work.Err()
		}
	})
	if lost || err != nil || ctx.Err() != nil {
		t.Fatalf("lost=%t err=%v", lost, err)
	}
	select {
	case <-stopped:
	default:
		t.Fatal("renewal outlived work")
	}
}
