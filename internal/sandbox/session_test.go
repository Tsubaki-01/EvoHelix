package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/prometheus/client_golang/prometheus"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type sessionPods struct {
	claimAPI
	deleted chan string
}

func (a *sessionPods) Create(ctx context.Context, pod *v1.Pod, opts metav1.CreateOptions) (*v1.Pod, error) {
	pod.Name = fmt.Sprint("pod-", len(a.created))
	pod.Status = readyPod(pod.Name, "python").Status
	return a.claimAPI.Create(ctx, pod, opts)
}

func (a *sessionPods) Delete(_ context.Context, name string, _ metav1.DeleteOptions) error {
	a.deleted <- name
	return nil
}

func sessionPool() (*Pool, *sessionPods) {
	api := &sessionPods{deleted: make(chan string, 2)}
	p := &Pool{cfg: Config{Mode: "cold"}, pods: api, acquireMS: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "test"}, []string{"mode", "waited"})}
	p.cfg.ensureDefaultProfile()
	return p, api
}

func TestSessionRouter(t *testing.T) {
	p, api := sessionPool()
	p.execFn = func(_ context.Context, pod *v1.Pod, cmd []string, in []byte, limit int) ([]byte, []byte, error) {
		switch cmd[len(cmd)-1] {
		case "init":
			if string(in) != `{"files":{"a":"old"}}` || pod.Annotations["evohelix.io/role"] != "explore" {
				t.Fatalf("init %s", in)
			}
			return []byte(`{"ok":true}`), nil, nil
		case "exec":
			var req struct {
				Command []string
				Seconds float64
			}
			if json.Unmarshal(in, &req) != nil || strings.Join(req.Command, " ") != "echo hi" || req.Seconds <= 0 || req.Seconds > 5 {
				t.Fatalf("exec %s", in)
			}
			return []byte(`{"stdout":"hi","stderr":"warn","exit_code":2}`), nil, nil
		case "export":
			return []byte(`{"files":{"a":"new"}}`), nil, nil
		default:
			if pod.Name == "pod-0" || !strings.Contains(string(in), `"overlay_files":{"hidden":"secret"}`) {
				t.Fatal("verification isolation")
			}
			return []byte(`{"exit_code":0}`), nil, nil
		}
	}
	r := NewSessionRouter(p, "http://worker/")
	spec := protocol.SandboxExecSpec{ExecutionID: "task/1", TimeoutSeconds: 5, Files: map[string]string{"a": "old", "hidden": "x"}, ProtectedPaths: []string{"hidden"}, OverlayFiles: map[string]string{"hidden": "secret"}}
	s, err := r.Start(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.ExecURL() != "http://worker/v2/sandbox/sessions/task%2F1/exec" || len(s.Token()) != 64 {
		t.Fatal("session credentials")
	}
	h := r.Handler()
	check := func(url, token, body string, want int) {
		t.Helper()
		req := httptest.NewRequest("POST", url, strings.NewReader(body))
		if token != "" {
			req.Header.Set(SandboxTokenHeader, token)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("got %d want %d", w.Code, want)
		}
		if want == 200 {
			var res protocol.SandboxSessionExecResponse
			if json.Unmarshal(w.Body.Bytes(), &res) != nil || res.Stdout != "hi" || res.Stderr != "warn" || res.ExitCode != 2 {
				t.Fatal(w.Body.String())
			}
		}
	}
	const body = `{"command":["echo","hi"],"timeout_seconds":900}`
	check(strings.Replace(s.ExecURL(), "task", "unknown", 1), "", body, 404)
	check(s.ExecURL(), "", body, 401)
	check(s.ExecURL(), strings.Repeat("z", 64), body, 401)
	check(s.ExecURL(), s.Token(), "{}", 400)
	check(s.ExecURL(), s.Token(), body, 200)
	files, err := s.Export(context.Background())
	if err != nil || files["a"] != "new" || s.ExecCount() != 1 {
		t.Fatal(files, err)
	}
	s.Close()
	check(s.ExecURL(), s.Token(), body, 404)
	select {
	case <-s.waitDeleted:
	case <-time.After(time.Second):
		t.Fatal("delete timeout")
	}
	if <-api.deleted != "pod-0" {
		t.Fatal("wrong pod")
	}
	spec.Command = []string{"verify"}
	spec.Files = files
	if _, err := p.Run(context.Background(), spec); err != nil {
		t.Fatal(err)
	}
}

func TestSessionCancellation(t *testing.T) {
	p, api := sessionPool()
	r := NewSessionRouter(p, "http://worker")
	spec := protocol.SandboxExecSpec{ExecutionID: "task/2"}
	p.execFn = func(context.Context, *v1.Pod, []string, []byte, int) ([]byte, []byte, error) {
		return nil, nil, errors.New("init failed")
	}
	if _, err := r.Start(context.Background(), spec); err == nil || len(api.deleted) != 1 {
		t.Fatal("init cleanup")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p.execFn = func(ctx context.Context, _ *v1.Pod, cmd []string, _ []byte, _ int) ([]byte, []byte, error) {
		if cmd[len(cmd)-1] == "init" {
			return []byte(`{"ok":true}`), nil, nil
		}
		cancel()
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
			t.Fatal("exec still running")
		}
		return nil, nil, ctx.Err()
	}
	s, err := r.Start(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("POST", s.ExecURL(), strings.NewReader(`{"command":["sleep"]}`))
	req.Header.Set(SandboxTokenHeader, s.Token())
	r.Handler().ServeHTTP(httptest.NewRecorder(), req)
	select {
	case <-s.waitDeleted:
	case <-time.After(time.Second):
		t.Fatal("lease cancellation leaked pod")
	}
}
