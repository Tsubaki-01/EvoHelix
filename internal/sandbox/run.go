package sandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/httpstream"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/remotecommand"
)

func (p *Pool) waitPodReady(ctx context.Context, pod *v1.Pod) error {
	if isPodReady(pod) {
		return nil
	}
	for {
		changed := p.changes()
		var latest *v1.Pod
		var err error
		if p.lister != nil {
			latest, err = p.lister.Get(pod.Name)
		}
		if p.lister == nil || apierrors.IsNotFound(err) {
			latest, err = p.pods.Get(ctx, pod.Name, metav1.GetOptions{})
		}
		if err != nil {
			return err
		}
		if latest.Status.Phase == v1.PodFailed || latest.Status.Phase == v1.PodSucceeded {
			return fmt.Errorf("sandbox pod ended before ready: %s", latest.Status.Phase)
		}
		if isPodReady(latest) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// SanitizeFiles filters protected files and directories without changing the input paths.
func SanitizeFiles(files map[string]string, protected []string) map[string]string {
	clean := func(name string) string {
		return path.Clean(strings.ReplaceAll(name, `\`, "/"))
	}
	rules := make([]string, 0, len(protected))
	for _, rule := range protected {
		if rule != "" {
			rules = append(rules, clean(rule))
		}
	}
	filtered := make(map[string]string, len(files))
nextFile:
	for name, content := range files {
		p := clean(name)
		for _, rule := range rules {
			if p == rule || strings.HasPrefix(p, rule+"/") {
				continue nextFile
			}
		}
		filtered[name] = content
	}
	return filtered
}

func buildExecPayload(spec protocol.SandboxExecSpec, seconds float64) ([]byte, error) {
	return json.Marshal(struct {
		Files        map[string]string `json:"files"`
		OverlayFiles map[string]string `json:"overlay_files"`
		Command      []string          `json:"command"`
		Seconds      float64           `json:"seconds"`
	}{SanitizeFiles(spec.Files, spec.ProtectedPaths), spec.OverlayFiles, spec.Command, seconds})
}

// JSON escaping can expand a 256 KiB output to six times its raw size.
const execOutputLimit = 2 << 20

type execBuffer struct {
	data  []byte
	limit int
}

func (b *execBuffer) Write(p []byte) (int, error) {
	// Drain the stream even after reaching the capture limit.
	b.data = append(b.data, p[:min(len(p), b.limit-len(b.data))]...)
	return len(p), nil
}

func (p *Pool) execRaw(ctx context.Context, pod *v1.Pod, cmd []string, stdin []byte, limit int) ([]byte, []byte, error) {
	if p.execFn != nil {
		return p.execFn(ctx, pod, cmd, stdin, limit)
	}
	req := p.restAPI.Post().
		Resource("pods").
		Name(pod.Name).
		Namespace(p.cfg.Namespace).
		SubResource("exec")
	req.VersionedParams(&v1.PodExecOptions{
		Container: "sandbox",
		Command:   cmd,
		Stdin:     true,
		Stdout:    true,
		Stderr:    true,
	}, scheme.ParameterCodec)

	// Prefer modern WebSocket executor with automatic fallback to SPDY on older clusters.
	wsExec, err := remotecommand.NewWebSocketExecutor(p.restCfg, http.MethodGet, req.URL().String())
	if err != nil {
		return nil, nil, err
	}
	spdyExec, err := remotecommand.NewSPDYExecutor(p.restCfg, http.MethodPost, req.URL())
	if err != nil {
		return nil, nil, err
	}
	executor, err := remotecommand.NewFallbackExecutor(wsExec, spdyExec, func(err error) bool {
		return httpstream.IsUpgradeFailure(err) || httpstream.IsHTTPSProxyError(err)
	})
	if err != nil {
		return nil, nil, err
	}

	out, errOut := execBuffer{limit: limit}, execBuffer{limit: execOutputLimit}
	err = executor.StreamWithContext(ctx, remotecommand.StreamOptions{
		Stdin:  bytes.NewReader(stdin),
		Stdout: &out,
		Stderr: &errOut,
	})
	return out.data, errOut.data, err
}

func (p *Pool) execInPod(ctx context.Context, pod *v1.Pod, spec protocol.SandboxExecSpec, until time.Time) (protocol.SandboxExecResult, error) {
	seconds := time.Until(until).Seconds() - 0.25
	if seconds <= 0 {
		return protocol.SandboxExecResult{}, context.DeadlineExceeded
	}
	payload, err := buildExecPayload(spec, seconds)
	if err != nil {
		return protocol.SandboxExecResult{}, err
	}

	stdout, stderr, err := p.execRaw(ctx, pod, []string{"python", "/opt/evohelix/run.py"}, payload, execOutputLimit)
	if err != nil {
		return protocol.SandboxExecResult{}, fmt.Errorf("exec %s: %w: %s", pod.Name, err, stderr)
	}
	var res protocol.SandboxExecResult
	if err := json.Unmarshal(stdout, &res); err != nil {
		return res, err
	}
	res.Passed = !res.TimedOut && res.ExitCode == 0
	return res, nil
}

func (p *Pool) maxTimeoutSeconds() int {
	if p.cfg.MaxTimeoutSeconds <= 0 {
		return defaultMaxTimeoutSeconds
	}
	return p.cfg.MaxTimeoutSeconds
}

func (p *Pool) releasePod(ctx context.Context, pod *v1.Pod, timeout time.Duration) {
	releaseCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer stop()
	if err := p.deletePod(releaseCtx, pod); err != nil {
		slog.Warn("sandbox.delete_failed", "pod_uid", pod.UID, "error", err)
	}
}

func (p *Pool) leasePod(ctx context.Context, spec protocol.SandboxExecSpec, until time.Time) (*v1.Pod, bool, int, error) {
	start := time.Now()
	var pod *v1.Pod
	var waited bool
	var conflicts int
	var err error
	if p.cfg.Mode == "cold" {
		cold, buildErr := p.buildPodSpec(spec.Profile)
		if buildErr != nil {
			return nil, false, 0, buildErr
		}
		annotateLease(cold, spec, until.Add(time.Second))
		pod, err = p.pods.Create(ctx, cold, metav1.CreateOptions{})
	} else {
		pod, waited, conflicts, err = p.acquireWarmPod(ctx, spec, until.Add(time.Second))
	}
	if err != nil {
		return nil, false, 0, fmt.Errorf("acquire sandbox: %w", err)
	}
	slog.InfoContext(ctx, "sandbox.leased", "task_id", spec.ExecutionID, "pod_uid", pod.UID, "mode", p.cfg.Mode)
	if p.cfg.Mode == "cold" {
		if err := p.waitPodReady(ctx, pod); err != nil {
			p.releasePod(ctx, pod, 3*time.Second)
			return nil, false, 0, err
		}
	}

	p.acquireMS.WithLabelValues(p.cfg.Mode, strconv.FormatBool(waited)).Observe(float64(time.Since(start).Milliseconds()))
	return pod, waited, conflicts, nil
}

// Run leases a single-use sandbox Pod, runs the code assertion, and destroys the Pod on exit.
func (p *Pool) Run(ctx context.Context, spec protocol.SandboxExecSpec) (protocol.SandboxExecResult, error) {
	if len(spec.Command) == 0 {
		return protocol.SandboxExecResult{}, errors.New("sandbox requires an executable command")
	}
	start := time.Now()
	timeoutSec := spec.TimeoutSeconds
	if timeoutSec <= 0 {
		timeoutSec = 10
	}
	maxTimeout := time.Duration(p.maxTimeoutSeconds()) * time.Second
	until := start.Add(min(maxTimeout, time.Duration(timeoutSec)*time.Second))
	stepCtx, cancel := context.WithDeadline(ctx, until)
	defer cancel()

	pod, waited, conflicts, err := p.leasePod(stepCtx, spec, until)
	if err != nil {
		return protocol.SandboxExecResult{}, err
	}
	defer p.releasePod(ctx, pod, 3*time.Second)
	res, err := p.execInPod(stepCtx, pod, spec, until)
	if err != nil {
		return protocol.SandboxExecResult{}, err
	}
	res.UID = string(pod.UID)
	res.Mode = p.cfg.Mode
	res.Waited = waited
	res.CASConflicts = conflicts
	res.StartupMS = res.StartedMS - start.UnixMilli()

	slog.InfoContext(ctx, "sandbox.result",
		"task_id", spec.ExecutionID, "pod_uid", pod.UID, "exit_code", res.ExitCode,
		"startup_ms", res.StartupMS, "duration_ms", res.DurationMS, "timed_out", res.TimedOut,
	)
	if res.TimedOut {
		return res, errors.New("sandbox step timed out")
	}
	return res, nil
}
