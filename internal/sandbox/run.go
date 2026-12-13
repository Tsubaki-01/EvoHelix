package sandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/remotecommand"
)

func (p *Pool) waitPodReady(ctx context.Context, pod *v1.Pod) error {
	for !isPodReady(pod) {
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-p.notify:
			timer.Stop()
		case <-timer.C:
		}
		latest, err := p.pods.Get(ctx, pod.Name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if latest.Status.Phase == v1.PodFailed || latest.Status.Phase == v1.PodSucceeded {
			return fmt.Errorf("sandbox pod ended before ready: %s", latest.Status.Phase)
		}
		pod = latest
	}
	return nil
}

func (p *Pool) execInPod(ctx context.Context, pod *v1.Pod, spec protocol.SandboxExecSpec, until time.Time) (protocol.SandboxExecResult, error) {
	req := p.restAPI.Post().
		Resource("pods").
		Name(pod.Name).
		Namespace(p.cfg.Namespace).
		SubResource("exec")
	req.VersionedParams(&v1.PodExecOptions{
		Container: "sandbox",
		Command:   []string{"python", "/opt/evohelix/run.py"},
		Stdin:     true,
		Stdout:    true,
		Stderr:    true,
	}, scheme.ParameterCodec)

	// Prefer modern WebSocket executor with automatic fallback to SPDY on older clusters.
	wsExec, err := remotecommand.NewWebSocketExecutor(p.restCfg, http.MethodGet, req.URL().String())
	if err != nil {
		return protocol.SandboxExecResult{}, err
	}
	spdyExec, err := remotecommand.NewSPDYExecutor(p.restCfg, http.MethodPost, req.URL())
	if err != nil {
		return protocol.SandboxExecResult{}, err
	}
	executor, err := remotecommand.NewFallbackExecutor(wsExec, spdyExec, func(err error) bool { return err != nil })
	if err != nil {
		return protocol.SandboxExecResult{}, err
	}

	seconds := time.Until(until).Seconds() - 0.25
	if seconds <= 0 {
		return protocol.SandboxExecResult{}, context.DeadlineExceeded
	}
	payload, err := json.Marshal(struct {
		Files        map[string]string `json:"files"`
		OverlayFiles map[string]string `json:"overlay_files"`
		Command      []string          `json:"command"`
		Seconds      float64           `json:"seconds"`
	}{spec.Files, spec.OverlayFiles, spec.Command, seconds})
	if err != nil {
		return protocol.SandboxExecResult{}, err
	}

	var stdout, stderr bytes.Buffer
	err = executor.StreamWithContext(ctx, remotecommand.StreamOptions{
		Stdin:  bytes.NewReader(payload),
		Stdout: &stdout,
		Stderr: &stderr,
	})
	if err != nil {
		return protocol.SandboxExecResult{}, fmt.Errorf("exec %s: %w: %s", pod.Name, err, stderr.String())
	}
	var res protocol.SandboxExecResult
	if err := json.Unmarshal(stdout.Bytes(), &res); err != nil {
		return res, err
	}
	res.Passed = !res.TimedOut && res.ExitCode == 0
	return res, nil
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
	until := start.Add(min(29*time.Second, time.Duration(timeoutSec)*time.Second))
	stepCtx, cancel := context.WithDeadline(ctx, until)
	defer cancel()

	var pod *v1.Pod
	var waited bool
	var conflicts int
	var err error
	if p.cfg.Mode == "cold" {
		cold, buildErr := p.buildPodSpec(spec.Profile)
		if buildErr != nil {
			return protocol.SandboxExecResult{}, buildErr
		}
		annotateLease(cold, spec, until.Add(time.Second))
		pod, err = p.pods.Create(stepCtx, cold, metav1.CreateOptions{})
	} else {
		pod, waited, conflicts, err = p.acquireWarmPod(stepCtx, spec, until.Add(time.Second))
	}
	if err != nil {
		return protocol.SandboxExecResult{}, fmt.Errorf("acquire sandbox: %w", err)
	}
	defer func() {
		releaseCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer stop()
		if err := p.deletePod(releaseCtx, pod); err != nil {
			slog.Warn("sandbox.delete_failed", "pod_uid", pod.UID, "error", err)
		}
	}()

	slog.InfoContext(ctx, "sandbox.leased", "task_id", spec.ExecutionID, "pod_uid", pod.UID, "mode", p.cfg.Mode)
	if p.cfg.Mode == "cold" {
		if err := p.waitPodReady(stepCtx, pod); err != nil {
			return protocol.SandboxExecResult{}, err
		}
	}

	p.acquireMS.WithLabelValues(p.cfg.Mode, strconv.FormatBool(waited)).Observe(float64(time.Since(start).Milliseconds()))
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
