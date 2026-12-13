package sandbox

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/prometheus/client_golang/prometheus"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

func TestAcquireMetrics(t *testing.T) {
	for _, mode := range []string{"warm", "cold"} {
		t.Run(mode, func(t *testing.T) {
			var updates atomic.Int64
			var execCalls atomic.Int64
			pod := v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod", Namespace: "test", UID: "uid", ResourceVersion: "1"}, Status: v1.PodStatus{Conditions: []v1.PodCondition{{Type: v1.PodReady, Status: v1.ConditionTrue}}}}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch {
				case strings.HasSuffix(r.URL.Path, "/exec"):
					execCalls.Add(1)
					http.Error(w, "exec unavailable", http.StatusBadRequest)
				case r.Method == "PUT" && updates.Add(1) == 1:
					w.WriteHeader(http.StatusConflict)
					_ = json.NewEncoder(w).Encode(metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}, Status: "Failure", Reason: metav1.StatusReasonConflict, Code: 409})
				case r.Method == "GET" && strings.HasSuffix(r.URL.Path, "/pods"):
					_ = json.NewEncoder(w).Encode(v1.PodList{Items: []v1.Pod{pod}})
				case r.Method == "DELETE":
					_ = json.NewEncoder(w).Encode(metav1.Status{Status: "Success"})
				default:
					_ = json.NewEncoder(w).Encode(pod)
				}
			}))
			defer server.Close()
			cfg := &rest.Config{Host: server.URL}
			client, err := kubernetes.NewForConfig(cfg)
			if err != nil {
				t.Fatal(err)
			}
			pool := NewPool(client, cfg, client.CoreV1().RESTClient(), Config{Mode: mode, Namespace: "test"})
			reg := prometheus.NewRegistry()
			pool.RegisterMetrics(reg)
			spec := protocol.SandboxExecSpec{ExecutionID: "task", Command: []string{"true"}, TimeoutSeconds: 2}
			if mode == "warm" {
				_, waited, conflicts, err := pool.acquireWarmPod(context.Background(), spec, time.Now().Add(time.Second))
				if err != nil || !waited || conflicts != 1 {
					t.Fatalf("waited=%v conflicts=%d err=%v", waited, conflicts, err)
				}
			}
			// Exec fails after acquisition: the histogram must already have been recorded.
			if _, err := pool.Run(context.Background(), spec); err == nil {
				t.Fatal("expected exec error")
			}
			if execCalls.Load() == 0 {
				t.Fatal("did not reach exec")
			}
			families, err := reg.Gather()
			if err != nil {
				t.Fatal(err)
			}
			foundAcquire, foundConflicts, foundPods := false, false, false
			for _, f := range families {
				switch f.GetName() {
				case "evohelix_sandbox_acquire_ms":
					foundAcquire = true
					if len(f.Metric) != 1 || f.Metric[0].GetHistogram().GetSampleCount() != 1 {
						t.Fatalf("histogram=%v", f)
					}
					labels := map[string]string{}
					for _, l := range f.Metric[0].Label {
						labels[l.GetName()] = l.GetValue()
					}
					if labels["mode"] != mode || labels["waited"] != "false" {
						t.Fatalf("labels=%v", labels)
					}
				case "evohelix_sandbox_cas_conflicts_total":
					foundConflicts = true
					want := float64(0)
					if mode == "warm" {
						want = 1
					}
					if f.Metric[0].GetCounter().GetValue() != want {
						t.Fatalf("conflicts=%v", f)
					}
				case "evohelix_sandbox_pods":
					foundPods = len(f.Metric) == 4
				}
			}
			if !foundAcquire || !foundConflicts || !foundPods {
				t.Fatalf("missing metrics: %v %v %v", foundAcquire, foundConflicts, foundPods)
			}
		})
	}
}

func TestLeaseTags(t *testing.T) {
	pod := &v1.Pod{}
	until := time.Unix(123, 456)
	annotateLease(pod, protocol.SandboxExecSpec{ExecutionID: "job/1", LeaseTags: map[string]string{"custom": "x"}}, until)
	if pod.Annotations[leaseTaskKey] != "job/1" || pod.Annotations[leaseUntilKey] != until.UTC().Format(time.RFC3339Nano) || pod.Annotations["custom"] != "x" {
		t.Fatalf("annotations = %v", pod.Annotations)
	}
}
