package sandbox

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	corev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	listersv1 "k8s.io/client-go/listers/core/v1"
)

// All contenders see the same informer snapshot until the round is complete.
type podSnapshot struct {
	listersv1.PodNamespaceLister
	items []*v1.Pod
}

func (s *podSnapshot) List(labels.Selector) ([]*v1.Pod, error) { return s.items, nil }

func (s *podSnapshot) Get(name string) (*v1.Pod, error) {
	for _, pod := range s.items {
		if pod.Name == name {
			return pod, nil
		}
	}
	return nil, apierrors.NewNotFound(v1.Resource("pods"), name)
}

func TestPoolChangeWakesAllWaiters(t *testing.T) {
	p := &Pool{notify: make(chan struct{})}
	first, second := p.changes(), p.changes()
	p.signal(nil)
	for _, ch := range []<-chan struct{}{first, second} {
		select {
		case <-ch:
		default:
			t.Fatal("waiter missed a pod change")
		}
	}
	select {
	case <-p.changes():
		t.Fatal("new waiter received an old change")
	default:
	}
}

func TestWaitPodReadyUsesInformer(t *testing.T) {
	p := &Pool{lister: &podSnapshot{items: []*v1.Pod{readyPod("p", "python")}}}
	pod := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p"}}
	if err := p.waitPodReady(context.Background(), pod); err != nil {
		t.Fatal(err)
	}
}

type claimAPI struct {
	corev1.PodInterface
	mu        sync.Mutex
	claimed   map[string]bool
	conflicts int
	created   []*v1.Pod
	deleted   string
	createErr error
}

func (a *claimAPI) Update(_ context.Context, pod *v1.Pod, _ metav1.UpdateOptions) (*v1.Pod, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.claimed[pod.Name] {
		a.conflicts++
		return nil, apierrors.NewConflict(v1.Resource("pods"), pod.Name, errors.New("stale resourceVersion"))
	}
	a.claimed[pod.Name] = true
	return pod, nil
}

func (a *claimAPI) Create(_ context.Context, pod *v1.Pod, _ metav1.CreateOptions) (*v1.Pod, error) {
	a.created = append(a.created, pod)
	return pod, a.createErr
}

func TestReconcileContinuesOnCreateError(t *testing.T) {
	api := &claimAPI{createErr: errors.New("create failed")}
	p := &Pool{cfg: Config{Capacity: 3, Profiles: map[string]string{"python": "image"}}, pods: api, lister: &podSnapshot{items: []*v1.Pod{readyPod("p", "python")}}}
	if err := p.Reconcile(context.Background()); !errors.Is(err, api.createErr) || len(api.created) != 2 || p.ready.Load() != 1 || p.start.Load() != 0 {
		t.Fatalf("reconcile: %v created=%d ready=%d starting=%d", err, len(api.created), p.ready.Load(), p.start.Load())
	}
}

func TestSandboxMaxTimeout(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  int
	}{{"", 600}, {"90", 90}, {"0", 0}, {"-1", 0}, {"bad", 0}} {
		t.Setenv("SANDBOX_MAX_TIMEOUT_SECONDS", tc.value)
		cfg, err := ConfigFromEnv()
		if (err != nil) != (tc.want == 0) || cfg.MaxTimeoutSeconds != tc.want {
			t.Errorf("max timeout %q: got %d, %v", tc.value, cfg.MaxTimeoutSeconds, err)
		}
	}
}

func TestRunTimeout(t *testing.T) {
	for _, tc := range []struct {
		maximum, requested, want int
	}{{0, 900, 600}, {120, 90, 90}, {60, 90, 60}, {60, 0, 10}} {
		api := &claimAPI{createErr: errors.New("stop after lease annotation")}
		p := &Pool{cfg: Config{Mode: "cold", MaxTimeoutSeconds: tc.maximum}, pods: api}
		p.cfg.ensureDefaultProfile()
		spec := protocol.SandboxExecSpec{Command: []string{"true"}, TimeoutSeconds: tc.requested}
		start := time.Now()
		if _, err := p.Run(context.Background(), spec); !errors.Is(err, api.createErr) {
			t.Fatal(err)
		}
		until, err := time.Parse(time.RFC3339Nano, api.created[0].Annotations[leaseUntilKey])
		if err != nil {
			t.Fatal(err)
		}
		lease := time.Duration(tc.want+1) * time.Second
		if until.Before(start.Add(lease)) || until.After(time.Now().Add(lease)) {
			t.Errorf("maximum=%d requested=%d: got lease %v, want %v", tc.maximum, tc.requested, until.Sub(start), lease)
		}
	}
}

func readyPod(name, profile string) *v1.Pod {
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"evohelix.io/profile": profile}, ResourceVersion: "1"},
		Status:     v1.PodStatus{Conditions: []v1.PodCondition{{Type: v1.PodReady, Status: v1.ConditionTrue}}},
	}
}

func TestRandomWarmClaims(t *testing.T) {
	t.Setenv("SANDBOX_PROFILES", "")
	const rounds = 100
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cfg, err := ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	snapshot := &podSnapshot{}
	for i := range 4 {
		snapshot.items = append(snapshot.items, readyPod(fmt.Sprint(i), "python"))
	}
	compare := func(random bool) int {
		total := 0
		for range rounds {
			api := &claimAPI{claimed: make(map[string]bool)}
			p := &Pool{cfg: cfg, lister: snapshot, pods: api}
			start := make(chan struct{})
			var wg sync.WaitGroup
			for i := range 4 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					spec := protocol.SandboxExecSpec{ExecutionID: fmt.Sprint(i)}
					until := time.Now().Add(time.Minute)
					if random {
						pod, _, _, err := p.acquireWarmPod(ctx, spec, until)
						if err != nil || pod.Annotations[leaseTaskKey] != spec.ExecutionID {
							t.Errorf("claim %d: %v", i, err)
						}
						return
					}
					for _, pod := range snapshot.items {
						candidate := pod.DeepCopy()
						annotateLease(candidate, spec, until)
						if _, err := api.Update(ctx, candidate, metav1.UpdateOptions{}); err == nil {
							return
						}
					}
				}()
			}
			close(start)
			wg.Wait()
			if len(api.claimed) != 4 {
				t.Fatalf("claimed=%d", len(api.claimed))
			}
			total += api.conflicts
		}
		return total
	}
	first, random := compare(false), compare(true)
	t.Logf("rounds=%d pods=4 claimants=4 claims=%d index0_409=%d random_409=%d reduction=%.1f%%", rounds, rounds*4, first, random, 100*(1-float64(random)/float64(first)))
	if first != 6*rounds || random >= first {
		t.Fatal("random offset did not reduce conflicts")
	}
}

func TestSandboxProfiles(t *testing.T) {
	t.Setenv("SANDBOX_MODE", "warm")
	t.Setenv("SANDBOX_IMAGE", "python:local")
	t.Setenv("SANDBOX_CAPACITY", "2")
	t.Setenv("SANDBOX_PROFILES", `{"node":"node:local"}`)
	t.Setenv("SANDBOX_RUNTIME_CLASS", "gvisor")
	cfg, err := ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	api := &claimAPI{claimed: make(map[string]bool)}
	snapshot := &podSnapshot{items: []*v1.Pod{readyPod("node", "node"), readyPod("python", "python")}}
	p := &Pool{cfg: cfg, pods: api, lister: snapshot}
	for _, name := range []string{"", "node"} {
		pod, err := p.buildPodSpec(name)
		if err != nil {
			t.Fatal(err)
		}
		profile := name
		if profile == "" {
			profile = "python"
		}
		if pod.Spec.RuntimeClassName == nil || *pod.Spec.RuntimeClassName != "gvisor" || pod.Labels[profileLabel] != profile || pod.Spec.Containers[0].Image != profile+":local" {
			t.Fatalf("profile=%q pod=%+v", profile, pod)
		}
	}
	if _, err := p.buildPodSpec("unknown"); err == nil {
		t.Fatal("accepted unknown image profile")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := p.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for _, pod := range api.created {
		counts[pod.Labels[profileLabel]]++
	}
	if counts["node"] != 1 || counts["python"] != 1 {
		t.Fatalf("replenished=%v", counts)
	}
	snapshot.items = append(snapshot.items, api.created...)
	if err := p.Reconcile(ctx); err != nil || len(api.created) != 2 {
		t.Fatalf("starting pods double-counted: %v created=%d", err, len(api.created))
	}
	for _, id := range []string{"python", "node"} {
		spec := protocol.SandboxExecSpec{ExecutionID: id, Profile: id}
		pod, _, conflicts, err := p.acquireWarmPod(ctx, spec, time.Now().Add(time.Minute))
		if err != nil || conflicts != 0 || pod.Name != id {
			t.Fatalf("claim %s pod=%v conflicts=%d err=%v", id, pod, conflicts, err)
		}
	}
	if _, _, _, err := p.acquireWarmPod(ctx, protocol.SandboxExecSpec{Profile: "unknown"}, time.Now()); err == nil || ctx.Err() != nil {
		t.Fatalf("unknown warm profile: %v", err)
	}
	t.Logf("runtime=gvisor profiles=%v replenished=%v cross_profile_claims=0", cfg.Profiles, counts)
}

func (a *claimAPI) Delete(_ context.Context, name string, _ metav1.DeleteOptions) error {
	a.deleted = name
	return nil
}

func TestReconcileReplacesStuckPod(t *testing.T) {
	pod := readyPod("stuck", "python")
	pod.Status = v1.PodStatus{Phase: v1.PodPending}
	pod.CreationTimestamp = metav1.NewTime(time.Now().Add(-3 * time.Minute))
	api := &claimAPI{}
	p := &Pool{cfg: Config{Capacity: 1, Profiles: map[string]string{"python": "image"}}, pods: api, lister: &podSnapshot{items: []*v1.Pod{pod}}}
	if err := p.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if api.deleted != pod.Name || len(api.created) != 1 || p.del.Load() != 1 {
		t.Fatalf("deleted=%q created=%d deleting=%d", api.deleted, len(api.created), p.del.Load())
	}
}
