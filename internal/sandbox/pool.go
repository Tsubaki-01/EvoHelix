// Package sandbox manages a Kubernetes Warm Pod Pool backed by a SharedInformer
// cache, optimistic-concurrency leasing, strict container hardening, and TTL reaping.
package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/prometheus/client_golang/prometheus"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	corev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	listersv1 "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
)

const (
	labelSelector  = "app=evohelix-sandbox"
	profileLabel   = "evohelix.io/profile"
	defaultProfile = "python"
	leaseTaskKey   = "evohelix.io/task"
	leaseUntilKey  = "evohelix.io/lease-until"

	stuckPodTimeout          = 2 * time.Minute
	defaultMaxTimeoutSeconds = 600
)

// Config holds explicit K8s sandbox pool settings.
type Config struct {
	Namespace         string
	Image             string
	Mode              string // "warm" or "cold"
	Capacity          int
	MaxTimeoutSeconds int
	RuntimeClassName  string
	Profiles          map[string]string
}

func ConfigFromEnv() (Config, error) {
	capacity, err := platform.EnvInt("SANDBOX_CAPACITY", 4)
	if err != nil || capacity < 0 {
		return Config{}, errors.New("SANDBOX_CAPACITY must be a nonnegative integer")
	}
	maxTimeout, err := platform.EnvInt("SANDBOX_MAX_TIMEOUT_SECONDS", defaultMaxTimeoutSeconds)
	if err != nil || maxTimeout <= 0 {
		return Config{}, errors.New("SANDBOX_MAX_TIMEOUT_SECONDS must be a positive integer")
	}
	mode := platform.Env("SANDBOX_MODE", "warm")
	if mode != "warm" && mode != "cold" {
		return Config{}, errors.New("SANDBOX_MODE must be warm or cold")
	}
	cfg := Config{
		Namespace:         platform.Env("SANDBOX_NAMESPACE", "evohelix-sandboxes"),
		Image:             platform.Env("SANDBOX_IMAGE", "evohelix/sandbox:local"),
		Mode:              mode,
		Capacity:          capacity,
		MaxTimeoutSeconds: maxTimeout,
		RuntimeClassName:  platform.Env("SANDBOX_RUNTIME_CLASS", ""),
	}
	if raw := platform.Env("SANDBOX_PROFILES", ""); raw != "" {
		if err := json.Unmarshal([]byte(raw), &cfg.Profiles); err != nil {
			return Config{}, fmt.Errorf("SANDBOX_PROFILES: %w", err)
		}
	}
	cfg.ensureDefaultProfile()
	return cfg, nil
}

func (cfg *Config) ensureDefaultProfile() {
	if _, ok := cfg.Profiles[defaultProfile]; ok {
		return
	}
	profiles := map[string]string{defaultProfile: cfg.Image}
	maps.Copy(profiles, cfg.Profiles)
	cfg.Profiles = profiles
}

func (cfg Config) resolveProfile(profile string) (string, string, error) {
	if profile == "" {
		profile = defaultProfile
	}
	image, ok := cfg.Profiles[profile]
	if !ok {
		return "", "", fmt.Errorf("unknown sandbox profile %q", profile)
	}
	return profile, image, nil
}

// Pool coordinates single-use isolated sandbox Pods via a local Informer cache.
type Pool struct {
	execFn    func(context.Context, *v1.Pod, []string, []byte, int) ([]byte, []byte, error)
	clientset kubernetes.Interface
	pods      corev1.PodInterface
	lister    listersv1.PodNamespaceLister
	restCfg   *rest.Config
	restAPI   rest.Interface
	cfg       Config

	notifyMu     sync.Mutex
	notify       chan struct{}
	ready        atomic.Int64
	start        atomic.Int64
	leased       atomic.Int64
	del          atomic.Int64
	casConflicts atomic.Int64
	acquireMS    *prometheus.HistogramVec
}

func OpenFromEnv(ctx context.Context, reg prometheus.Registerer) (*Pool, error) {
	cfg, err := ConfigFromEnv()
	if err != nil {
		return nil, err
	}
	p, err := Open(cfg)
	if err != nil {
		return nil, err
	}
	if err := p.Start(ctx); err != nil {
		return nil, err
	}
	p.RegisterMetrics(reg)
	return p, nil
}

// Open connects to the in-cluster or default kubeconfig Kubernetes API.
func Open(cfg Config) (*Pool, error) {
	restCfg, err := rest.InClusterConfig()
	if errors.Is(err, rest.ErrNotInCluster) {
		restCfg, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
			clientcmd.NewDefaultClientConfigLoadingRules(), nil,
		).ClientConfig()
	}
	if err != nil {
		return nil, err
	}
	restCfg.QPS = 50
	restCfg.Burst = 100
	clientset, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return nil, err
	}
	return NewPool(clientset, restCfg, clientset.CoreV1().RESTClient(), cfg), nil
}

// NewPool creates a Pool from an explicit Kubernetes client (real or fake).
func NewPool(clientset kubernetes.Interface, restCfg *rest.Config, restAPI rest.Interface, cfg Config) *Pool {
	cfg.ensureDefaultProfile()
	if cfg.Mode == "" {
		cfg.Mode = "warm"
	}
	p := &Pool{
		clientset: clientset,
		pods:      clientset.CoreV1().Pods(cfg.Namespace),
		restCfg:   restCfg,
		restAPI:   restAPI,
		cfg:       cfg,
		notify:    make(chan struct{}),
		acquireMS: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "evohelix_sandbox_acquire_ms", Help: "Sandbox acquisition and readiness latency in milliseconds.", Buckets: []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 20000}}, []string{"mode", "waited"}),
	}
	p.cfg.MaxTimeoutSeconds = p.maxTimeoutSeconds()
	return p
}

// Start launches the namespace/label-scoped SharedInformer and waits for initial cache sync.
func (p *Pool) Start(ctx context.Context) error {
	factory := informers.NewSharedInformerFactoryWithOptions(
		p.clientset,
		30*time.Second,
		informers.WithNamespace(p.cfg.Namespace),
		informers.WithTweakListOptions(func(opts *metav1.ListOptions) {
			opts.LabelSelector = labelSelector
		}),
	)
	informer := factory.Core().V1().Pods()
	p.lister = informer.Lister().Pods(p.cfg.Namespace)

	_, err := informer.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    p.signal,
		UpdateFunc: func(_, next any) { p.signal(next) },
		DeleteFunc: p.signal,
	})
	if err != nil {
		return err
	}

	factory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), informer.Informer().HasSynced) {
		return fmt.Errorf("sandbox informer cache sync failed: %w", ctx.Err())
	}
	return nil
}

func (p *Pool) listPods(ctx context.Context) ([]*v1.Pod, error) {
	if p.lister != nil {
		return p.lister.List(labels.Everything())
	}
	list, err := p.pods.List(ctx, metav1.ListOptions{LabelSelector: labelSelector})
	if err != nil {
		return nil, err
	}
	out := make([]*v1.Pod, len(list.Items))
	for i := range list.Items {
		out[i] = &list.Items[i]
	}
	return out, nil
}

func (p *Pool) buildPodSpec(profile string) (*v1.Pod, error) {
	profile, image, err := p.cfg.resolveProfile(profile)
	if err != nil {
		return nil, err
	}
	falseVal := false
	trueVal := true
	uid := int64(1000)
	tmpLimit := resource.MustParse("64Mi")

	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: "eval-",
			Labels:       map[string]string{"app": "evohelix-sandbox", profileLabel: profile},
		},
		Spec: v1.PodSpec{
			RestartPolicy:                v1.RestartPolicyNever,
			AutomountServiceAccountToken: &falseVal,
			SecurityContext: &v1.PodSecurityContext{
				RunAsNonRoot: &trueVal,
				RunAsUser:    &uid,
				RunAsGroup:   &uid,
				SeccompProfile: &v1.SeccompProfile{
					Type: v1.SeccompProfileTypeRuntimeDefault,
				},
			},
			Volumes: []v1.Volume{{
				Name: "tmp",
				VolumeSource: v1.VolumeSource{
					EmptyDir: &v1.EmptyDirVolumeSource{SizeLimit: &tmpLimit},
				},
			}},
			Containers: []v1.Container{{
				Name:            "sandbox",
				Image:           image,
				ImagePullPolicy: v1.PullIfNotPresent,
				VolumeMounts:    []v1.VolumeMount{{Name: "tmp", MountPath: "/tmp"}},
				SecurityContext: &v1.SecurityContext{
					AllowPrivilegeEscalation: &falseVal,
					ReadOnlyRootFilesystem:   &trueVal,
					Capabilities:             &v1.Capabilities{Drop: []v1.Capability{"ALL"}},
				},
			}},
		},
	}
	if rc := p.cfg.RuntimeClassName; rc != "" {
		pod.Spec.RuntimeClassName = &rc
	}
	return pod, nil
}

func isPodReady(pod *v1.Pod) bool {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == v1.PodReady {
			return cond.Status == v1.ConditionTrue
		}
	}
	return false
}

func (p *Pool) deletePod(ctx context.Context, pod *v1.Pod) error {
	zero := int64(0)
	err := p.pods.Delete(ctx, pod.Name, metav1.DeleteOptions{
		Preconditions:      &metav1.Preconditions{UID: &pod.UID},
		GracePeriodSeconds: &zero,
	})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// Reconcile sweeps terminated or TTL-expired pods and maintains warm idle capacity.
func (p *Pool) Reconcile(ctx context.Context) error {
	pods, err := p.listPods(ctx)
	if err != nil {
		return err
	}

	var errs []error
	var ready, starting, leased, deleting int
	idle := make(map[string]int, len(p.cfg.Profiles))
	now := time.Now()
	for _, pod := range pods {
		switch {
		case pod.DeletionTimestamp != nil:
			deleting++
		case pod.Status.Phase == v1.PodSucceeded || pod.Status.Phase == v1.PodFailed:
			if err := p.deletePod(ctx, pod); err != nil {
				errs = append(errs, err)
				continue
			}
			deleting++
		case pod.Annotations[leaseTaskKey] != "":
			until, parseErr := time.Parse(time.RFC3339Nano, pod.Annotations[leaseUntilKey])
			if parseErr == nil && now.Before(until) {
				leased++
				continue
			}
			if err := p.deletePod(ctx, pod); err != nil {
				errs = append(errs, err)
				continue
			}
			deleting++
			slog.Info("sandbox.lease_expired", "pod_uid", pod.UID, "task_id", pod.Annotations[leaseTaskKey])
		default:
			if isPodReady(pod) {
				ready++
			} else if !pod.CreationTimestamp.IsZero() && now.Sub(pod.CreationTimestamp.Time) > stuckPodTimeout {
				if err := p.deletePod(ctx, pod); err != nil {
					errs = append(errs, err)
					continue
				}
				deleting++
				continue
			} else {
				starting++
			}
			idle[pod.Labels[profileLabel]]++
		}
	}

	if p.cfg.Mode != "cold" {
		for profile := range p.cfg.Profiles {
			for range p.cfg.Capacity - idle[profile] {
				pod, err := p.buildPodSpec(profile)
				if err != nil {
					errs = append(errs, err)
					break
				}
				if _, err := p.pods.Create(ctx, pod, metav1.CreateOptions{}); err != nil {
					errs = append(errs, err)
					continue
				}
				starting++
			}
		}
	}

	p.ready.Store(int64(ready))
	p.start.Store(int64(starting))
	p.leased.Store(int64(leased))
	p.del.Store(int64(deleting))
	return errors.Join(errs...)
}

// RegisterMetrics exports sandbox pod state gauges to Prometheus.
func (p *Pool) RegisterMetrics(reg prometheus.Registerer) {
	reg.MustRegister(p.acquireMS, prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "evohelix_sandbox_cas_conflicts_total", Help: "Conflicts while claiming warm pods."}, func() float64 { return float64(p.casConflicts.Load()) }))
	for state, counter := range map[string]*atomic.Int64{
		"ready":    &p.ready,
		"starting": &p.start,
		"leased":   &p.leased,
		"deleting": &p.del,
	} {
		s, c := state, counter
		reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name:        "evohelix_sandbox_pods",
			Help:        "Number of sandbox pods by lifecycle state.",
			ConstLabels: prometheus.Labels{"state": s},
		}, func() float64 { return float64(c.Load()) }))
	}
}

func annotateLease(pod *v1.Pod, spec protocol.SandboxExecSpec, until time.Time) {
	if pod.Annotations == nil {
		pod.Annotations = make(map[string]string, 2+len(spec.LeaseTags))
	}
	maps.Copy(pod.Annotations, spec.LeaseTags)
	pod.Annotations[leaseTaskKey] = spec.ExecutionID
	pod.Annotations[leaseUntilKey] = until.UTC().Format(time.RFC3339Nano)
}

func (p *Pool) signal(_ any) {
	p.notifyMu.Lock()
	close(p.notify)
	p.notify = make(chan struct{})
	p.notifyMu.Unlock()
}

func (p *Pool) changes() <-chan struct{} {
	p.notifyMu.Lock()
	defer p.notifyMu.Unlock()
	return p.notify
}

// acquireWarmPod claims one ready pod via resourceVersion optimistic-concurrency CAS.
func (p *Pool) acquireWarmPod(ctx context.Context, spec protocol.SandboxExecSpec, until time.Time) (*v1.Pod, bool, int, error) {
	profile, _, err := p.cfg.resolveProfile(spec.Profile)
	if err != nil {
		return nil, false, 0, err
	}
	waited := false
	conflicts := 0
	for {
		changed := p.changes()
		pods, err := p.listPods(ctx)
		if err != nil {
			return nil, waited, conflicts, err
		}
		eligible := make([]*v1.Pod, 0, len(pods))
		for _, cached := range pods {
			if cached.Labels[profileLabel] != profile || cached.DeletionTimestamp != nil || cached.Annotations[leaseTaskKey] != "" || !isPodReady(cached) {
				continue
			}
			eligible = append(eligible, cached)
		}
		start := 0
		if len(eligible) > 1 {
			start = rand.IntN(len(eligible))
		}
		for i := range eligible {
			candidate := eligible[(start+i)%len(eligible)].DeepCopy()
			annotateLease(candidate, spec, until)
			won, err := p.pods.Update(ctx, candidate, metav1.UpdateOptions{})
			if apierrors.IsConflict(err) {
				p.casConflicts.Add(1)
				conflicts++
				continue
			}
			if apierrors.IsNotFound(err) {
				continue
			}
			return won, waited, conflicts, err
		}

		waited = true
		select {
		case <-ctx.Done():
			return nil, true, conflicts, ctx.Err()
		case <-changed:
		case <-time.After(100 * time.Millisecond):
		}
	}
}
