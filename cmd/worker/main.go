// worker dynamically claims PENDING tasks, consumes Kafka model replies,
// invokes target agents, verifies code, and drains gracefully on SIGTERM.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/configcenter"
	"github.com/Tsubaki-01/EvoHelix/internal/eval"
	"github.com/Tsubaki-01/EvoHelix/internal/inference"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/runner"
	"github.com/Tsubaki-01/EvoHelix/internal/sandbox"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/Tsubaki-01/EvoHelix/internal/workflow"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"golang.org/x/sync/errgroup"
)

func sandboxSessionAdvertiseURL(listenAddr string) (string, error) {
	if raw := os.Getenv("SANDBOX_SESSION_ADVERTISE_URL"); raw != "" {
		return raw, nil
	}
	host, port, err := net.SplitHostPort(listenAddr)
	if err != nil {
		return "", err
	}
	if port == "" {
		return "", errors.New("SANDBOX_SESSION_ADDR requires a port")
	}
	if ip := os.Getenv("POD_IP"); ip != "" {
		host = ip
	}
	if host == "" {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, port), nil
}

func run() error {
	ctx, cancel := platform.Signal()
	defer cancel()

	db, err := storage.OpenPostgres(ctx, storage.PostgresConfigFromEnv())
	if err != nil {
		return err
	}
	defer db.Close()

	etcd, err := storage.OpenEtcd(storage.EtcdConfigFromEnv())
	if err != nil {
		return err
	}
	defer etcd.Close()

	objects, err := storage.OpenObjects(storage.MinIOConfigFromEnv())
	if err != nil {
		return err
	}

	models, err := model.LoadRegistryFromEnv()
	if err != nil {
		return err
	}

	slots, err := platform.EnvInt("WORKER_SLOTS", 4)
	if err != nil || slots < 1 {
		return errors.New("WORKER_SLOTS must be a positive integer")
	}
	timeout, err := platform.EnvDuration("MODEL_STEP_TIMEOUT", 2*time.Minute)
	if err != nil || timeout <= 0 {
		return errors.New("MODEL_STEP_TIMEOUT must be a positive duration")
	}
	agentTimeout, err := platform.EnvDuration("AGENT_STEP_TIMEOUT", 5*time.Minute)
	if err != nil || agentTimeout <= 0 {
		return errors.New("AGENT_STEP_TIMEOUT must be a positive duration")
	}
	drainTimeout, err := platform.EnvDuration("WORKER_DRAIN_TIMEOUT", 90*time.Second)
	if err != nil || drainTimeout <= 0 {
		return errors.New("WORKER_DRAIN_TIMEOUT must be a positive duration")
	}
	inferenceProxyURL := platform.Env("INFERENCE_PROXY_URL", "http://localhost:8089")
	proxyURL := platform.Env("REPLAY_PROXY_URL", "http://localhost:8084")

	infBus, err := inference.Open(platform.KafkaBrokers(), nil, models)
	if err != nil {
		return err
	}
	defer infBus.Close()

	store := &workflow.Store{DB: db, Metrics: workflow.NewStoreMetrics(), OnTerminalFail: eval.TerminalFailHook}
	reg := prometheus.NewRegistry()
	store.Metrics.RegisterMetrics(reg)
	infBus.RegisterMetrics(reg)
	engine := &eval.Engine{
		Store:  store,
		Models: models,
		Config: func(c context.Context, version string) (protocol.ConfigEnvelope, error) {
			return configcenter.Get(c, etcd, version)
		},
		ReadObject:        objects.Get,
		PutObject:         objects.Put,
		FetchWrites:       eval.FetchExecutionWrites(proxyURL, platform.Client(10*time.Second)),
		Agent:             runner.HTTPRunner{Endpoint: platform.Env("TARGET_AGENT_URL", "http://localhost:8082"), HTTP: platform.Client(0)},
		InferenceProxyURL: inferenceProxyURL,
		AgentTimeout:      agentTimeout,
		FetchUsage:        eval.FetchExecutionUsage(inferenceProxyURL, platform.Client(10*time.Second)),
		ProxyURL:          proxyURL,
		ModelTimeout:      timeout,
	}

	group, ctx := errgroup.WithContext(ctx)
	var serveSessions func(context.Context) error
	if platform.EnvBool("SANDBOX_ENABLED", false) {
		pool, err := sandbox.OpenFromEnv(ctx, reg)
		if err != nil {
			return err
		}
		engine.RunCode = pool.Run
		sessionAddr := platform.Env("SANDBOX_SESSION_ADDR", ":8092")
		advertiseURL, err := sandboxSessionAdvertiseURL(sessionAddr)
		if err != nil {
			return err
		}
		sessions := sandbox.NewSessionRouter(pool, advertiseURL)
		engine.StartSandboxSession = func(ctx context.Context, spec protocol.SandboxExecSpec) (eval.SandboxSession, error) {
			return sessions.Start(ctx, spec)
		}
		serveSessions = func(sessionCtx context.Context) error {
			return platform.ServeContext(sessionCtx, sessionAddr, sessions.Handler())
		}
	}

	if addr := platform.Env("WORKER_METRICS_ADDR", ""); addr != "" {
		mux := http.NewServeMux()
		mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
		group.Go(func() error { return platform.ServeContext(ctx, addr, mux) })
	}

	worker := eval.Worker{
		Engine:       engine,
		DrainTimeout: drainTimeout,
		Registry:     etcd,
		Slots:        slots,
		Replies:      infBus.EvalReplies,
	}
	runWorkerWithSessions(group, ctx, worker.Run, serveSessions)
	return group.Wait()
}

func runWorkerWithSessions(group *errgroup.Group, ctx context.Context, run, serve func(context.Context) error) {
	if serve == nil {
		group.Go(func() error { return run(ctx) })
		return
	}
	sessionCtx, stopSessions := context.WithCancel(context.Background())
	group.Go(func() error { return serve(sessionCtx) })
	group.Go(func() error {
		defer stopSessions()
		return run(ctx)
	})
}

func main() {
	if err := run(); err != nil {
		slog.Error("worker", "error", err)
		os.Exit(1)
	}
}
