// scheduler coordinates job expansion, two-layer lease recovery, Kafka outbox
// publishing, and optional K8s sandbox warm-pool reconciliation under etcd leadership.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"

	"github.com/Tsubaki-01/EvoHelix/internal/configcenter"
	"github.com/Tsubaki-01/EvoHelix/internal/eval"
	"github.com/Tsubaki-01/EvoHelix/internal/inference"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/sandbox"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/Tsubaki-01/EvoHelix/internal/workflow"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func loadBootstrapConfig(path string, models *model.Registry) (protocol.ConfigEnvelope, bool, error) {
	var cfg protocol.ConfigEnvelope
	path = strings.TrimSpace(path)
	if path == "" {
		return cfg, false, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return cfg, false, err
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return cfg, false, fmt.Errorf("parse %s: %w", path, err)
	}
	if _, ok := models.Get(cfg.Model); !ok {
		return cfg, false, fmt.Errorf("%s: unknown bootstrap model %q", path, cfg.Model)
	}
	if !json.Valid(cfg.Payload) {
		return cfg, false, fmt.Errorf("%s: missing or invalid payload", path)
	}
	return cfg, true, nil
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
	cfg, ok, err := loadBootstrapConfig(os.Getenv("BOOTSTRAP_CONFIG_FILE"), models)
	if err != nil {
		return err
	}
	if ok {
		if err := configcenter.EnsureDefault(ctx, etcd, "stable", cfg); err != nil {
			return err
		}
	}
	infBus, err := inference.Open(platform.KafkaBrokers(), nil, models)
	if err != nil {
		return err
	}
	defer infBus.Close()

	jobs := eval.Jobs{
		Store:   workflow.Store{DB: db, Metrics: workflow.NewStoreMetrics(), OnTerminalFail: eval.TerminalFailHook},
		Etcd:    etcd,
		Objects: objects,
	}
	bridge := workflow.OutboxBridge{Store: jobs.Store, Publisher: infBus}
	leader := workflow.Leader{
		Store:         jobs.Store,
		Etcd:          etcd,
		ReconcileJobs: jobs.ReconcileJobs,
		Publish:       bridge.PublishPending,
	}

	reg := prometheus.NewRegistry()
	jobs.Store.Metrics.RegisterMetrics(reg)
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.Handle("/", jobs.Handler())

	if platform.EnvBool("SANDBOX_ENABLED", false) {
		pool, err := sandbox.OpenFromEnv(ctx, reg)
		if err != nil {
			return err
		}
		leader.Pool = pool.Reconcile
	}

	leaderCtx, stopLeader := context.WithCancel(ctx)
	defer stopLeader()
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := leader.Run(leaderCtx); err != nil && !errors.Is(err, context.Canceled) {
			slog.Error("scheduler.leader", "error", err)
		}
	}()

	err = platform.ServeContext(ctx, platform.Env("LISTEN_ADDR", ":8081"), mux)
	stopLeader()
	<-done
	return err
}

func main() {
	if err := run(); err != nil {
		slog.Error("scheduler", "error", err)
		os.Exit(1)
	}
}
