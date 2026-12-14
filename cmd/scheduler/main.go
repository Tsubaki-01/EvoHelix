// scheduler coordinates job expansion, two-layer lease recovery, Kafka outbox
// publishing, and optional K8s sandbox warm-pool reconciliation under etcd leadership.
package main

import (
	"context"
	"log"
	"net/http"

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

	// Ensure a default baseline config exists on fresh clusters.
	stable, err := protocol.EncodeAgentConfig("gpt4o", protocol.AgentConfigPayload{System: "Answer the user."}, nil)
	if err != nil {
		return err
	}
	if err := configcenter.EnsureDefault(ctx, etcd, "stable", stable); err != nil {
		return err
	}

	models, err := model.LoadRegistryFromEnv()
	if err != nil {
		return err
	}
	cache := storage.OpenRedis(storage.RedisConfigFromEnv())
	defer cache.Close()

	infBus, err := inference.Open(platform.KafkaBrokers(), cache, models)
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
		sbxCfg, err := sandbox.ConfigFromEnv()
		if err != nil {
			return err
		}
		pool, err := sandbox.Open(sbxCfg)
		if err != nil {
			return err
		}
		if err := pool.Start(ctx); err != nil {
			return err
		}
		leader.Pool = pool.Reconcile

		pool.RegisterMetrics(reg)
	}

	leaderCtx, stopLeader := context.WithCancel(ctx)
	defer stopLeader()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = leader.Run(leaderCtx)
	}()

	err = platform.ServeContext(ctx, platform.Env("LISTEN_ADDR", ":8081"), mux)
	stopLeader()
	<-done
	return err
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
