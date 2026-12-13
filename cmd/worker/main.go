// worker dynamically claims PENDING tasks, consumes Kafka model replies,
// invokes target agents, verifies code, and drains gracefully on SIGTERM.
package main

import (
	"context"
	"log"
	"net/http"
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
)

func main() {
	ctx, cancel := platform.Signal()
	defer cancel()

	db, err := storage.OpenPostgres(ctx, storage.PostgresConfigFromEnv())
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	etcd, err := storage.OpenEtcd(storage.EtcdConfigFromEnv())
	if err != nil {
		log.Fatal(err)
	}
	defer etcd.Close()

	objects, err := storage.OpenObjects(storage.MinIOConfigFromEnv())
	if err != nil {
		log.Fatal(err)
	}

	models, err := model.LoadRegistryFromEnv()
	if err != nil {
		log.Fatal(err)
	}

	slots, err := platform.EnvInt("WORKER_SLOTS", 4)
	if err != nil || slots < 1 {
		log.Fatal("WORKER_SLOTS must be a positive integer")
	}
	timeout, err := platform.EnvDuration("MODEL_STEP_TIMEOUT", 2*time.Minute)
	if err != nil || timeout <= 0 {
		log.Fatal("MODEL_STEP_TIMEOUT must be a positive duration")
	}
	agentTimeout, err := platform.EnvDuration("AGENT_STEP_TIMEOUT", 5*time.Minute)
	if err != nil || agentTimeout <= 0 {
		log.Fatal("AGENT_STEP_TIMEOUT must be a positive duration")
	}
	drainTimeout, err := platform.EnvDuration("WORKER_DRAIN_TIMEOUT", 90*time.Second)
	if err != nil {
		log.Fatal(err)
	}
	inferenceProxyURL := platform.Env("INFERENCE_PROXY_URL", "http://localhost:8089")
	proxyURL := platform.Env("REPLAY_PROXY_URL", "http://localhost:8084")

	cache := storage.OpenRedis(storage.RedisConfigFromEnv())
	defer cache.Close()

	infBus, err := inference.Open(platform.KafkaBrokers(), cache, models)
	if err != nil {
		log.Fatal(err)
	}
	defer infBus.Close()

	store := &workflow.Store{DB: db, Metrics: workflow.NewStoreMetrics(), OnTerminalFail: eval.TerminalFailHook}
	reg := prometheus.NewRegistry()
	store.Metrics.RegisterMetrics(reg)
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

	if platform.EnvBool("SANDBOX_ENABLED", false) {
		sbxCfg, err := sandbox.ConfigFromEnv()
		if err != nil {
			log.Fatal(err)
		}
		pool, err := sandbox.Open(sbxCfg)
		if err != nil {
			log.Fatal(err)
		}
		if err := pool.Start(ctx); err != nil {
			log.Fatal(err)
		}
		engine.RunCode = pool.Run
		pool.RegisterMetrics(reg)
	}

	if addr := platform.Env("WORKER_METRICS_ADDR", ""); addr != "" {
		mux := http.NewServeMux()
		mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
		go func() {
			if err := platform.ServeContext(ctx, addr, mux); err != nil {
				log.Fatal(err)
			}
		}()
	}

	worker := eval.Worker{
		Engine:       engine,
		DrainTimeout: drainTimeout,
		Registry:     etcd,
		Slots:        slots,
		Replies:      infBus.EvalReplies,
	}
	if err := worker.Run(ctx); err != nil {
		log.Fatal(err)
	}
}
