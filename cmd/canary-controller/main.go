// canary-controller runs offline regression gates, stepped canary rollouts,
// fast/slow dual-path rollback, and periodic badcase evolution under etcd leadership.
package main

import (
	"context"
	"log"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/eval"
	"github.com/Tsubaki-01/EvoHelix/internal/evolution"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/proxy"
	"github.com/Tsubaki-01/EvoHelix/internal/release"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/Tsubaki-01/EvoHelix/internal/workflow"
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

	policies, err := proxy.LoadPolicies(platform.Env("TOOL_POLICIES_FILE", ""))
	if err != nil {
		return err
	}

	slowThreshold, err := platform.EnvDuration("SLOW_THRESHOLD", time.Second)
	if err != nil {
		return err
	}
	evoInterval, err := platform.EnvDuration("EVOLUTION_INTERVAL", 5*time.Minute)
	if err != nil {
		return err
	}

	jobs := eval.Jobs{
		Store:   workflow.Store{DB: db},
		Objects: objects,
		Etcd:    etcd,
	}
	ctrl := release.Controller{
		Jobs:      jobs,
		Instances: release.Instances(platform.Env("GATEWAY_INSTANCES", "gateway")),
		Prom: release.Prom{
			URL:    platform.Env("PROMETHEUS_URL", "http://localhost:9090"),
			Client: &http.Client{Timeout: 3 * time.Second},
		},
	}

	llmClient := model.Client{
		BaseURL: platform.Env("MODEL_BASE_URL", "http://localhost:18080/v1"),
		HTTP:    platform.Client(30 * time.Second),
	}
	evo := evolution.Service{
		Jobs:            jobs,
		ClickHouse:      storage.NewClickHouse(storage.ClickHouseConfigFromEnv(), platform.Client(30*time.Second)),
		Policies:        policies,
		SlowThresholdMS: slowThreshold.Milliseconds(),
		Strategies: map[string]evolution.EvolutionStrategy{
			"few_shot": evolution.FewShotStrategy{},
			"llm_diff": evolution.LLMPromptDiffStrategy{Client: llmClient},
		},
		Submit: ctrl.Submit,
	}

	mux := http.NewServeMux()
	ctrl.Handle(mux)
	evo.Handle(mux)

	leaderCtx, stopLeader := context.WithCancel(ctx)
	defer stopLeader()
	leaderDone := make(chan struct{})
	planPath := os.Getenv("EVOLUTION_PLAN")

	go func() {
		defer close(leaderDone)
		_ = platform.RunLeader(leaderCtx, etcd, "/evohelix/canary/leader", 6, func(activeCtx context.Context) {
			var wg sync.WaitGroup
			wg.Add(3)
			go func() { defer wg.Done(); platform.RunPeriodic(activeCtx, 250*time.Millisecond, "release.tick", ctrl.Tick) }()
			go func() { defer wg.Done(); platform.RunPeriodic(activeCtx, time.Second, "release.check_gates", ctrl.CheckGates) }()
			go func() {
				defer wg.Done()
				if err := evo.RunPeriodically(activeCtx, evoInterval, planPath); err != nil && activeCtx.Err() == nil {
					slog.Error("evolution.periodic", "error", err)
				}
			}()
			wg.Wait()
		})
	}()

	err = platform.ServeContext(ctx, platform.Env("LISTEN_ADDR", ":8088"), mux)
	stopLeader()
	<-leaderDone
	return err
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
