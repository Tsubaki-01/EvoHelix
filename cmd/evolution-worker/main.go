// evolution-worker mines badcases and submits candidate releases through HTTP.
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/evolution"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/proxy"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"golang.org/x/sync/errgroup"
)

func run() error {
	objects, err := storage.OpenObjects(storage.MinIOConfigFromEnv())
	if err != nil {
		return err
	}
	policies, err := proxy.LoadPolicies(platform.Env("TOOL_POLICIES_FILE", ""))
	if err != nil {
		return err
	}
	slow, err := platform.EnvDuration("SLOW_THRESHOLD", time.Second)
	if err != nil {
		return err
	}
	interval, err := platform.EnvDuration("EVOLUTION_INTERVAL", 5*time.Minute)
	if err != nil {
		return err
	}

	client := platform.Client(30 * time.Second)
	llm := model.Client{
		BaseURL: platform.Env("MODEL_BASE_URL", "http://localhost:18080/v1"),
		HTTP:    client,
	}
	evo := evolution.Service{
		Scheduler: evolution.HTTPSchedulerClient{
			BaseURL: platform.Env("SCHEDULER_URL", "http://localhost:8081"),
			Client:  client,
		},
		Releases: evolution.HTTPReleaseClient{
			BaseURL: platform.Env("RELEASE_CONTROLLER_URL", "http://localhost:8088"),
			Client:  client,
		},
		Objects:         objects,
		ClickHouse:      storage.NewClickHouse(storage.ClickHouseConfigFromEnv(), client),
		Policies:        policies,
		SlowThresholdMS: slow.Milliseconds(),
		Strategies: map[string]evolution.EvolutionStrategy{
			"few_shot": evolution.FewShotStrategy{},
			"llm_diff": evolution.LLMPromptDiffStrategy{Client: llm},
		},
	}
	mux := http.NewServeMux()
	evo.Handle(mux)
	root, cancel := platform.Signal()
	defer cancel()
	group, ctx := errgroup.WithContext(root)
	group.Go(func() error {
		return evo.RunPeriodically(ctx, interval, os.Getenv("EVOLUTION_PLAN"))
	})
	group.Go(func() error {
		return platform.ServeContext(ctx, platform.Env("LISTEN_ADDR", ":8086"), mux)
	})
	return group.Wait()
}

func main() {
	if err := run(); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}
