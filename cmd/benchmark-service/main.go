// benchmark-service mines traces, manages human triage and diagnoses visible jobs.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/benchmark"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/proxy"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"golang.org/x/sync/errgroup"
)

func onlineConfig(slowMS int64) (benchmark.OnlineEvalConfig, error) {
	rate, err := strconv.ParseFloat(platform.Env("ONLINE_EVAL_SAMPLE_RATE", "0.05"), 64)
	if err != nil || !(rate >= 0 && rate <= 1) {
		return benchmark.OnlineEvalConfig{}, errors.New("ONLINE_EVAL_SAMPLE_RATE must be in [0, 1]")
	}
	cfg := benchmark.OnlineEvalConfig{
		SampleRate:    rate,
		JudgeModel:    platform.Env("ONLINE_EVAL_JUDGE_MODEL", "gpt4o"),
		PassThreshold: 0.8,
		MaxLatencyMS:  slowMS,
	}
	if path := os.Getenv("ONLINE_EVAL_RUBRIC_FILE"); path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return cfg, err
		}
		if err := json.Unmarshal(raw, &cfg.RubricItems); err != nil {
			return cfg, err
		}
		if len(cfg.RubricItems) == 0 {
			return cfg, fmt.Errorf("%s: empty rubric", path)
		}
		if _, err := protocol.ScoreRubric(cfg.RubricItems, nil); err != nil {
			return cfg, fmt.Errorf("%s: %w", path, err)
		}
	}
	return cfg, nil
}

func run() error {
	objects, err := storage.OpenObjects(storage.MinIOConfigFromEnv())
	if err != nil {
		return err
	}
	policies, err := proxy.LoadPolicies(os.Getenv("TOOL_POLICIES_FILE"))
	if err != nil {
		return err
	}
	slow, err := platform.EnvDuration("SLOW_THRESHOLD", time.Second)
	if err != nil {
		return err
	}
	interval, err := platform.EnvDuration("BENCHMARK_SCAN_INTERVAL", 5*time.Minute)
	if err != nil || interval <= 0 {
		return errors.New("BENCHMARK_SCAN_INTERVAL must be a positive duration")
	}
	minCount, err := platform.EnvInt("BENCHMARK_MIN_TRIGGER_COUNT", 10)
	if err != nil {
		return err
	}

	client := platform.Client(30 * time.Second)
	endpoints := protocol.PlatformEndpoints{
		SchedulerURL: platform.Env("SCHEDULER_URL", "http://localhost:8081"),
		BenchmarkURL: platform.Env("BENCHMARK_SERVICE_URL", "http://localhost:8086"),
		ReleaseURL:   platform.Env("RELEASE_CONTROLLER_URL", "http://localhost:8088"),
	}
	base := strings.TrimRight(platform.Env("INFERENCE_PROXY_URL", "http://localhost:8089/v1"), "/")
	if !strings.HasSuffix(base, "/v1") {
		base += "/v1"
	}
	s := &benchmark.Service{
		ClickHouse:        storage.NewClickHouse(storage.ClickHouseConfigFromEnv(), client),
		Objects:           objects,
		Policies:          policies,
		PlatformEndpoints: endpoints,
		Scheduler:         benchmark.HTTPSchedulerClient{BaseURL: endpoints.SchedulerURL, Client: client},
		Judge:             &model.Client{BaseURL: base, HTTP: client},
		SlowThresholdMS:   slow.Milliseconds(),
		MinTriggerCount:   minCount,
	}
	if url := os.Getenv("OPTIMIZER_URL"); url != "" {
		s.Optimizer = benchmark.HTTPOptimizerClient{BaseURL: url, Client: client}
	}
	if platform.EnvBool("ONLINE_EVAL_ENABLED", false) {
		cfg, err := onlineConfig(s.SlowThresholdMS)
		if err != nil {
			return err
		}
		s.OnlineEval = benchmark.NewOnlineEvaluator(platform.KafkaBrokers(), s.ClickHouse, s.Judge, cfg)
	}

	root, cancel := platform.Signal()
	defer cancel()
	group, ctx := errgroup.WithContext(root)
	if s.OnlineEval != nil {
		group.Go(func() error { return s.OnlineEval.Run(ctx) })
	}
	group.Go(func() error {
		s.RunPeriodicScan(ctx, interval, os.Getenv("PARENT_VERSION"), os.Getenv("SEALED_DATASET_REF"))
		return nil
	})
	group.Go(func() error {
		return platform.ServeContextWithReady(ctx, platform.Env("LISTEN_ADDR", ":8086"), s.Handler(), nil)
	})
	return group.Wait()
}

func main() {
	if err := run(); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}
