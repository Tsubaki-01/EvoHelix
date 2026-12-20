// release-controller evaluates paired releases and manages canary routing under etcd leadership.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/configcenter"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/release"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"golang.org/x/sync/errgroup"
)

func run() error {
	maxAge, err := platform.EnvDuration("JUDGE_CALIBRATION_MAX_AGE", 720*time.Hour)
	if err != nil {
		return err
	}
	if maxAge <= 0 {
		return errors.New("JUDGE_CALIBRATION_MAX_AGE must be positive")
	}
	root, cancel := platform.Signal()
	defer cancel()
	db, err := storage.OpenPostgres(root, storage.PostgresConfigFromEnv())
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

	group, ctx := errgroup.WithContext(root)
	ctrl := release.Controller{
		RouteCache: new(atomic.Pointer[protocol.RouteConfig]),
		DB:         db,
		Etcd:       etcd,
		Objects:    objects,
		Datasets: release.HTTPDatasetClient{
			BaseURL: platform.Env("SCHEDULER_URL", "http://localhost:8081"),
			Client:  platform.Client(30 * time.Second),
		},
		Calibrations: release.HTTPCalibrationClient{
			BaseURL: platform.Env("BENCHMARK_SERVICE_URL", "http://localhost:8086"),
			Client:  platform.Client(10 * time.Second),
		},
		RequireJudgeCalibration: platform.EnvBool("REQUIRE_JUDGE_CALIBRATION", false),
		JudgeCalibrationMaxAge:  maxAge,
		Prom: release.Prom{
			URL:    platform.Env("PROMETHEUS_URL", "http://localhost:9090"),
			Client: platform.Client(3 * time.Second),
		},
		Instances: release.Instances(platform.Env("GATEWAY_INSTANCES", "gateway")),
		Discovery: configcenter.NewGatewayWatcher(ctx, etcd),
	}
	mux := http.NewServeMux()
	ctrl.Handle(mux)
	group.Go(func() error {
		return platform.RunLeader(ctx, etcd, "/evohelix/release/leader", 6, func(active context.Context) {
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				platform.RunPeriodic(active, 250*time.Millisecond, "release.tick", ctrl.Tick)
			}()
			go func() {
				defer wg.Done()
				platform.RunPeriodic(active, 10*time.Minute, "release.cleanup_gateway_seconds", func(ctx context.Context) error {
					_, err := ctrl.CleanupGatewaySeconds(ctx, 24*time.Hour)
					return err
				})
			}()
			platform.RunPeriodic(active, time.Second, "release.check_gates", ctrl.CheckGates)
			wg.Wait()
		})
	})
	group.Go(func() error {
		return platform.ServeContextWithReady(ctx, platform.Env("LISTEN_ADDR", ":8088"), mux, db.Ping)
	})
	return group.Wait()
}

func main() {
	if err := run(); err != nil && !errors.Is(err, context.Canceled) {
		slog.Error("release-controller", "error", err)
		os.Exit(1)
	}
}
