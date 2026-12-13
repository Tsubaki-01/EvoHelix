// release-controller evaluates paired releases and manages canary routing under etcd leadership.
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/configcenter"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/release"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/jackc/pgx/v5/pgxpool"
	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/sync/errgroup"
)

func run() error {
	root, cancel := platform.Signal()
	defer cancel()
	db, err := pgxpool.New(root, platform.Env("PG_URL", "postgres://evohelix:evohelix@localhost:15432/evohelix?sslmode=disable"))
	if err != nil {
		return err
	}
	defer db.Close()
	etcd, err := clientv3.New(clientv3.Config{
		Endpoints:   platform.EnvList("ETCD_ENDPOINTS", []string{"localhost:2379"}),
		DialTimeout: 5 * time.Second,
	})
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
		DB:      db,
		Etcd:    etcd,
		Objects: objects,
		Datasets: release.HTTPDatasetClient{
			BaseURL: platform.Env("SCHEDULER_URL", "http://localhost:8081"),
			Client:  platform.Client(30 * time.Second),
		},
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
		log.Fatal(err)
	}
}
