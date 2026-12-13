// gateway serves online Agent requests with session-sticky canary routing,
// memory-safe tail-sampled trace capture, and optional queued inference.
package main

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	_ "net/http/pprof"
	"os"
	"strconv"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/collector"
	"github.com/Tsubaki-01/EvoHelix/internal/configcenter"
	"github.com/Tsubaki-01/EvoHelix/internal/gateway"
	"github.com/Tsubaki-01/EvoHelix/internal/inference"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
)

func run() error {
	ctx, cancel := platform.Signal()
	defer cancel()
	gatewayID := platform.Env("GATEWAY_ID", "")
	if gatewayID == "" {
		gatewayID = uuid.NewString()
	}

	var budget int64
	if raw := platform.Env("COLLECTOR_BUDGET_BYTES", ""); raw != "" {
		var err error
		budget, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || budget <= 0 {
			return fmt.Errorf("COLLECTOR_BUDGET_BYTES must be a positive int64, got %q", raw)
		}
	}

	gw := &gateway.Gateway{
		UpstreamURL: platform.Env("UPSTREAM_URL", "http://localhost:8082/v1/agent"),
	}

	mode := platform.Env("COLLECTOR_MODE", "optimized")
	if mode != "off" {
		sink, err := collector.OpenKafkaSink(platform.KafkaBrokers())
		if err != nil {
			return err
		}
		defer sink.Close()

		objects, err := storage.OpenObjects(storage.MinIOConfigFromEnv())
		if err != nil {
			return err
		}

		wal, err := collector.OpenWAL(platform.Env("WAL_DIR", "var/gateway-wal"), 512<<20, 128<<20)
		if err != nil {
			return err
		}
		slow, err := platform.EnvDuration("SLOW_THRESHOLD", time.Second)
		if err != nil {
			return err
		}
		gw.Capture = collector.New(sink, wal, objects, collector.Options{Slow: slow, Budget: budget})
		defer func() {
			drainCtx, stop := context.WithTimeout(context.Background(), 20*time.Second)
			defer stop()
			if err := gw.Capture.Close(drainCtx); err != nil {
				slog.Warn("gateway.collector_close", "error", err)
			}
		}()
	}

	if platform.EnvBool("QUEUE_TRANSPORT_ENABLED", true) {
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
		infBus.SetGatewayID(gatewayID)
		gw.Registry = prometheus.NewRegistry()
		infBus.RegisterMetrics(gw.Registry)
		gw.Queue = infBus.Online

		replyCtx, stopReplies := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			for replyCtx.Err() == nil {
				if err := infBus.OnlineReplies(replyCtx); err != nil && replyCtx.Err() == nil {
					slog.Warn("gateway.online_replies", "error", err)
					select {
					case <-replyCtx.Done():
					case <-time.After(time.Second):
					}
				}
			}
		}()
		defer func() {
			stopReplies()
			<-done
			infBus.Close()
		}()
	}

	if pprofAddr := os.Getenv("PPROF_ADDR"); pprofAddr != "" {
		go func() {
			if err := platform.ServeContext(ctx, pprofAddr, http.DefaultServeMux); err != nil {
				slog.Warn("gateway.pprof", "error", err)
			}
		}()
	}

	if platform.EnvBool("ROUTING_ENABLED", false) {
		etcd, err := storage.OpenEtcd(storage.EtcdConfigFromEnv())
		if err != nil {
			return err
		}
		defer etcd.Close()

		gw.Router, err = configcenter.NewRouter(ctx, etcd, platform.Env("STABLE_SNAPSHOT", "var/stable.json"))
		if err != nil {
			return err
		}
		registrationDone := make(chan error, 1)
		go func() { registrationDone <- configcenter.RegisterGateway(ctx, etcd, gatewayID, 6) }()
		defer func() {
			cancel()
			if err := <-registrationDone; err != nil {
				slog.Warn("gateway.revoke_failed", "gateway", gatewayID, "error", err)
			}
		}()
	}

	handler := gw.Handler()
	if gw.Router != nil {
		go gw.ReportLoop(ctx, platform.Env("CONTROLLER_URL", "http://localhost:8088"), gatewayID)
	}

	return platform.ServeContextWithReady(ctx, platform.Env("LISTEN_ADDR", ":8080"), handler, gw.Ready)
}

func main() {
	if err := run(); err != nil {
		log.Fatal(fmt.Errorf("gateway: %w", err))
	}
}
