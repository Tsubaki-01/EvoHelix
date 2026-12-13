// replay-proxy intercepts HTTP tool calls for deterministic recording and L1/L2/L3 replay.
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/proxy"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func run(ctx context.Context) error {
	policies, err := proxy.LoadPolicies(platform.Env("TOOL_POLICIES_FILE", ""))
	if err != nil {
		return err
	}
	objects, err := storage.OpenObjects(storage.MinIOConfigFromEnv())
	if err != nil {
		return err
	}
	db, err := storage.OpenPostgres(ctx, storage.PostgresConfigFromEnv())
	if err != nil {
		return err
	}
	defer db.Close()

	cache := storage.OpenRedis(storage.RedisConfigFromEnv())
	defer cache.Close()

	svc := proxy.NewService(objects, cache, proxy.NewPGSetLocker(db), policies)
	svc.Overlay = proxy.NewSessionOverlay(0)
	handler := proxy.HTTPHandler(svc, platform.Env("TOOLS_URL", "http://localhost:8083"), platform.Client(30*time.Second))
	reg := prometheus.NewRegistry()
	svc.RegisterMetrics(reg)
	mux := http.NewServeMux()
	mux.Handle("/", handler)
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	return platform.ServeContext(ctx, platform.Env("LISTEN_ADDR", ":8084"), mux)
}

func main() {
	ctx, cancel := platform.Signal()
	defer cancel()
	if err := run(ctx); err != nil {
		slog.Error("replay.proxy", "error", err)
		os.Exit(1)
	}
}
