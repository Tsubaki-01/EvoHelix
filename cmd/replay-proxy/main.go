// replay-proxy intercepts HTTP tool calls for deterministic recording and L1/L2/L3 replay.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/proxy"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

func run(ctx context.Context) error {
	stateTTL, err := platform.EnvDuration("REPLAY_STATE_TTL", 2*time.Hour)
	if err != nil {
		return err
	}
	if stateTTL <= 0 {
		return errors.New("REPLAY_STATE_TTL must be positive")
	}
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
	state := proxy.NewRedisStateStore(cache, stateTTL)
	svc.Overlay, svc.Audit = state, state
	handler := proxy.HTTPHandler(svc, platform.Env("TOOLS_URL", "http://localhost:8083"), platform.Client(30*time.Second))
	reg := prometheus.NewRegistry()
	svc.RegisterMetrics(reg)
	mux := http.NewServeMux()
	mux.Handle("/", handler)
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	return platform.ServeContextWithReady(ctx, platform.Env("LISTEN_ADDR", ":8084"), mux, redisReady(cache.Ping))
}

func redisReady(ping func(context.Context) *redis.StatusCmd) func(context.Context) error {
	return func(ctx context.Context) error { return ping(ctx).Err() }
}

func main() {
	ctx, cancel := platform.Signal()
	defer cancel()
	if err := run(ctx); err != nil {
		slog.Error("replay.proxy", "error", err)
		os.Exit(1)
	}
}
