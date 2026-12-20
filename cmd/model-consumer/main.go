// model-consumer runs physically isolated per-model pull consumers with 9:1 fair slots
// and distributed Redis Lua RPM/TPM token buckets.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"

	"github.com/Tsubaki-01/EvoHelix/internal/inference"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"golang.org/x/sync/errgroup"
)

func run() error {
	models, err := model.LoadRegistryFromEnv()
	if err != nil {
		return err
	}
	cache := storage.OpenRedis(storage.RedisConfigFromEnv())
	defer cache.Close()

	bus, err := inference.Open(platform.KafkaBrokers(), cache, models)
	if err != nil {
		return err
	}
	defer bus.Close()

	slots := inference.DefaultSlotConfig()
	slots.TotalSlots, err = platform.EnvInt("MODEL_TOTAL_SLOTS", slots.TotalSlots)
	if err != nil {
		return err
	}
	slots.OnlineMaxSlots, err = platform.EnvInt("MODEL_ONLINE_MAX_SLOTS", slots.OnlineMaxSlots)
	if err != nil {
		return err
	}

	if slots.TotalSlots < 1 {
		return errors.New("MODEL_TOTAL_SLOTS must be positive")
	}
	if slots.OnlineMaxSlots < 0 || slots.OnlineMaxSlots > slots.TotalSlots {
		return errors.New("MODEL_ONLINE_MAX_SLOTS must be between 0 and MODEL_TOTAL_SLOTS")
	}

	consumer := inference.NewConsumer(bus, models, slots)
	promReg := prometheus.NewRegistry()
	consumer.RegisterMetrics(promReg)

	root, stop := platform.Signal()
	defer stop()

	group, ctx := errgroup.WithContext(root)
	group.Go(func() error { return consumer.Run(ctx) })

	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(promReg, promhttp.HandlerOpts{}))
	group.Go(func() error {
		return platform.ServeContext(ctx, platform.Env("MODEL_CONSUMER_ADDR", ":8087"), mux)
	})

	return group.Wait()
}

func main() {
	if err := run(); err != nil && !errors.Is(err, context.Canceled) {
		slog.Error("model-consumer", "error", err)
		os.Exit(1)
	}
}
