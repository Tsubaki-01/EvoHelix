// inference-proxy serves metered OpenAI-compatible inference over the Kafka bus.
package main

import (
	"log"
	"log/slog"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/inference"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
)

func run() error {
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
	defer infBus.Close()
	infBus.SetGatewayID(uuid.NewString())
	reg := prometheus.NewRegistry()
	infBus.RegisterMetrics(reg)
	proxy := &inference.Proxy{Bus: infBus, Models: models, Cache: cache, Registry: reg}

	ctx, cancel := platform.Signal()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			if err := infBus.SyncReplies(ctx); err != nil && ctx.Err() == nil {
				slog.Warn("inference.sync_replies", "error", err)
				select {
				case <-ctx.Done():
				case <-time.After(time.Second):
				}
			}
		}
	}()
	defer func() {
		cancel()
		<-done
	}()
	return platform.ServeContextWithReady(ctx, platform.Env("LISTEN_ADDR", ":8089"), proxy.Handler(), proxy.Ready)
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
