// inference-proxy serves metered OpenAI-compatible inference over the Kafka bus.
package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/inference"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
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
	reg := prometheus.NewRegistry()
	infBus.RegisterMetrics(reg)
	proxy := &inference.Proxy{Bus: infBus, Models: models, Cache: cache, Limiter: inference.RedisQuotaLimiter{Client: cache}, Registry: reg}

	ctx, cancel := platform.Signal()
	defer cancel()
	syncCtx, stopSync := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for syncCtx.Err() == nil {
			if err := infBus.SyncReplies(syncCtx); err != nil && syncCtx.Err() == nil {
				slog.Warn("inference.sync_replies", "error", err)
			}
			select {
			case <-syncCtx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}()
	defer func() {
		stopSync()
		<-done
	}()
	return platform.ServeContextWithReady(ctx, platform.Env("LISTEN_ADDR", ":8089"), proxy.Handler(), proxy.Ready)
}

func main() {
	if err := run(); err != nil {
		slog.Error("inference-proxy", "error", err)
		os.Exit(1)
	}
}
