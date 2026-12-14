// Package platform provides shared configuration, structured logging,
// OpenTelemetry propagation, HTTP utilities, and coordination helpers.
package platform

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

func init() {
	level := parseLogLevel(os.Getenv("LOG_LEVEL"))
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level})))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	otel.SetTracerProvider(newTracerProvider())
}

func parseLogLevel(raw string) slog.Level {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "DEBUG":
		return slog.LevelDebug
	case "WARN", "WARNING":
		return slog.LevelWarn
	case "ERROR":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// Env returns the environment variable value or fallback when unset/empty.
func Env(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}

// EnvInt parses an integer environment variable or returns fallback when unset.
func EnvInt(key string, fallback int) (int, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: invalid integer %q: %w", key, raw, err)
	}
	return v, nil
}

// EnvDuration parses a duration environment variable or returns fallback when unset.
func EnvDuration(key string, fallback time.Duration) (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: invalid duration %q: %w", key, raw, err)
	}
	return d, nil
}

// EnvBool parses a boolean environment variable ("1", "true", "yes") or returns fallback.
func EnvBool(key string, fallback bool) bool {
	raw := strings.ToLower(strings.TrimSpace(os.Getenv(key)))
	if raw == "" {
		return fallback
	}
	return raw == "1" || raw == "true" || raw == "yes"
}

// EnvList parses a comma-separated list environment variable or returns fallback.
func EnvList(key string, fallback []string) []string {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return append([]string(nil), fallback...)
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return append([]string(nil), fallback...)
	}
	return out
}

// KafkaBrokers returns the configured Kafka seed brokers.
func KafkaBrokers() []string {
	return EnvList("KAFKA_BROKERS", []string{"localhost:19092"})
}

// Signal also owns the optional probe listener for processes without an HTTP server.
func Signal() (context.Context, context.CancelFunc) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	var probes sync.WaitGroup
	if addr := Env("PLATFORM_PROBE_ADDR", ""); addr != "" {
		probes.Add(1)
		go func() {
			defer probes.Done()
			if err := ServeContext(ctx, addr, http.NotFoundHandler()); err != nil {
				slog.Error("platform.probes", "error", err)
				stop()
			}
		}()
	}
	return ctx, sync.OnceFunc(func() {
		stop()
		probes.Wait()
		flush, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := ShutdownTracing(flush); err != nil {
			slog.Warn("platform.tracing_shutdown", "error", err)
		}
	})
}

// TraceID extracts the active W3C trace ID from ctx.
func TraceID(ctx context.Context) string {
	return trace.SpanContextFromContext(ctx).TraceID().String()
}
