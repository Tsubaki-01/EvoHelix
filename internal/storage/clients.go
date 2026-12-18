// Package storage provides explicitly configured clients for PostgreSQL,
// ClickHouse, Redis, etcd, and MinIO.
package storage

import (
	"context"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type PostgresConfig struct {
	URL string
}

func PostgresConfigFromEnv() PostgresConfig {
	return PostgresConfig{
		URL: platform.Env("PG_URL", "postgres://evohelix:evohelix@localhost:15432/evohelix?sslmode=disable"),
	}
}

func OpenPostgres(ctx context.Context, cfg PostgresConfig) (*pgxpool.Pool, error) {
	return pgxpool.New(ctx, cfg.URL)
}

type RedisConfig struct {
	Addr string
}

func RedisConfigFromEnv() RedisConfig {
	return RedisConfig{
		Addr: platform.Env("REDIS_ADDR", "localhost:6379"),
	}
}

func OpenRedis(cfg RedisConfig) *redis.Client {
	return redis.NewClient(&redis.Options{Addr: cfg.Addr})
}

type EtcdConfig struct {
	Endpoints   []string
	DialTimeout time.Duration
}

func EtcdConfigFromEnv() EtcdConfig {
	return EtcdConfig{
		Endpoints:   platform.EnvList("ETCD_ENDPOINTS", []string{"localhost:2379"}),
		DialTimeout: 5 * time.Second,
	}
}

func OpenEtcd(cfg EtcdConfig) (*clientv3.Client, error) {
	timeout := cfg.DialTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	return clientv3.New(clientv3.Config{
		Endpoints:            cfg.Endpoints,
		DialTimeout:          timeout,
		DialKeepAliveTime:    10 * time.Second,
		DialKeepAliveTimeout: 3 * time.Second,
	})
}
