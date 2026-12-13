# ADR-0007: High-Concurrency, High-Availability & Cloud-Native Production Hardening

- **Status:** Accepted
- **Date:** 2026-12-13
- **Components:** `internal/inference`, `internal/collector`, `internal/configcenter`, `internal/proxy`, `internal/release`, `internal/platform`, `internal/sandbox`, `deploy/sql/`, `deploy/k8s/`, `deploy/Dockerfile`

## Context

A production-readiness audit across EvoHelix's serving, replay, scheduling, and Kubernetes runtime components identified 14 concurrency bottlenecks and operational failure modes across four dimensions:

1. **Inference bus contention & reliability**:
   - `scheduleModel` slept synchronously in `waitQuota`, allowing a TPM-throttled `eval` request to block an affordable `online` request and stall completion draining.
   - `Bus.Online` opened one dedicated Redis `Subscribe` TCP connection per concurrent request (`inference:notify:<id>`).
   - Malformed JSON in Kafka (`llm.req.*`, `llm.reply.events`) returned an error that restarted the consumer loop and permanently wedged the partition (poison pill).
2. **Collector & local durability**:
   - `flushBatch` uploaded oversized (`>64 KiB`) payloads to MinIO serially on a single drain goroutine, letting slow `normal` uploads stall `high`-priority anomaly flushing.
   - Structurally corrupt WAL head segments remained queued forever, blocking replay of healthy trailing segments; directory `fsync` after rename/remove was absent.
   - `configcenter.persistStableSnapshot` renamed without `tmp.Sync()` or parent directory `fsync`, and degraded local-snapshot fallback lacked a Prometheus gauge.
3. **Replay proxy scaling & database governance**:
   - Single-pointer `recent atomic.Pointer[cachedManifest]` thrashed under concurrent multi-set workloads, and per-case matching scanned recorded entries linearly ($O(N)$).
   - Unmatched L3 write mocks left no audit trail for downstream assertion, and `eval_tasks` / `gateway_seconds` / ClickHouse `traces` lacked targeted partial/time indexes and retention TTLs.
4. **Cloud-native HA, dynamic membership & observability**:
   - Static `GATEWAY_INSTANCES` broke canary route convergence and fast-path quorum whenever gateways scaled or crashed under Kubernetes HPA.
   - HTTP services lacked unified `/healthz`, `/readyz` (with immediate SIGTERM drain), and `MaxBytesReader` OOM protection.
   - Warm sandbox claiming always started at slice index `0` (amplifying 409 CAS conflicts), lacked `RuntimeClassName` and multi-image profiles, used a shell `preStop` hook incompatible with distroless images, and `TracerProvider` had no OTLP span exporter.

## Decision

1. **Inference Bus (`internal/inference`, `deploy/docker-compose.yml`)**:
   - Replace synchronous `waitQuota` with per-lane non-blocking backoff timers in `scheduleModel` and immediate deadline rejection.
   - Multiplex all online reply notifications per gateway over **1** persistent Redis Pub/Sub connection (`inference:notify:gw:<gateway_id>`) backed by `sync.Map` waiters and 1-second fallback cache polling.
   - Isolate malformed Kafka payloads onto `llm.dlq` (`inference_poison_pill_total{topic,group}`) with source metadata headers while advancing offsets cleanly.
2. **Collector, WAL & Config Durability (`internal/collector`, `internal/configcenter`)**:
   - Run independent `high` and `normal` drain goroutines with bounded `errgroup.SetLimit(8)` concurrent MinIO offload (preserving zero-goroutine fast path for inline batches).
   - Quarantine structurally corrupt WAL segments atomically into `quarantine/` (`evohelix_collector_wal_corrupt_total`), add parent directory `fsync`, and continue replaying healthy trailing segments while keeping transient sink failures retryable.
   - Add `tmp.Sync()` + parent directory `fsync` to `persistStableSnapshot`, fix `reload()` revision propagation on failed apply, and expose `evohelix_config_degraded_mode`.
3. **Replay Proxy & Storage Retention (`internal/proxy`, `internal/release`, `deploy/sql/`)**:
   - Upgrade sealed manifest caching to a 4-shard bounded LRU (32 sets + `singleflight` coalescing) with pre-built $O(1)$ `exact` and `biz` per-case indexes.
   - Add bounded FIFO `WriteAudit` + `GET /v2/executions/{id}/writes` and a zero-overhead optional `OverlayStore` hook.
   - Add PostgreSQL partial index `idx_eval_tasks_pending`, `idx_gateway_seconds_unix`, 24-hour leader GC protecting active rollouts, and ClickHouse monthly partitioning + 30-day `TTL`.
4. **Dynamic Gateway Quorum & Platform Controls (`internal/configcenter`, `internal/release`, `internal/platform`)**:
   - Register gateways on `/evohelix/gateways/<gateway_id>` with 6-second etcd leases (2-second heartbeat, self-watch re-registration, revoke on shutdown) and dynamically drive release quorum via `GatewayWatcher` (`evohelix_release_active_gateways`).
   - Build `/healthz`, `/readyz` (immediate `503` draining on `SIGTERM` + `SHUTDOWN_DRAIN_DELAY`, snapshot-aware gateway readiness), and `DefaultMaxBodyBytes` (`4 MiB`) / `LargeMaxBodyBytes` (`32 MiB`) HTTP `413` enforcement into `internal/platform`.
5. **Cloud-Native Sandbox, Full Kustomize & OTLP Export (`internal/sandbox`, `internal/platform/otel.go`, `deploy/k8s/`, `deploy/Dockerfile`)**:
   - Randomize warm-pod claim start offsets (`math/rand/v2`), add `SANDBOX_RUNTIME_CLASS` (`gvisor`/`kata`) and multi-image `SANDBOX_PROFILES` (`evohelix.io/profile`).
   - Implement a zero-dependency standard OTLP v1/HTTP JSON `sdktrace.SpanExporter` (`OTEL_EXPORTER_OTLP_ENDPOINT`) with automatic `ShutdownTracing` flush on exit.
   - Upgrade `deploy/Dockerfile` to shell-free `gcr.io/distroless/static-debian12:nonroot` and organize `deploy/k8s/` into a full-stack 35-resource Kustomize bundle (2-replica anti-affinity `scheduler`, 120s-grace shell-free `eval-worker`, 6 PDBs, 2 HPAs, and `overlays/gvisor/`).

## Alternatives Considered

- **Add `go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp` to `go.mod`**: Pulls in a large gRPC/protobuf dependency tree; a 210-line stdlib OTLP/HTTP JSON exporter conforms to the OTLP v1 JSON wire schema accepted by Tempo, Jaeger, and OTel Collector with zero new dependencies.
- **Persist dynamic gateway membership into PostgreSQL on every tick**: Adds write amplification; resolving live membership in-memory from etcd `GatewayWatcher` keeps quorum sub-second while falling back cleanly to static `GATEWAY_INSTANCES` when discovery is disabled.

## Consequences & Trade-offs

- **Benefits**: Eliminates cross-lane inference head-of-line blocking, collapses Redis Pub/Sub connections by 2,000×, protects Kafka partitions and WAL replay from corrupt inputs, prevents multi-set replay cache thrashing, enables elastic Kubernetes gateway scaling during active canaries, lowers sandbox 409 conflicts by 61.1%, and produces real OTLP trace waterfalls with zero new Go dependencies.
- **Trade-offs**: Write-intent audit storage is process-local in memory (bounded to 4,096 executions FIFO); multi-replica `replay-proxy` deployments requiring cross-replica audit queries can swap in a shared Redis backend. Existing ClickHouse `traces` tables require `ALTER TABLE ... MODIFY TTL` outside fresh DDL initialization.

## Verification

- **Inference Bus**: Online completion during 200 ms eval TPM backoff dropped `239.75 ms → 0.54 ms` (443×); 2,000 concurrent online waiters used `1` Redis `SUBSCRIBE` (`2,000/2,000` delivered, `0` cross-talk); `20/20` corrupt Kafka messages routed to `llm.dlq` with `20/20` interleaved healthy messages delivered.
- **Collector, WAL & Config Durability**: 8×150 ms MinIO offloads accelerated `1,204.13 ms → 151.84 ms` (`7.93×`), high-priority anomalies flushed `16/16 (100%)` during blocked normal uploads, hot-path collector allocations dropped `23.5%` (`17 → 13 allocs/op`); corrupt WAL head quarantined with `100%` trailing segment recovery; `evohelix_config_degraded_mode` verified `1 → 0 → 1`.
- **Replay Proxy & Storage Retention**: 8 concurrent sealed sets × 1,024 calls reduced redundant object reads from `120` to `1` per set; 100-call L1 latency dropped `-28.7%` and L2_biz `-31.7%`; write-intent HTTP API, `OverlayStore`, and active-rollout-safe 24h GC verified.
- **Dynamic Gateway Quorum & Platform Controls**: Dynamic join/departure/late-join/fast-rollback quorum tests, 6s lease re-registration, `/healthz` + `/readyz` drain tests, and `4 MiB` / `32 MiB` HTTP `413` boundary tests all passed.
- **Sandbox Pool, Kustomize & OTLP Export**: Randomized warm-pod claiming reduced simulated 409 conflicts `6,000 → 2,332` (`-61.1%` across 10×100 rounds); `gvisor` `RuntimeClassName`, multi-profile isolation, OTLP/HTTP parent-child span export, `kubectl kustomize deploy/k8s` & `overlays/gvisor` (35 resources), Linux cross-compilation, and `8/8` bench Python unit tests all passed.
