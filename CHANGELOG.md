# Changelog

All notable changes to **EvoHelix** will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- **Double-SPI Pure-Platform Contracts & Runtime (`internal/protocol`, `internal/runner`, `internal/eval`, `test/fakes/`)**:
  - **`TargetAgent` SPI (`POST /v1/invoke`)**: Added `protocol.InvokeRequest`/`InvokeResponse` (`full` & `prefix_fork` modes, unified attempt-scoped `execution_id = "<task_id>/<attempt_id>"`) and `internal/runner` (`TargetAgent`, `HTTPRunner`, and `RunWithLease` 10s PostgreSQL `RenewLease` Fencing CAS heartbeats canceling in-flight requests immediately upon ownership loss).
  - **`RSIOptimizer` SPI & Pure `cmd/benchmark-service` (`internal/benchmark`, `cmd/benchmark-service`)**: Built AST-isolated benchmark and diagnostics service (`:8086`, zero `pgx`/`etcd` imports or `storage.OpenPostgres`/`OpenEtcd` calls) supporting ClickHouse `traces` + `trace_evaluations` badcase mining, extended PII redaction (email, 18-digit ID, phone, secrets), case-insensitive 20/80 Coreset splits, visible ASI diagnostics (`GET /v2/jobs/{id}/diagnostics`), Auto-Rubric drafting (`POST /v2/datasets/draft-rubrics`), MinIO HITL triage (`GET/POST /v2/triage`), immutable Experiment Causal Ledger & 4-dim non-dominated `ParetoFrontier` (`POST/GET /v2/experiments`, `GET /v2/experiments/pareto`), and threshold-triggered external optimizer webhooks (`POST /v1/optimize`).
  - **Unified Protocol Test Doubles & E2E Double-SPI Suite (`cmd/testbed`, `test/fakes/`, `test/spi_integration_test.go`)**: Consolidated local/CI fakes into `cmd/testbed` (`mock-llm | demo-tools | mock-agent | mock-optimizer`), refactored `mockagent` into a pure `/v1/invoke` double, added `mockoptimizer` (`/v1/optimize`), and verified both SPIs end-to-end in `TestDoubleSPI`.
- **Standalone Metered Inference Proxy & Inference Bus Hardening (`cmd/inference-proxy`, `internal/inference`, `internal/model`, `deploy/docker-compose.yml`)**:
  - **Standalone `cmd/inference-proxy` (`:8089`)**: Extracted OpenAI-compatible `POST /v1/chat/completions` proxying, Redis authoritative per-execution `cost_micros`/`llm_turns` metering (`GET /internal/executions/{id}/usage`), and `X-EvoHelix-Max-Cost-Micros` HTTP `429` (`budget_exceeded`) capping into an independent service.
  - **OpenAI Tool-Calling & Token Pricing (`internal/model`, `internal/protocol/inference.go`)**: Preserved `tools`, `tool_choice`, `tool_calls`, `tool_call_id`, `name`, `temperature`, `stream_options`, and `finish_reason` across Kafka round-trips, included tool schemas in `ReserveTokens`, and added per-million micro-dollar token pricing (`Spec.CostMicros`).
  - **Unified `Bus.SubmitSync` Routing & Pub/Sub Multiplexing (`internal/inference/bus.go`)**: Routed `llm.reply.events` strictly by `ReplyTarget != ""` (sync HTTP proxy replies for both `online` and `eval` lanes → partitions `[0,1]` via `inference-sync-replies`) vs. `ReplyTarget == ""` (async PG Outbox Judge replies → partitions `[2,3]` via `eval-workers`), eliminating eval-lane sync/async collisions; collapsed per-request Redis subscriptions into a single persistent channel (`inference:notify:gw:<id>`) backed by `sync.Map` waiters and reconnect backoff (verified `2,000` concurrent waiters → `1` Redis `SUBSCRIBE`, `0` cross-talk).
  - **Non-Blocking Per-Lane Quota Backoff & Poison-Pill DLQ (`internal/inference/{pool,bus,lane}.go`)**: Replaced synchronous `waitQuota` sleep in `scheduleModel` with per-lane non-blocking backoff timers (`online` wait during 200 ms `eval` TPM backoff dropped `239.75 ms → 0.54 ms`, `443×`); provisioned `llm.dlq` to quarantine malformed Kafka records with source metadata headers + `inference_poison_pill_total{topic,group}` while advancing offsets cleanly (`20/20` corrupt isolated, `20/20` healthy delivered).
- **Collector Concurrency, WAL Recovery & Config Durability (`internal/collector`, `internal/configcenter`)**:
  - **Bounded Concurrent MinIO Offload & Lane Isolation (`internal/collector/collector.go`)**: Split `high` and `normal` into independent drain loops and parallelized oversized (`>64 KiB`) MinIO uploads via `errgroup.SetLimit(8)` (`8×150 ms` accelerated `1,204.13 ms → 151.84 ms`, `7.93×`; `100%` high-priority isolation; `-23.5%` hot-path allocations).
  - **Corrupt WAL Quarantine & `fsync` Durability (`internal/collector/wal.go`, `internal/configcenter/routing.go`)**: Atomically quarantined structurally corrupt WAL head segments into `quarantine/` (`evohelix_collector_wal_corrupt_total`) so healthy trailing segments recover `100%`; added parent directory `fsync` to WAL and `STABLE_SNAPSHOT` (`tmp.Sync()` + `syncDir`) plus `evohelix_config_degraded_mode` Prometheus gauge.
- **Structured Grading, Stateful Replay Overlay, Funnel Early-Abort & Database Governance (`internal/protocol/rubric.go`, `internal/eval`, `internal/proxy`, `internal/workflow`, `deploy/sql/`)**:
  - **Sharded LRU Replay Cache, $O(1)$ Indexes, Stateful `SessionOverlay` & Write-Intent Audit (`internal/proxy/`)**: Upgraded single-pointer manifest cache to a 4-shard bounded LRU (`32` sealed sets + `singleflight`, cutting 8-set redundant fetches `120 → 1` per set) with pre-built $O(1)$ `exact`/`biz` per-case indexes (`-28.7%` L1 and `-31.7%` L2_biz latency on 100-call cases); added copy-on-write execution-scoped `SessionOverlay` read-after-write consistency and slash-safe `WriteAudit` (`GET /v2/executions/{id}/writes`) for attempt-scoped IDs (`task/attempt`).
  - **Structured Rubric & Write-Intent Grading**: Added pure Layer 0 `ScoreRubric` (`essential`/`important`/`pitfall`/`veto`), `CheckWriteIntents` (numeric-safe JSON comparison), `SummarizeResults` (`pass@k`/`pass^k`), and `CompareRuns`; updated `eval.Engine` to send full trajectories to heterogeneous Judges with verbatim per-item `evidence`, verify `GET /v2/executions/{id}/writes`, and persist `rubric_results`, `write_checks`, `cost_micros`, `artifacts_ref`, and `safety_veto`.
  - **Multi-Trial Funnel, Early-Abort & Stateless A/B Compare**: Added `workflow.Store.RenewLease` (`heartbeat_at`), `AbortPendingTasks`, `trials_per_case` expansion, active-task-based `COMPLETED`/`ABORTED` finalization, `ShouldEarlyAbort` reaping, configurable `WORKER_DRAIN_TIMEOUT` (default `90s`), and stateless `POST /v2/jobs/ab-compare` + `GET /v2/jobs/compare`.
  - **Database Indexes & Storage Retention (`deploy/sql/`, `internal/release/store.go`)**: Synchronized PostgreSQL/ClickHouse schemas, added partial index `idx_eval_tasks_pending`, `idx_gateway_seconds_unix`, 24-hour `gateway_seconds` leader GC protecting active canary rollouts, and ClickHouse monthly partitioning + 30-day `TTL` across `traces` and `trace_evaluations`.
- **Standalone Release Control, Two-Stage Sealed Gate & Online Semantic Breaker (`cmd/release-controller`, `internal/release`, `internal/configcenter`, `internal/benchmark/online_eval.go`)**:
  - **Standalone `cmd/release-controller` & Dynamic etcd Gateway Discovery (`:8088`)**: Split release control into an independent HA service collaborating with `scheduler` over HTTP (`GET /datasets/{version}/summary`, `GET /configs/{version}`); added 6-second etcd gateway leases on `/evohelix/gateways/<gateway_id>` and live `GatewayWatcher` quorum (`evohelix_release_active_gateways`), replacing static `GATEWAY_INSTANCES` fragility during K8s scaling/crashes.
  - **Cross-Model 5-Dim Pareto Gate & Exclusive Sealed Control Plane**: Lifted the same-model restriction, upgraded `EvaluateGateWithTrials` (`pass^k`/`pass@k`, paired Win/Loss, `tool_error_rate`, `cost_micros` ROI, `p99`, `safety_veto`), added write-only `PUT /v2/sealed-datasets/{version}` (`datasets/sealed/*`), implemented two-stage `GATE_PENDING` → `SEALED_GATE_PENDING` → `READY_FOR_CANARY`/`REJECTED_OVERFIT`/`REJECTED_SAFETY` gating, enforced HTTP `403` on sealed job reads, and skipped MinIO artifact uploads for `is_sealed=true` tasks.
  - **Independent-Group Online Semantic Evaluator & Slow-Path Breaker**: Added `OnlineEvaluator` (`evohelix-online-eval` Kafka consumer group on `prod.traces`) appending to ClickHouse `trace_evaluations` and exporting additive Prometheus Counters (`evohelix_online_eval_{samples_total,score_sum,failures_total}`) integrated into `release`'s 30s sliding-window breaker to catch HTTP-200 silent hallucinations.
- **Cloud-Native Sandbox Hardening, Platform Controls, Kustomize & OTLP Observability (`internal/sandbox`, `internal/platform`, `deploy/`)**:
  - **Sandbox Tamper Guards, Randomized Claiming & Multi-Image Profiles (`internal/sandbox/`, `deploy/k8s/sandbox/run.py`)**: Lifted the 29s timeout cap via `SANDBOX_MAX_TIMEOUT_SECONDS` (default `600s`), added `ProtectedPaths` stripping (`SanitizeFiles`) and post-patch read-only `overlay_files` (`0444`) with Python unit tests; added `math/rand/v2` random start offset warm-pod claiming (`-61.1%` simulated 409 CAS conflicts), `SANDBOX_RUNTIME_CLASS` (`gvisor`/`kata`), and multi-image `SANDBOX_PROFILES` (`evohelix.io/profile`).
  - **Unified Probes, HTTP Body Limits & Zero-Dependency OTLP Export (`internal/platform/`)**: Built `/healthz`, `/readyz` (immediate `503 draining` on `SIGTERM` + `SHUTDOWN_DRAIN_DELAY`, snapshot-aware gateway readiness, `PLATFORM_PROBE_ADDR` for headless workers), `4 MiB` default / `32 MiB` bulk `MaxBytesReader` (`413`), and standard OTLP v1/HTTP JSON `BatchSpanProcessor` activated via `OTEL_EXPORTER_OTLP_ENDPOINT` with `ShutdownTracing` flush.
  - **Full-Stack Kubernetes Kustomize, Distroless Images & Documentation (`deploy/`, `docs/`)**: Switched Go runtime images to shell-free `gcr.io/distroless/static-debian12:nonroot`, synced Compose/Prometheus manifests, and organized `deploy/k8s/` into a validated 39-resource Kustomize bundle (9 Deployments including 2-replica anti-affinity `scheduler` & `release-controller` and `120s`-grace shell-free `eval-worker`, 8 Services, 7 PDBs, 3 HPAs, KEDA `ScaledObject`, and `overlays/gvisor/`); added [Double-SPI Integration Reference](./docs/reference/spi.md), [ADR-0007](./docs/architecture/adr/0007-high-concurrency-ha-cloud-native-hardening.md), [ADR-0008](./docs/architecture/adr/0008-double-spi-and-sealed-isolation.md), and `go test -race -count=1 ./...` in `.github/workflows/ci.yml`.

### Changed

- **Pure Edge Gateway (`cmd/gateway`, `internal/gateway`)**: Removed embedded `gw.Queue`, `internal/inference`, `internal/model`, and Redis dependencies from `cmd/gateway`; added `X-Config-Ref` header forwarding and extended `POST /v1/feedback` (`signal_type`, `signal_value`, `correction_text`, `loop_detected`) synced through `cmd/trace-ingester`.
- **Single-Writer MinIO Prefixes (`internal/eval`, `internal/release`, `internal/benchmark`)**: Isolated visible datasets under `datasets/visible/*` and sealed holdout datasets under `datasets/sealed/*` (exclusive to `release-controller`), with `benchmark/*` owned exclusively by `benchmark-service`.
- **Opaque Config Envelopes (`internal/configcenter`)**: Stored immutable `protocol.ConfigEnvelope` payloads independent of prompt-message schemas.
- **Snake-Case GateResult Schema (`internal/protocol`, `internal/release`)**: Standardized `GateResult` JSON fields to `status`, `baseline`, `candidate`, and `checks`.

### Removed

- Removed legacy hardcoded 5-step fake evaluation engine (`stepPlanLLM`/`stepToolCall`/`stepFinalLLM` in `internal/eval/engine.go`), deprecated `protocol.BuildMessages`, hardcoded mutation strategies (`internal/evolution/`), and legacy `cmd/evolution-worker/`.
- Removed legacy monolithic `cmd/canary-controller`, standalone `cmd/mock-llm` / `cmd/demo-tools`, shell-dependent `/bin/sh` `preStop` hook on `eval-worker`, and unused `github.com/Workiva/go-datastructures` dependency.

### Fixed

- **Unvalidated judge score aggregation (`internal/release/gate.go`)**: Rejected NaN and out-of-range (`[0, 1]`) `JudgeScore` values during offline gate summarization.
- **Duplicate gateway instance quorum entries (`internal/release/rollout.go`)**: Deduplicated `GATEWAY_INSTANCES` entries in `Instances()`.
- **NaN-safe judge reply validation (`internal/eval/state.go`)**: Guarded judge score bounds using `!(*score >= 0 && *score <= 1)`.
- **Nonzero etcd revision on failed route apply (`internal/configcenter/routing.go`)**: Returned revision `0` from `reload()` when config fetch fails so `watchLoop` forces a full reload instead of skipping recovery.
- **Single-close subscription channel safety (`internal/inference/bus.go`)**: Guarded `close(b.ready)` on `!connected && msg.Kind == "subscribe"` to prevent panics on duplicate Redis subscription notifications.

## [0.1.0] - 2026-11-28

### Added

- **Documentation Suite**: Added complete three-layer open-source documentation structure (`README.md`, `README_zh.md`, `CONTRIBUTING.md`, `CHANGELOG.md`, `SECURITY.md`, `.github/` templates, Diataxis-aligned `docs/` with 6 ADRs, API/CLI/Metrics references, and benchmark overview).
- **Online Gateway & Memory-Safe Collector (`cmd/gateway`, `internal/collector`, `internal/configcenter`)**:
  - OpenAI-compatible SSE streaming pass-through with `sync.Pool` 16 KiB stream buffers and W3C Trace Context (`traceparent`) propagation.
  - Dual Vyukov lock-free MPMC ring buffers (`high` / `normal`), atomic `256 MiB` byte budget with `10%` high-priority reserve, adaptive memory-fill tail sampling, `>64 KiB` MinIO streaming offload, and crash-safe framed binary WAL (`512 MiB` cap, `128 MiB` high reserve).
  - Session-sticky canary routing (`crc32 % 100`) backed by etcd Watch with local stable snapshot fallback and automatic `ErrCompacted` recovery.
- **Deterministic Record-and-Replay Proxy (`cmd/replay-proxy`, `internal/proxy`)**:
  - Three-tier matching: L1 normalized exact SHA-256, L2 structured business-key + Jaccard similarity fallback, and L3 read/write split (`safe_mock` for write tools, cached live read with backfill for read-only tools).
  - PostgreSQL transaction advisory locks (`pg_advisory_xact_lock_shared` / `pg_advisory_xact_lock`) ensuring zero missing recordings across concurrent `Record` and `Seal` calls.
  - Immutable sealed-set in-memory `sync.Map` caching layered over Redis and MinIO.
- **Distributed Evaluation Scheduler & Engine (`cmd/scheduler`, `cmd/worker`, `internal/scheduler`, `internal/engine`)**:
  - etcd leader election for single-active job expansion, lease recovery, outbox publishing, and sandbox pool reconciliation.
  - PostgreSQL step-based state machine (`PENDING` → `RUNNING` → `WAITING_LLM` → `SUCCEEDED`/`FAILED`) with `FOR UPDATE SKIP LOCKED`, monotonic `attempt_id` Fencing Token CAS, and Transactional Outbox.
  - Two-layer liveness leases (etcd `6s` node lease + PG `30s` step lease) and `SIGTERM` graceful worker drain.
- **Async Pull Inference Bus (`cmd/model-consumer`, `internal/inference`, `internal/model`)**:
  - Per-model physically isolated Kafka topics (`llm.req.online`, `llm.req.eval.<model>`, `llm.reply.events` split across partitions `[0,1]` online / `[2,3]` eval).
  - Distributed Redis Lua continuous dual RPM/TPM token buckets with 1-second transit-jitter headroom.
  - `9:1` guaranteed-floor weighted fair slot scheduler (`FairSlotScheduler`) with `100%` idle slot borrowing and Redis Pub/Sub online reply wakeup.
- **Hardened Kubernetes Sandbox Pool & KEDA (`internal/sandbox`, `deploy/k8s/`)**:
  - `SharedInformer`-backed one-shot Warm Pod Pool using Kubernetes `resourceVersion` CAS leasing and TTL orphan reaping.
  - Hardened container defaults: non-root UID/GID `1000`, read-only rootfs, dropped `ALL` capabilities, `RuntimeDefault` seccomp, `64 MiB` `/tmp` `emptyDir`, deny-all egress `NetworkPolicy`, and `LimitRange` (`128 MiB` / `500m` CPU).
  - KEDA `ScaledObject` with PostgreSQL (`PENDING`/`RUNNING` count) and Kafka (`llm.reply.events` partitions `2,3` lag) dual triggers for `0→N→0` scaling.
- **Self-Evolution & Dual-Path Canary Release (`cmd/canary-controller`, `internal/evolution`, `internal/release`)**:
  - ClickHouse badcase mining (`cmd/trace-ingester` + `internal/evolution`), PII redaction, deterministic 20/80 train/regression split, and pluggable `few_shot` / `llm_diff` evolution strategies.
  - Paired 4-metric offline quality gate (`pass_rate`, `tool_error_rate`, `avg_agent_tokens < +10%`, `p99_latency_ms`) with strict Agent vs Judge token separation.
  - Stepped `5→25→50→100%` canary rollout with fast-path (`3×1s` buckets, `≥50/s`, `>20%` err) and slow-path (`30s` Prometheus sliding window) automatic circuit breaking.
- **Observability & Benchmark Suite (`deploy/`, `bench/`)**:
  - Prometheus (`1s` scrape across 7 jobs) and provisioned Grafana 15-panel `EvoHelix` dashboard.
  - Full-scale `M0–M8` automated benchmark & chaos verification suite (`bench/run.py` + stdlib `bench/loadgen`) with audited results in `bench/results/REPORT.md`.

### Fixed

- **Per-request `http.Transport` connection leak (`internal/model/client.go`)**: Replaced per-call client instantiation with a `sync.OnceValue` shared HTTP client (`MaxIdleConns=4096`, `MaxIdleConnsPerHost=2048`), recovering hot-path throughput `22.9×` (`745 → 17,031 QPS`) and eliminating M2 502 errors.
- **False-full drops under ring contention (`internal/collector/ring.go`)**: Replaced third-party ring buffer `Offer` with a typed Vyukov bounded MPMC sequence ring buffer, bringing high-priority anomaly capture to `100.00%` (`1,029/1,029`) with `0` `queues_full` drops.
- **Hot L1/L2 double Redis RTT (`internal/proxy/replay.go`)**: Cached immutable sealed case entries and responses in `cachedManifest` (`sync.Map`), reducing warm server L1 P50 latency `11×` (`0.840 → 0.077 ms`) and increasing 128-concurrency throughput to `21,305 QPS`.
- **Burst-drain transit-jitter HTTP 429s (`internal/inference/quota.go`)**: Reserved 1-second burst headroom in the Redis Lua dual token bucket while keeping full steady refill rates, eliminating upstream 429s (`0 / 83,495`, `99.98%` RPM utilization).

[Unreleased]: https://github.com/Tsubaki-01/EvoHelix/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/Tsubaki-01/EvoHelix/commits/17b869d
