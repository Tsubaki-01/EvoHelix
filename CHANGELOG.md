# Changelog

All notable changes to **EvoHelix** will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- **Double-SPI Pure-Platform Contracts & Runtime (`internal/protocol`, `internal/runner`, `internal/eval`, `test/fakes/`)**:
  - **`TargetAgent` SPI (`POST /v1/invoke`)**: Added `protocol.InvokeRequest`/`InvokeResponse` (`full` & `prefix_fork` modes, unified attempt-scoped `execution_id = "<task_id>/<attempt_id>"`) and `internal/runner` (`TargetAgent`, `HTTPRunner`, and `RunWithLease` 10s PostgreSQL `RenewLease` Fencing CAS heartbeats canceling in-flight requests immediately upon ownership loss).
  - **`RSIOptimizer` SPI & Pure `cmd/benchmark-service` (`internal/benchmark`, `cmd/benchmark-service`)**: Built AST-isolated benchmark and diagnostics service (zero `pgx`/`etcd` imports or `storage.OpenPostgres`/`OpenEtcd` calls) supporting ClickHouse `traces` + `trace_evaluations` badcase mining, extended PII redaction (email, 18-digit ID, phone, secrets), 20/80 Coreset splits, visible ASI diagnostics (`GET /v2/jobs/{id}/diagnostics`), Auto-Rubric drafting (`POST /v2/datasets/draft-rubrics`), MinIO HITL triage (`GET/POST /v2/triage`), immutable Experiment Causal Ledger & 4-dim non-dominated `ParetoFrontier` (`POST/GET /v2/experiments`, `GET /v2/experiments/pareto`), and threshold-triggered external optimizer webhooks (`POST /v1/optimize`).
  - **Protocol Test Doubles & E2E Double-SPI Suite (`test/fakes/mockagent`, `test/fakes/mockoptimizer`, `test/spi_integration_test.go`)**: Refactored `mockagent` into a pure `/v1/invoke` double, added `mockoptimizer` (`/v1/optimize`) to `cmd/testbed`, and verified both SPIs end-to-end in `TestDoubleSPI`.
- **Standalone Metered Inference Proxy & Unified Bus Routing (`cmd/inference-proxy`, `internal/inference`, `internal/model`)**:
  - **Standalone `cmd/inference-proxy` (`:8089`)**: Extracted OpenAI-compatible `POST /v1/chat/completions` proxying, Redis authoritative per-execution `cost_micros`/`llm_turns` metering (`GET /internal/executions/{id}/usage`), and `X-EvoHelix-Max-Cost-Micros` HTTP `429` (`budget_exceeded`) capping into an independent service.
  - **OpenAI Tool-Calling & Token Pricing (`internal/model`, `internal/protocol/inference.go`)**: Preserved `tools`, `tool_choice`, `tool_calls`, `tool_call_id`, `name`, `temperature`, `stream_options`, and `finish_reason` across Kafka round-trips, included tool schemas in `ReserveTokens`, and added per-million micro-dollar token pricing (`Spec.CostMicros`).
  - **Unified `Bus.SubmitSync` Reply Partitioning (`internal/inference/bus.go`)**: Routed `llm.reply.events` strictly by `ReplyTarget != ""` (sync HTTP proxy replies for both `online` and `eval` lanes → partitions `[0,1]` via `inference-sync-replies`) vs. `ReplyTarget == ""` (async PG Outbox Judge replies → partitions `[2,3]` via `eval-workers`), eliminating eval-lane sync/async collisions.
- **Structured Grading, Stateful Replay Overlay, Funnel Early-Abort & Sandbox Tamper Guards (`internal/protocol/rubric.go`, `internal/eval`, `internal/proxy`, `internal/workflow`, `internal/sandbox`, `deploy/k8s/sandbox/run.py`)**:
  - **Structured Rubric & Write-Intent Grading**: Added pure Layer 0 `ScoreRubric` (`essential`/`important`/`pitfall`/`veto`), `CheckWriteIntents` (numeric-safe JSON comparison), `SummarizeResults` (`pass@k`/`pass^k`), and `CompareRuns`; updated `eval.Engine` to send full trajectories to heterogeneous Judges with verbatim per-item `evidence`, verify `GET /v2/executions/{id}/writes`, and persist `rubric_results`, `write_checks`, `cost_micros`, `artifacts_ref`, and `safety_veto`.
  - **Multi-Trial Funnel, Early-Abort & Stateless A/B Compare**: Added `workflow.Store.RenewLease` (`heartbeat_at`), `AbortPendingTasks`, `trials_per_case` expansion, active-task-based `COMPLETED`/`ABORTED` finalization, `ShouldEarlyAbort` reaping, configurable `WORKER_DRAIN_TIMEOUT` (default `90s`), and stateless `POST /v2/jobs/ab-compare` + `GET /v2/jobs/compare`.
  - **Stateful `SessionOverlay` & Slash-Safe Audit (`internal/proxy/overlay.go`, `internal/proxy/transport_http.go`)**: Implemented copy-on-write execution-scoped `SessionOverlay` read-after-write consistency and slash-safe `GET /v2/executions/{id}/writes` for attempt-scoped IDs (`task/attempt`).
  - **Sandbox Tamper Guards**: Lifted the 29s sandbox timeout cap via `SANDBOX_MAX_TIMEOUT_SECONDS` (default `600s`), added `ProtectedPaths` stripping (`SanitizeFiles`), and implemented post-patch read-only `overlay_files` (`0444`) in `deploy/k8s/sandbox/run.py` with Python unit tests.
- **Two-Stage Sealed Gating, Cross-Model Pareto Gate & Online Semantic Breaker (`internal/release`, `cmd/release-controller`, `internal/benchmark/online_eval.go`, `deploy/`)**:
  - **Cross-Model 5-Dim Pareto Gate & Exclusive Sealed Control Plane**: Lifted the same-model restriction, upgraded `EvaluateGateWithTrials` (`pass^k`/`pass@k`, paired Win/Loss, `tool_error_rate`, `cost_micros` ROI, `p99`, `safety_veto`), added write-only `PUT /v2/sealed-datasets/{version}` (`datasets/sealed/*`), implemented two-stage `GATE_PENDING` → `SEALED_GATE_PENDING` → `READY_FOR_CANARY`/`REJECTED_OVERFIT`/`REJECTED_SAFETY` gating, enforced HTTP `403` on sealed job reads, and skipped MinIO artifact uploads for `is_sealed=true` tasks.
  - **Independent-Group Online Semantic Evaluator & Slow-Path Breaker**: Added `OnlineEvaluator` (`evohelix-online-eval` Kafka consumer group on `prod.traces`) appending to ClickHouse `trace_evaluations` and exporting additive Prometheus Counters (`evohelix_online_eval_{samples_total,score_sum,failures_total}`) integrated into `release`'s 30s sliding-window breaker to catch HTTP-200 silent hallucinations.
  - **Schema, Deployment & Documentation Suite**: Synchronized `deploy/sql/{postgres,clickhouse}.sql`, `deploy/{apps.yml,compose.windows.yml,prometheus.yml}`, and `deploy/k8s/base/{evaluation,services}.yaml`; added [Double-SPI Integration Reference](./docs/reference/spi.md) and [ADR-0008](./docs/architecture/adr/0008-double-spi-and-sealed-isolation.md).
- **Inference Bus Concurrency & Reliability (`internal/inference`, `deploy/docker-compose.yml`)**:
  - **Non-Blocking Per-Lane Quota Backoff (`internal/inference/pool.go`)**: Replaced synchronous `waitQuota` sleep in `scheduleModel` with per-lane non-blocking backoff timers and immediate deadline rejection, eliminating cross-lane head-of-line blocking (online completion during 200 ms eval TPM backoff dropped `239.75 ms → 0.54 ms`, `443×`).
  - **Gateway Pub/Sub Connection Multiplexing (`internal/inference/bus.go`)**: Collapsed per-request Redis subscriptions (`inference:notify:<id>`) into a single persistent gateway subscription (`inference:notify:gw:<gateway_id>`) backed by `sync.Map` waiters and reconnect backoff (verified `2,000` concurrent online waiters → `1` Redis `SUBSCRIBE`, `0` cross-talk).
  - **Kafka Poison-Pill DLQ (`internal/inference/{bus,lane}.go`, `deploy/docker-compose.yml`)**: Provisioned `llm.dlq` and quarantined malformed Kafka records with source metadata headers + `inference_poison_pill_total{topic,group}` counter while advancing offsets cleanly (`20/20` corrupt records isolated, `20/20` interleaved healthy records delivered).
- **Collector Concurrency, WAL Recovery & Config Durability (`internal/collector`, `internal/configcenter`)**:
  - **Bounded Concurrent MinIO Offload & Lane Isolation (`internal/collector/collector.go`)**: Split `high` and `normal` into independent drain loops and parallelized oversized (`>64 KiB`) MinIO uploads via `errgroup.SetLimit(8)` (`8×150 ms` accelerated `1,204.13 ms → 151.84 ms`, `7.93×`; `100%` high-priority isolation; `-23.5%` hot-path allocations).
  - **Corrupt WAL Quarantine & `fsync` Durability (`internal/collector/wal.go`, `internal/configcenter/routing.go`)**: Atomically quarantined structurally corrupt WAL head segments into `quarantine/` (`evohelix_collector_wal_corrupt_total`) so healthy trailing segments recover `100%`; added parent directory `fsync` to WAL and `STABLE_SNAPSHOT` (`tmp.Sync()` + `syncDir`) plus `evohelix_config_degraded_mode` Prometheus gauge.
- **Replay Proxy Scaling & Database Governance (`internal/proxy`, `deploy/sql/`, `internal/release`)**:
  - **Sharded LRU Replay Cache, $O(1)$ Indexes & Write-Intent Audit (`internal/proxy/{cache,audit,replay}.go`)**: Upgraded single-pointer manifest cache to a 4-shard bounded LRU (`32` sealed sets + `singleflight`, cutting 8-set redundant object fetches from `120` to `1` per set) with pre-built $O(1)$ `exact`/`biz` per-case indexes (`-28.7%` L1 and `-31.7%` L2_biz latency on 100-call cases); added `WriteAudit` + `GET /v2/executions/{id}/writes` API and zero-overhead optional `OverlayStore` hook.
  - **Database Indexes & Storage Retention (`deploy/sql/`, `internal/release/store.go`)**: Added PostgreSQL partial index `idx_eval_tasks_pending`, `idx_gateway_seconds_unix`, 24-hour `gateway_seconds` leader GC protecting active canary rollouts, and ClickHouse monthly partitioning + 30-day `TTL`.
- **High-Availability Control Plane & Platform Controls (`internal/configcenter`, `internal/release`, `internal/platform`)**:
  - **Dynamic etcd Gateway Discovery (`internal/configcenter/discovery.go`, `internal/release/`)**: Added 6-second etcd leases on `/evohelix/gateways/<gateway_id>` (2s keepalive, self-watch re-registration, revoke on shutdown) and live `GatewayWatcher` quorum in `release-controller` (`evohelix_release_active_gateways`), replacing static `GATEWAY_INSTANCES` fragility during K8s scaling/crashes.
  - **Unified Probes & HTTP Body Limits (`internal/platform/http.go`)**: Built `/healthz`, `/readyz` (immediate `503 draining` on `SIGTERM` + `SHUTDOWN_DRAIN_DELAY`, snapshot-aware gateway readiness, `PLATFORM_PROBE_ADDR` for headless workers), and `4 MiB` default / `32 MiB` bulk `MaxBytesReader` returning HTTP `413`.
  - **Independent Control-Plane & Evolution Services (`cmd/release-controller`, `cmd/evolution-worker`, `cmd/testbed`)**: Split canary release control (`:8088`) and offline ClickHouse badcase evolution (`:8086`) into standalone services collaborating over HTTP (`GET /datasets/{version}`, `GET /datasets/{version}/summary`, `GET /configs/{version}`, `GET /releases`), and consolidated local test fakes into `cmd/testbed` (`mock-llm | demo-tools | mock-agent`).
- **Cloud-Native Sandbox, Kustomize & OTLP Observability (`internal/sandbox`, `internal/platform/otel.go`, `deploy/`)**:
  - **Randomized Sandbox Claiming, `RuntimeClassName` & Multi-Image Profiles (`internal/sandbox/`)**: Added `math/rand/v2` random start offset warm-pod claiming (`-61.1%` simulated 409 CAS conflicts across 10×100 rounds), `SANDBOX_RUNTIME_CLASS` (`gvisor`/`kata`), and multi-image `SANDBOX_PROFILES` (`evohelix.io/profile`).
  - **Zero-Dependency OTLP/HTTP Span Export (`internal/platform/otel.go`)**: Added standard OTLP v1/HTTP JSON `BatchSpanProcessor` activated via `OTEL_EXPORTER_OTLP_ENDPOINT` with `ShutdownTracing` flush on exit.
  - **Full-Stack Kubernetes Kustomize & Distroless Images (`deploy/k8s/`, `deploy/Dockerfile`)**: Switched Go runtime images to shell-free `gcr.io/distroless/static-debian12:nonroot` and organized `deploy/k8s/` into a validated 35-resource Kustomize bundle (2-replica anti-affinity `scheduler` & `release-controller`, `120s`-grace shell-free `eval-worker`, 6 PDBs, 2 HPAs, and `overlays/gvisor/`).
  - **Architecture Decision Record & CI**: Added [ADR-0007](./docs/architecture/adr/0007-high-concurrency-ha-cloud-native-hardening.md), updated bench v2 scenarios (`8/8` Python unit tests), and enabled `go test -race -count=1 ./...` in `.github/workflows/ci.yml`.

### Changed

- **Pure Edge Gateway (`cmd/gateway`, `internal/gateway`)**: Removed embedded `gw.Queue`, `internal/inference`, `internal/model`, and Redis dependencies from `cmd/gateway`; added `X-Config-Ref` header forwarding and extended `POST /v1/feedback` (`signal_type`, `signal_value`, `correction_text`, `loop_detected`) synced through `cmd/trace-ingester`.
- **Single-Writer MinIO Prefixes (`internal/eval`, `internal/release`, `internal/benchmark`)**: Isolated visible datasets under `datasets/visible/*` and sealed holdout datasets under `datasets/sealed/*` (exclusive to `release-controller`), with `benchmark/*` owned exclusively by `benchmark-service`.
- **Opaque Config Envelopes (`internal/configcenter`)**: Stored immutable `protocol.ConfigEnvelope` payloads independent of prompt-message schemas.
- **Snake-Case GateResult Schema (`internal/protocol`, `internal/release`)**: Standardized `GateResult` JSON fields to `status`, `baseline`, `candidate`, and `checks`.

### Removed

- Removed legacy hardcoded 5-step fake evaluation engine (`stepPlanLLM`/`stepToolCall`/`stepFinalLLM` in `internal/eval/engine.go`), deprecated `protocol.BuildMessages`, hardcoded mutation strategies (`internal/evolution/`), and `cmd/evolution-worker/`.
- Removed legacy monolithic `cmd/canary-controller`, standalone `cmd/mock-llm` / `cmd/demo-tools`, shell-dependent `/bin/sh` `preStop` hook on `eval-worker`, and unused `github.com/Workiva/go-datastructures` dependency.

### Fixed

- **Case-sensitive train/regression split (`internal/evolution/generate.go`)**: Lowercased `normalizedIdentity` so case-variant inputs hash to the same 20/80 split partition without data leakage.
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
