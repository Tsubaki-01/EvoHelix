# System Architecture Overview

**EvoHelix** is a **pure-platform distributed AgentOps & evaluation infrastructure** designed around two core invariants: **improving an AI agent continuously must never degrade online serving stability, cause external side effects during evaluation, or lose state across crashes**, and **the platform core must remain completely decoupled from both agent execution loops and optimization/mutation algorithms**.

To enforce those invariants, EvoHelix splits workloads into four strictly layered package tiers enforced at compile time (`internal/arch_test.go`), 9 independent runtime services, and two external HTTP SPIs ([Double-SPI Integration Reference](../reference/spi.md)).

---

## 1. End-to-End Topology

```mermaid
flowchart TB
    subgraph External["External Pluggable SPIs (Zero Built-in Agent Loop / Zero Built-in RSI Algorithms)"]
        ExtAgent["External TargetAgent<br/>(POST /v1/invoke)"]
        ExtOpt["External RSIOptimizer<br/>(POST /v1/optimize)"]
    end

    subgraph Online["Online Serving & Capture Plane"]
        Clients["Online Clients"] --> GW["Gateway Replicas<br/>Pure Edge Proxy + X-Config-Ref + Implicit Feedback<br/>Dual Vyukov Rings + 256 MiB Budget + WAL"]
        GW -->|"Forwarded + X-Config-*"| ExtAgent
        GW -->|"prod.traces (LZ4, acks=1)"| Kafka[("Kafka")]
        GW -->|">64 KiB payloads (traces/*)"| MinIO[("MinIO")]
        GW -.->|"1s fast buckets"| Rel["Release Controller<br/>5-Dim Pareto + Two-Stage Sealed Gate"]
        GW -.->|"Watch /evohelix/config/route"| Etcd[("etcd")]
    end

    subgraph Benchmark["OLAP, Diagnostics & Benchmark Plane (Zero PG / Zero etcd)"]
        Kafka --> Ingester["Trace Ingester (Pure ETL)"] --> CK[("ClickHouse<br/>traces + trace_evaluations")]
        Kafka -.->|"Independent Group: evohelix-online-eval"| Bmk["Benchmark Service<br/>Mining / PII / Coreset / ASI Diagnostics<br/>Auto-Rubric / HITL Triage / Experiment Ledger & Pareto"]
        Bmk -->|"Append trace_evaluations"| CK
        Bmk <-->|"benchmark/* & visible artifacts/*"| MinIO
        Bmk -->|"Webhook POST /v1/optimize"| ExtOpt
        ExtOpt <-->|"Visible Diagnostics / Ledger / Pareto"| Bmk
        ExtOpt -->|"POST /releases"| Rel
    end

    subgraph Eval["Distributed Evaluation & Sandbox Plane"]
        Rel -->|"Visible & Sealed Eval Jobs"| PG[("PostgreSQL<br/>State Machine & Outbox")]
        Rel -.->|"Exclusive datasets/sealed/*"| MinIO
        Sched["Scheduler (etcd Leader)<br/>Funnel Early-Abort & AB-Compare"] <-->|"Expand / Lease Reclaim / Outbox"| PG
        ExtOpt <-->|"Configs / Visible Datasets / Jobs / AB-Compare"| Sched
        Sched -->|"llm.req.eval.<model>"| Kafka
        Worker["Eval Workers (KEDA 0..8)"] <-->|"SKIP LOCKED / 10s RenewLease CAS"| PG
        Worker -->|"TargetAgent SPI: POST /v1/invoke"| ExtAgent
        ExtAgent -->|"L1 / L2 / L3 + SessionOverlay + WriteAudit"| Proxy["Replay Proxy<br/>4-Shard LRU + PG Advisory Lock"]
        Worker -->|"ProtectedPaths + Read-Only Overlay"| Sandbox["K8s Warm Pod Pool<br/>evohelix-sandboxes"]
    end

    subgraph Inference["Metered Async Pull Inference Plane"]
        ExtAgent -->|"OpenAI /v1/chat/completions + Cost Cap"| IProxy["Inference Proxy (:8089)<br/>SubmitSync + Redis Usage Metering"]
        IProxy <-->|"SubmitSync -> llm.reply.sync"| Kafka
        Kafka -->|"llm.req.online + llm.req.eval.*"| Consumer["Model Consumer<br/>Per-Model Pools + 9:1 Fair Slots"]
        Consumer <-->|"Lua Dual RPM/TPM"| Redis[("Redis")]
        IProxy <-->|"inference:usage:<exec_id> & Pub/Sub Mux"| Redis
        Consumer --> Upstream["LLM Providers / Testbed Mock LLM"]
        Consumer -->|"llm.reply.sync / llm.reply.eval"| Kafka
        Kafka -.->|"async judge replies (llm.reply.eval)"| Worker
    end

    subgraph Observability["Observability & Control"]
        GW -.-> Prom[("Prometheus (1s scrape)")]
        Proxy -.-> Prom
        IProxy -.-> Prom
        Consumer -.-> Prom
        Sched -.-> Prom
        Bmk -.->|"evohelix_online_eval_* Counter"| Prom
        Rel -.->|"30s slow + semantic window"| Prom
        Rel -->|"Generation CAS"| Etcd
        Prom --> Grafana["Grafana (15 Panels)"]
    end
```

---

## 2. Storage & State Boundaries

Each storage system owns a single class of state, and MinIO enforces strict single-writer prefix ownership—eliminating cross-service write collisions and L3 holdout leakage:

| Store | Role | Key Data Structures & Ownership |
| :--- | :--- | :--- |
| **PostgreSQL** (`deploy/sql/postgres.sql`) | Strongly consistent OLTP state machine | `eval_jobs` (`trials_per_case`, `mode`, `early_abort`, `is_sealed`), `eval_tasks` (`trial_idx`, `heartbeat_at`, `ABORTED` status, `idx_eval_tasks_pending`, `attempt_id`, `lease_expire_at`, Transactional Outbox), `eval_results` (`(job_id, case_id, trial_idx)` PK, `cost_micros`, `artifacts_ref`, `rubric_results`, `write_checks`, `safety_veto`), `config_releases` (`sealed_dataset_version`, `sealed_*_job_id`, `sealed_gate_result`), `release_history`, `gateway_seconds` (24h GC), `gateway_current_route`, and `replay-proxy` advisory locks |
| **etcd** | Linearizable coordination & low-latency config distribution | `/evohelix/config/versions/<ver>` (immutable `ConfigEnvelope`), `/evohelix/config/route` (canary routing pointer guarded by `generation` CAS), `/evohelix/scheduler/leader`, `/evohelix/release/leader`, `/evohelix/gateways/<id>` (6s dynamic gateway leases), `/workers/<id>` (6s worker liveness leases) |
| **Kafka** | Durable asynchronous streaming & physical model isolation | `prod.traces` (consumed independently by `trace-ingesters` and `evohelix-online-eval`), `llm.req.online`, `llm.req.eval.<model>` (4 partitions each), `llm.reply.sync` (sync HTTP replies `ReplyTarget != ""`), `llm.reply.eval` (async PG Outbox Judge replies `ReplyTarget == ""`), `llm.dlq` |
| **ClickHouse** (`deploy/sql/clickhouse.sql`) | Append-only OLAP trace & semantic evaluation analytics | `traces` (30-day TTL, including `output`/`output_ref`/`output_state`, `signal_type`, `signal_value`, `correction_text`, `loop_detected`) written exclusively by `trace-ingester`; append-only `trace_evaluations` (30-day TTL, zero `ALTER TABLE UPDATE` mutations) written exclusively by `benchmark-service` |
| **MinIO** | Single-writer immutable object & blob storage | `traces/*` / `bodies/*` (`gateway` offload), `recordings/*` (`replay-proxy`), `datasets/visible/*` (`scheduler`), `datasets/sealed/*` (exclusive `release-controller` write), `artifacts/*` (`worker`, skipped when `is_sealed=true`), `benchmark/*` (`benchmark-service`: `triage/`, `experiments/`, `calibrations/`, `dedup/families.json`) |
| **Redis** | Sub-millisecond coordination, metering & hot caching | `inference:quota:<provider>:<model>` (Lua continuous RPM/TPM buckets), `inference:reply:<id>` + `inference:notify:gw:<id>` (single-connection multiplexed Pub/Sub wakeup), `inference:usage:<execution_id>` (authoritative token/cost/turn metering), `replay:overlay:{<execution_id>}` & `replay:audit:{<execution_id>}` (atomic `EVALSHA` Lua shared replay state), `evo:record:<key>` (1h replay proxy cache) |

---

## 3. Subsystem Deep Dive

### 3.1 Online Gateway & Memory-Safe Collector (`cmd/gateway`, `internal/collector`, `internal/configcenter`)

- **Hot-Path Isolation**: Requests stream through `gateway` using a `sync.Pool` of 16 KiB buffers and a shared `http.Transport` (`MaxIdleConns=4096`, `MaxIdleConnsPerHost=2048`). Full-traffic metrics (`requests`, `failed`, `latency_ms`, `ttft_ms`, `tool_calls`, `tool_errors`) are recorded **before** trace sampling so canary decisions never suffer sampling bias.
- **Dual Lock-Free Rings & Byte Budget**: Trace capture uses two typed Vyukov bounded MPMC ring buffers (`high` and `normal`, 4,096 slots each) and a hard atomic memory budget (`COLLECTOR_BUDGET_BYTES`, default `256 MiB`). The top `10%` is reserved exclusively for high-priority anomalies (HTTP/tool errors, `latency >= SLOW_THRESHOLD`, or negative user feedback).
- **Adaptive Tail Sampling**: At `Capture.Finish`, high-priority events are always retained (`100%`). Normal traces are deterministically hashed by `trace_id` against a piecewise retention curve: `100%` up to `60%` fill → linear drop to `20%` at `70%` → linear drop to `0%` at `90%`.
- **Object Offload & Framed WAL**: Independent `high` and `normal` drain loops parallelize `>64 KiB` MinIO offloads via `errgroup.SetLimit(8)` so slow normal uploads never stall high-priority anomalies. If Kafka is unreachable, failed batches spill into crash-safe length-prefixed binary WAL segments (`512 MiB` cap, `128 MiB` high reserve) with parent directory `fsync`; structurally corrupt head segments are atomically quarantined into `quarantine/` (`evohelix_collector_wal_corrupt_total`) so healthy trailing segments recover 100%.

### 3.2 Three-Tier Deterministic Replay Proxy (`cmd/replay-proxy`, `internal/proxy`)

```mermaid
flowchart TD
    Req["POST /tools/{name}<br/>X-Replay-Mode: replay"] --> Norm["Strip Volatile Fields<br/>Compute Exact SHA-256 + Business Key + Tokens"]
    Norm --> L1{"L1 Exact Match?<br/>(tool + exact_hash + occurrence)"}
    L1 -->|Yes| HitL1["Return Sealed Response<br/>X-Replay-Source: L1<br/>(in-memory sync.Map -> Redis -> MinIO)"]
    L1 -->|No| RO{"Policy: read_only?"}
    RO -->|No| WriteMock["Return Safe Mock<br/>X-Replay-Source: mock_write<br/>(Zero Live Side Effects)"]
    RO -->|Yes| L2Biz{"L2 Business Key Unique Match?"}
    L2Biz -->|Yes| HitL2B["Return Sealed Response<br/>X-Replay-Source: L2 (L2_biz)"]
    L2Biz -->|No / Ambiguous| L2Sim{"L2 Jaccard >= l2_min_similarity?"}
    L2Sim -->|Yes| HitL2S["Return Sealed Response<br/>X-Replay-Source: L2 (L2_sim)"]
    L2Sim -->|No| L3Read["L3 Live Read + Backfill<br/>Check live-cache/ -> Call Live Tool -> Cache<br/>X-Replay-Source: live_read"]
```

- **Record vs. Seal Consistency**: `Record` runs a lockless `checkUnsealed` pre-check and calls the live downstream tool **outside** PostgreSQL, then acquires a shared PostgreSQL advisory lock (`pg_advisory_xact_lock_shared`) strictly around `{checkUnsealed, storeEntry}` while `Seal` acquires an exclusive lock (`pg_advisory_xact_lock`) keyed by recording set name—preventing live HTTP latency from exhausting DB connection pools while preserving zero missing recordings on accepted drafts.
- **Sharded LRU Hot Cache, $O(1)$ Indexes & Stateless Redis Replay State**: Immutable sealed sets are cached in a 4-shard bounded LRU (32 sets + `singleflight` coalescing decoupled from individual request cancellations via a bounded 15s load context) with pre-built $O(1)$ `exact` and `biz` per-case lookup maps (never caching mutable `draft/` or `live-cache/`). In production (`cmd/replay-proxy`), execution-scoped `SessionOverlay` (`replay:overlay:{id}`, supporting optional `overlay_namespace` tool isolation) and `WriteAudit` (`replay:audit:{id}`, exposed via slash-safe `GET /v2/executions/{id}/writes`) are stored as raw JSON lists in shared Redis via `RedisStateStore` (`REPLAY_STATE_TTL`, default `2h`) using a single `EVALSHA` Lua `RPUSH` script per write (preventing concurrent lost updates and preserving 64-bit integers verbatim without Lua `cjson`). Read hot paths keep `Execution == ""` at zero Redis calls and issue a single `LRANGE` when `Execution != ""`, merging raw JSON patches in Go only on hit, while Redis failures fail closed with HTTP `502` and `/readyz` checks Redis `Ping`.

### 3.3 Distributed Workflow State Machine & Double-SPI Evaluation Engine (`cmd/scheduler`, `cmd/worker`, `internal/workflow`, `internal/eval`, `internal/runner`)

The evaluation plane separates PostgreSQL step scheduling (`internal/workflow` — `FOR UPDATE SKIP LOCKED` claiming, `RenewLease` Fencing CAS heartbeats, `AbortPendingTasks`, `OutboxBridge`, and lease recovery) from SPI evaluation orchestration (`internal/runner`, `internal/eval` — `HTTPRunner`, `RunWithLease`, `CaseState`, structured Rubric & Write-Intent grading, `Jobs`, `Engine`, and configurable-drain `Worker`).

Each evaluation trial executes as a durable 4-stage SPI state machine in PostgreSQL using attempt-scoped `execution_id = "<task_id>/<attempt_id>"`:

- **Step `0` (`InvokeAgent` + Optional Interactive Exploration Pod)**: Invokes the external `TargetAgent` SPI (`POST /v1/invoke`, supporting `full` and `prefix_fork`) wrapped in `runner.RunWithLease` (`10s` PG `RenewLease` Fencing CAS heartbeat; immediate HTTP context cancellation on ownership loss), then fetches authoritative token and `cost_micros` usage from `cmd/inference-proxy`. When `CodeSpec.Interactive == true`, `cmd/worker` claims a dedicated exploration Pod (`evohelix.io/role=explore`, visible `Files` only, zero `OverlayFiles`, `egress: []`), serves `POST /v2/sandbox/sessions/{id}/exec` on `:8092` (kept alive throughout `worker.Run` graceful drain before shutting down; advertised via `POD_IP` or `SANDBOX_SESSION_ADVERTISE_URL`) protected by a one-time 256-bit `X-EvoHelix-Sandbox-Token`, safely exports modified and deleted files (symlink-safe, `<= 500` files / `<= 8 MiB`) into `artifacts.patch_files`, `artifacts.deleted_files`, and `git_diff`, and asynchronously destroys the exploration Pod before grading.
- **Step `1` (`VerifySandbox`, optional)**: Applies `deleted_files` and merges agent `patch_files` onto workspace files, strips `ProtectedPaths`, overlays read-only `overlay_files` (`0444`), and runs code assertions inside a brand-new single-use Kubernetes verification Pod under `RunWithLease` (with POSIX process-group timeout cleanup).
- **Step `2` (`Evaluate` + optional async Judge)**: Checks deterministic rules (regex, JSON Schema, exact match) and `WriteIntentAssertion` rules against `replay-proxy`'s `GET /v2/executions/{id}/writes`. When a structured Rubric or free-text rubric is configured, dispatches the full trajectory (`input`, `output`, `messages`, `steps`, `git_diff`, `rubric_items`) using the unified Layer 0 `protocol.BuildRubricJudgeRequest` prompt (`response_format: {"type":"json_object"}` + markdown-fence extraction) to a heterogeneous Judge model via `WAITING_LLM` Outbox and scores via `protocol.ScoreRubric` (`essential`/`important`/`pitfall`/`veto` + verbatim `evidence`).
- **Finish**: Archives trajectory JSON to MinIO `artifacts/<job_id>/<case_id>/trial-<idx>.json` **only when `!task.IsSealed`** (sealed jobs skip MinIO uploads completely and redact `case_id` / `source_trace_id` to `"[sealed]"` in logs and OTel spans), then commits `eval_results` atomically under Fencing CAS.

`cmd/scheduler` expands multi-trial jobs (`trials_per_case`), runs the Funnel `early_abort` reaper (`AbortPendingTasks` on `min_pass_rate` or `max_safety_vetos` breach), finalizes jobs once active (`PENDING`/`RUNNING`/`WAITING_LLM`) tasks reach `0` (marking `ABORTED` vs. `COMPLETED` with `pass@k`/`pass^k` summary), enforces `403 Forbidden` on external reads of sealed jobs, and provides stateless `POST /v2/jobs/ab-compare` and `GET /v2/jobs/compare`.

```mermaid
stateDiagram-v2
    [*] --> PENDING : Scheduler expands eval_job (k trials)
    PENDING --> ABORTED : Funnel early_abort reaper
    PENDING --> RUNNING : Worker Claim (FOR UPDATE SKIP LOCKED)<br/>attempt_id++, 30s PG lease + 10s RenewLease
    RUNNING --> WAITING_LLM : Async Judge Outbox Wait (Fencing CAS)<br/>published=false, wait_deadline
    WAITING_LLM --> RUNNING : Worker Resume on Kafka reply [2,3]<br/>(attempt_id + step + wait_id match)
    RUNNING --> PENDING : Retry / Dead Worker (6s etcd) / Lease Expired<br/>attempt_id++, retries++ (max 2)
    WAITING_LLM --> PENDING : Wait deadline exceeded<br/>attempt_id++, retries++ (max 2)
    RUNNING --> SUCCEEDED : Finish (Fencing CAS) -> Upsert eval_results
    RUNNING --> FAILED : Max retries exhausted or agent/rule failure
    WAITING_LLM --> FAILED : Max retries exhausted
    SUCCEEDED --> [*]
    FAILED --> [*]
    ABORTED --> [*]
```

- **Fencing Token CAS**: Every state mutation (`RenewLease`, `Advance`, `Wait`, `Finish`, `Retry`) checks `task_id AND attempt_id AND current_step AND worker_id AND status = 'RUNNING' AND lease_expire_at > clock_timestamp()`. Any zombie worker whose lease expired sees `RowsAffected() == 0`, immediately cancels its in-flight agent/sandbox context, and cannot corrupt newer attempts.
- **Transactional Outbox**: Transitioning to `WAITING_LLM` writes `wait_request` and updated `step_context_json` atomically inside PostgreSQL (`published = false`). The `scheduler` leader sweeps unpublished rows every `200 ms`, produces to `llm.req.eval.<model>`, and marks `published = true`.

### 3.4 Standalone Inference Proxy & Async Pull Bus (`cmd/inference-proxy`, `cmd/model-consumer`, `internal/inference`)

- **Standalone Metered Proxy (`cmd/inference-proxy`)**: Decoupled from online edge `cmd/gateway`, `cmd/inference-proxy` (`:8089`) exposes OpenAI-compatible `POST /v1/chat/completions` (over Kafka `SubmitSync`, preserving `tools`, `tool_calls`, `tool_call_id`, `temperature`, `finish_reason`) and direct `POST /v1/embeddings` (bypassing Kafka while sharing `RedisQuotaLimiter` dual RPM/TPM buckets and execution budget metering), computes authoritative per-execution token and `cost_micros` totals in Redis (`GET /internal/executions/{id}/usage`), and returns HTTP `429` (`budget_exceeded`) when `X-EvoHelix-Max-Cost-Micros` is exhausted.
- **Unified `SubmitSync` Routing (Zero Eval-Worker Collisions)**: `inference.Bus` routes replies into dedicated Kafka topics strictly by `ReplyTarget != ""` (`llm.reply.sync` for synchronous HTTP proxy replies on both `online` and `eval` lanes, consumed by `inference-sync-replies` via single-connection Redis Pub/Sub multiplexing) vs. `ReplyTarget == ""` (`llm.reply.eval` for async PG Outbox Judge replies, waking KEDA-scaled `eval-workers`), using `franz-go`'s key-hashing partitioner across any topic partition count.
- **Physical Per-Model Isolation & 9:1 Fair Slots**: `cmd/model-consumer` runs one independent goroutine pool per registered model with `FairSlotScheduler` (`9:1` guaranteed floor + `100%` idle borrowing), bounded exponential upstream retry backoff with jitter (max `5` retries, honoring `Retry-After`), non-blocking per-lane quota backoff timers, Redis Lua continuous dual RPM/TPM buckets, and `llm.dlq` poison-pill isolation.

### 3.5 Hardened Kubernetes Sandbox Pool & KEDA (`internal/sandbox`, `deploy/k8s/`)

- **One-Shot Warm Pool & Configurable Timeouts**: `scheduler` reconciles `SANDBOX_CAPACITY` pre-warmed pods via a `SharedInformer` and reaps expired/orphaned pods via `evohelix.io/lease-until`. Execution deadlines scale up to `SANDBOX_MAX_TIMEOUT_SECONDS` (default `600s`).
- **Tamper-Proof `ProtectedPaths` & Read-Only `OverlayFiles`**: Before marshaling files to `python /opt/evohelix/run.py`, `internal/sandbox.SanitizeFiles` strips agent-modified files matching `ProtectedPaths` (normalized against path separators and `..`). Inside the pod, `run.py` applies trusted `overlay_files` after `files`, marks them read-only (`0444`) during subprocess execution, and restores permissions before temp-dir cleanup.
- **Randomized Optimistic Leasing & Dual-Trigger KEDA**: Workers filter ready pods by `evohelix.io/profile` (`SANDBOX_PROFILES`), probe from randomized offsets (`math/rand/v2`), optionally enforce `SANDBOX_RUNTIME_CLASS` (`gvisor`/`kata`), destroy pods immediately on exit, and scale `0 → 8 → 0` via KEDA on PostgreSQL active tasks and Kafka `llm.reply.eval` lag.

### 3.6 Two-Stage Sealed Release Gate, Online Semantic Breaker & Benchmark Service (`cmd/release-controller`, `cmd/benchmark-service`, `internal/release`, `internal/benchmark`)

- **Cross-Model 5-Dimensional Pareto Gate, Paired Statistical Significance, Judge Calibration & Exclusive Sealed Gate (`cmd/release-controller`)**:
  - Cross-model comparisons are supported natively (e.g., migrating to a cheaper model with `primary_metric: "cost_micros"`). `EvaluateGateWithOptions` reuses Layer 0 `protocol.SummarizeResults`, `CompareRuns`, and `PairRuns` (`ExactMcNemarPValue` for single-trial `pass_rate`, deterministic 2,000-draw paired sign-flip permutation p-values + `PairedClusterBootstrap` `alpha/2`..`1-alpha/2` confidence intervals for multi-trial and continuous metrics, and `< 100`-case `ratio_bound` fallback for `p99_latency_ms`) with `significance_alpha = 0.05` enabled by default (`fallback_deterministic` under low power) across reliability (`pass_rate`, `pass^k`, `pass@k`, Win/Loss), `tool_error_rate`, `cost_micros`/token ROI, `p99_latency_ms`, and `safety_veto` (immediate `REJECTED_SAFETY`).
  - Optional HTTP `CalibrationClient` (`BENCHMARK_SERVICE_URL`) enforces `REQUIRE_JUDGE_CALIBRATION` and `JUDGE_CALIBRATION_MAX_AGE` against datasets with `uses_judge: true` (verifying `report.judge_model` matches every model in `summary.judge_models`) fail-fast at release creation (`400`) and at both visible and sealed gate evaluation (`GATE_REJECTED`, `uncalibrated_judge`) without introducing any Go dependency on `internal/benchmark`.
  - `release-controller` owns the exclusive write-only `PUT /v2/sealed-datasets/{version}` control plane writing `datasets/sealed/*` in MinIO (while `protocol.ValidateInputRef` restricts `EvalCase.InputRef` strictly to `bodies/` and `traces/`), and exposes read-only `GET /route` so `benchmark-service` periodic scans track the current promoted `stable_version`. Releases configured with `sealed_dataset_version` execute in two stages: visible evaluation runs first (`GATE_PENDING`; failures reject immediately with zero wasted sealed compute), then passing candidates advance to `SEALED_GATE_PENDING` and receive an aggregate-only verdict (`READY_FOR_CANARY`, `REJECTED_OVERFIT`, `REJECTED_SAFETY`, or `GATE_REJECTED`) with generalization gap confidence bounds and sealed job IDs stripped from HTTP responses.
- **Stepped Rollout & Dual-Path + Semantic Circuit Breaking**:
  - **Session-Sticky Routing**: Gateways hash `crc32(session_id) % 100 < canary_ratio` through `5% → 25% → 50% → 100%` (with optional `manual_at` gate).
  - **Fast Path (`≤ 5s` E2E)**: Three consecutive complete 1-second buckets with `≥ 50` candidate samples and `> 20%` error rate trigger immediate rollback via etcd `generation` CAS.
  - **Slow Path + Online Semantic Quality (`30s` sliding window)**: Queries gateway error rate, tool error rate, P99 latency (guarding against missing/`NaN` cohort latency), and additive online semantic Counters (`evohelix_online_eval_samples_total`, `score_sum`, `failures_total`, `vetos_total`) exported by `benchmark-service`. Steady-state traffic stays at `5%` sampling while `cohort == "candidate"` elevates to `20%` (`ONLINE_EVAL_CANDIDATE_SAMPLE_RATE`), ensuring 200-request canary windows reach `semantic_min_samples` (`20`) without raising baseline LLM Judge cost. Any online Rubric veto (`evohelix_online_eval_vetos_total > 0`) trips immediate rollback; once sampled volume reaches `semantic_min_samples`, drops below `semantic_score_floor` (`0.70`), drops below `control - semantic_score_tolerance` (`0.10`), or semantic failure-rate regressions also trigger automatic rollback.
- **Compile-Time Isolated Benchmark Service (`cmd/benchmark-service`)**:
  - `internal/arch_test.go` enforces via Go AST inspection that `internal/benchmark` and `cmd/benchmark-service` never import `pgx`, `etcd`, `eval`, `workflow`, `release`, `configcenter`, `sandbox`, or `gateway`, and never invoke `storage.OpenPostgres` or `storage.OpenEtcd`.
  - Hosts the independent-group (`evohelix-online-eval`) online semantic evaluator (grading real captured `input` + `output` with PII masking), ClickHouse `traces` + `trace_evaluations` badcase mining (excluding positive feedback, consuming approved HITL triage items, and tracking the current promoted `stable_version` via `release-controller` `GET /route`), optional Embedding-based cross-window anti-leakage deduplication (`benchmark/dedup/families.json`) and Greedy Centroid semantic clustering with graceful exact-key fallback on embedding errors, immutable Judge calibration (`POST /v2/judge/calibrate`, requiring veto calibration samples whenever rubrics define `veto` items), visible ASI diagnostics (`403` on sealed jobs), Auto-Rubric drafting, MinIO HITL triage (`benchmark/triage/`), Experiment Causal Ledger (`POST/PATCH /v2/experiments`) & 4-dim `ParetoFrontier` (excluding safety-veto, gate-rejected, and overfit-rejected candidates), and `RSIOptimizer` Webhook triggering (`POST /v1/optimize`).

---

## 4. End-to-End W3C Trace Linkage

Every request propagates W3C `traceparent` across HTTP headers (`otelhttp`), Kafka record headers (`internal/bus`), collector WAL frames (`internal/collector/wal.go`), ClickHouse `traces`, MinIO `bodies/` offloads, replay proxy `X-Source-Trace`, and evaluation task spans (`source.trace_id`). Setting `OTEL_EXPORTER_OTLP_ENDPOINT` activates the built-in zero-dependency OTLP v1/HTTP JSON `BatchSpanProcessor` (`internal/platform/otel.go`) with graceful `ShutdownTracing` flush on `SIGTERM`, exporting full multi-service waterfalls directly to Grafana Tempo, Jaeger, or an OpenTelemetry Collector.

---

## Further Reading

Explore the concrete engineering trade-offs behind each subsystem in the [Architecture Decision Records (ADRs)](./adr/README.md).
