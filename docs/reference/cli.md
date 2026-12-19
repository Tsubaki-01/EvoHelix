# CLI & Binaries Reference

EvoHelix is a Go `1.23+` monorepo with 11 service binaries under `cmd/`, containerized multi-stage Dockerfiles (`deploy/Dockerfile` & `deploy/console.Dockerfile`), a Kubernetes deployment helper, and a benchmark & load-generation toolkit under `bench/`.

---

## 1. Go Service Binaries (`cmd/`)

All runtime services are configured via environment variables (no command-line flags) so identical container images deploy across Docker Compose and Kubernetes. See [Configuration & Tuning Guide](../guides/configuration.md) for every variable and default.

| Binary | Package Path | Default Port(s) | Role |
| :--- | :--- | :---: | :--- |
| `gateway` | `./cmd/gateway` | `:8080` (`PPROF_ADDR` opt.) | Pure online edge SSE/HTTP proxy (`X-Config-Ref`, extended implicit feedback), session-sticky canary router, dual Vyukov ring + WAL collector (zero inference-bus dependency) |
| `inference-proxy` | `./cmd/inference-proxy` | `:8089` | Standalone OpenAI `/v1/chat/completions` metering proxy over `SubmitSync` (`[0,1]`), Redis authoritative `cost_micros`/`llm_turns` tracking, and `429` budget capping |
| `replay-proxy` | `./cmd/replay-proxy` | `:8084` | Deterministic L1/L2/L3 tool record-and-replay proxy with PG advisory-locked sealing, execution-scoped `SessionOverlay`, and slash-safe `WriteAudit` |
| `scheduler` | `./cmd/scheduler` | `:8081` | Visible dataset/config/job/AB-compare HTTP API (`403` on sealed jobs) + etcd-elected leader for multi-trial expansion, Funnel `early_abort`, lease recovery, `OutboxBridge`, and K8s sandbox pool reconciliation |
| `worker` | `./cmd/worker` | `WORKER_METRICS_ADDR` opt. | Dynamic task stealer (`FOR UPDATE SKIP LOCKED`), `TargetAgent` SPI (`POST /v1/invoke`) runner with 10s `RunWithLease` Fencing CAS, tamper-guarded K8s sandbox verifier, structured Rubric & Write-Intent grader, configurable-drain `SIGTERM` handler |
| `model-consumer` | `./cmd/model-consumer` | `:8087` | Per-model physically isolated Kafka pull consumer with Redis Lua dual RPM/TPM buckets, non-blocking per-lane backoff, 9:1 fair slot scheduler, and `llm.dlq` |
| `release-controller` | `./cmd/release-controller` | `:8088` | Release & exclusive sealed-dataset control plane: cross-model 5-dim Pareto gate, write-only `datasets/sealed/*` two-stage gating, stepped `5→25→50→100%` rollout, fast/slow + online semantic auto-rollback |
| `benchmark-service` | `./cmd/benchmark-service` | `:8086` | AST-isolated (zero PG/etcd) benchmark & diagnostics plane: ClickHouse badcase + `trace_evaluations` mining, PII redaction, 20/80 Coreset, visible ASI diagnostics, Auto-Rubric drafting, MinIO HITL triage, immutable Experiment Ledger & `ParetoFrontier`, `RSIOptimizer` Webhook SPI, and independent-group online semantic evaluator |
| `trace-ingester` | `./cmd/trace-ingester` | `PLATFORM_PROBE_ADDR` opt. | Pure ETL Kafka `prod.traces` batch consumer (`256` records/poll) writing `JSONEachRow` into ClickHouse `traces` with OTel span links |
| `console` | `./cmd/console` | `:8095` | Stateless allowlisted reverse-proxy & SPA host for the live `web/` AgentOps Control Plane Console (`CONSOLE_API_TOKEN`, `CONSOLE_READ_ONLY`, concurrent `/api/console/status` probing, zero PG/etcd/business imports) |
| `testbed` | `./cmd/testbed` | `:8080` / `:8083` / `:8082` / `:8091` | Unified CI/local protocol fake runner (`testbed mock-llm`, `testbed demo-tools`, `testbed mock-agent`, `testbed mock-optimizer`, or `TESTBED_MODE`) backed by `test/fakes/` |

### Building Locally

```bash
# Run any service directly with Go
go run ./cmd/gateway

# Build a static Linux binary via the shared multi-stage Dockerfile
docker build -f deploy/Dockerfile --build-arg COMMAND=gateway -t evohelix/gateway:local .
```

`deploy/Dockerfile` supports optional build arguments:
- `COMMAND` *(required)* — Directory name under `cmd/` (e.g., `gateway`, `scheduler`, `worker`).
- `GOPROXY` / `GOSUMDB` *(optional)* — Go module proxy overrides for offline or mirrored builds.

---

## 2. Kubernetes Deployment Helper (`deploy/k8s/apply.py`)

```bash
python deploy/k8s/apply.py
```

Run from the repository root while the Docker Compose middleware stack is active. It:
1. Applies `deploy/k8s/base/namespaces.yaml`.
2. Inspects container IPs on Docker network `evohelix_default` for `postgres:5432`, `kafka:9092`, `etcd:2379`, `minio:9000`, `redis:6379`, `clickhouse:8123`, `prometheus:9090`, `mock-llm:8080`, `mock-agent:8082`, and `demo-tools:8083` and creates matching `Service` + `Endpoints` in namespace `evohelix`.
3. Creates `Service/kafka` (`ExternalName`) in namespace `keda` so the KEDA operator resolves Kafka's advertised broker name `kafka`.
4. Applies the full 39-resource root Kustomization (`kubectl apply -k deploy/k8s`).

---

## 3. Benchmark & Chaos Suite Runner (`bench/run.py`)

Executes one or all automated verification suites (`m0`–`m8`) and archives `meta.json`, raw measurements, `pprof` outputs, and computed `report.json` under `bench/results/<suite>-<timestamp>-<id>/`.

```bash
python bench/run.py --suite <m0|m1|m2|m3|m4|m5|m6|m7|m8|all> [options]
```

### Options

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--suite` *(required)* | — | Target suite: `m0`, `m1`, `m2`, `m3`, `m4`, `m5`, `m6`, `m7`, `m8`, or `all` |
| `--quick` | `false` | Smaller exploratory workloads for fast local iteration (`full_scale: false`; not for final acceptance) |
| `--results-dir` | `bench/results` | Base directory where timestamped run artifact folders are written |
| `--local` | `false` | Run `bench/loadgen` directly on the host instead of inside `alpine:3.22` on Docker network `evohelix_default` |
| `--concurrency` | `1000` | Number of concurrent active SSE workers in `m2` (`>= 1`) |
| `--serial-sample` | `50` | Number of serial baseline cases timed in `m3` (`2000` measures full serial baseline; `>= 1`) |
| `--timeout` | `3600` | Per-command timeout in seconds (`>= 1`) |
| `--kubeconfig` | *(auto)* | Path to an existing K3s/Kubernetes kubeconfig to attach to during `m6` |

Exit code is `0` only if every executed suite reports `passed == true` (all checks green and `saturated == false`).

### Suite Mapping

| Suite | Module | Primary Scope |
| :---: | :--- | :--- |
| `m0` | `m0_microbench` | Go microbenchmarks (`internal/collector`, `internal/inference`, `internal/proxy`) across `cpu=1,4,8,16` |
| `m1` | `m1_hotpath` | Closed-loop throughput ceiling & paired `AB/BA` collector overhead (`ΔP99`) |
| `m2` | `m2_sse_wal` | 1,000 concurrent 5s SSE streams, 256/32 MiB byte budgets, 10s Kafka outage & WAL replay, 512 KiB MinIO offload |
| `m3` | `m3_replay` | 2,000-case regression speedup, L1/L2/L3 drift recovery, 0 live writes, PG advisory lock Record-vs-Seal, `c=64/128` concurrency |
| `m4` | `m4_inference` | Per-model physical isolation under 90% throttling, Redis Lua dual buckets (0% 429), 9:1 fairness, 100% idle borrowing, 4-quadrant wait |
| `m5` | `m5_scheduler_chaos` | Scheduler `kill -9` leader failover, worker `kill -9` reclaim, 35s stuck step + Fencing CAS, Transactional Outbox crash gap, `SIGTERM` drain |
| `m6` | `m6_k3s_sandbox` | K3s warm vs cold pod pool, UID/rootfs/egress/OOM hardening, orphan pod TTL reap, KEDA PG + Kafka dual-trigger `0→N→0` |
| `m7` | `m7_canary_gate` | Paired offline gate & token ROI, session stickiness, `manual_at`/`min_samples`, fast/slow auto-rollback, 2s false-trip spike, etcd pause & `ErrCompacted` |
| `m8` | `m8_otel_trace` | End-to-end W3C `trace_id` linkage across Gateway → ClickHouse → MinIO → Replay → Eval Job → Canary, Prometheus & Grafana health |

---

## 4. Load Generator (`bench/loadgen`)

Zero-dependency Go stdlib HTTP workload generator cross-compiled automatically by `bench/run.py` to `bench/.bin/loadgen-linux`, or runnable directly via `go run ./bench/loadgen <subcommand> [flags]`.

### Subcommands

- `hotpath` — Open-loop (`-rate > 0`) or closed-loop (`-rate 0`) benchmark against `POST /v1/agent`.
- `sse` — Sustained streaming (`stream=true`) workload with configurable tool-failure, slow-delay, and negative-feedback injection rates.
- `replay` — High-concurrency `record` or `replay` workload against `replay-proxy` (`POST /tools/{tool}`), with optional parameter drift simulation.

### Common Flags

| Flag | Default | Subcommands | Description |
| :--- | :--- | :--- | :--- |
| `-url` | `http://localhost:8080/v1/agent` | All | Complete target URL (`replay`: proxy base URL) |
| `-out` | `""` *(stdout)* | All | Output JSON report path |
| `-concurrency` | `32` | All | Number of concurrent worker goroutines (`>= 1`) |
| `-seed` | `1` | All | Deterministic counter-based PRNG seed for paired workloads |
| `-duration` | `30s` | `hotpath`, `sse` | Measurement admission window (in-flight requests drain afterward) |
| `-warmup` | `15s` | `hotpath`, `sse` | Excluded warmup window |
| `-payload-bytes` | `1024` | `hotpath`, `sse` | Request `input` string byte length |
| `-rate` | `0` | `hotpath` | Target open-loop QPS (`0` = closed loop) |
| `-stream` | `false` | `hotpath` | Request SSE streaming |
| `-anomaly-rate` | `0` | `hotpath` | Tool failure injection probability `[0, 1]` |
| `-tool-fail-rate` | `0.01` | `sse` | Tool failure injection probability `[0, 1]` |
| `-feedback-rate` | `0.01` | `sse` | Negative feedback (`POST /v1/feedback`) probability `[0, 1]` |
| `-slow-rate` | `0.01` | `sse` | 1,200 ms slow tool delay probability `[0, 1]` |
| `-requests` | `2000` | `replay` | Total requests to execute |
| `-case-count` | `2000` | `replay` | Number of distinct case IDs |
| `-set` | `bench` | `replay` | `X-Recording-Set` header value |
| `-tool` | `read` | `replay` | Target tool name |
| `-mode` | `replay` | `replay` | `record` or `replay` |
| `-drift` | `false` | `replay` | Vary volatile fields and query phrasing to test L2 recovery |
