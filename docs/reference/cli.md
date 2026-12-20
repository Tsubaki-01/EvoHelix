# CLI & Binaries Reference

EvoHelix is a Go `1.23+` monorepo with 11 service binaries under `cmd/`, containerized multi-stage Dockerfiles (`deploy/Dockerfile` & `deploy/console.Dockerfile`), and a Kubernetes deployment helper (`deploy/k8s/apply.py`). The executable benchmark and load-generation toolkit (`bench/run.py`, `bench/loadgen`, `bench/rsi_retail_ops.py`) is maintained on the dedicated `benchmark` branch.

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

## 3. Benchmark & Chaos Suite Runner (`benchmark` branch)

The executable verification suites (`bench/run.py` for `m0`–`m8`, Go load generator `bench/loadgen`, and live RSI runner `bench/rsi_retail_ops.py`) live on the dedicated `benchmark` branch to keep `master` focused on production platform code:

```bash
git checkout benchmark
python bench/run.py --suite <m0|m1|m2|m3|m4|m5|m6|m7|m8|all> [options]
python bench/rsi_retail_ops.py --max-rounds 3
```

Common `bench/run.py` options include `--quick` (smoke workload), `--results-dir` (`bench/results`), `--local` (host `loadgen`), `--concurrency` (`1000` for `m2`), `--serial-sample` (`50` for `m3`), `--timeout` (`3600`), and `--kubeconfig` (`m6`). Exit code is `0` only if every executed suite reports `passed == true` and `saturated == false`. For full suite breakdowns and audited results, see [Benchmark & Chaos Verification Overview](../benchmarks/overview.md).
