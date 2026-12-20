<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./assets/banner-dark.jpg" />
  <source media="(prefers-color-scheme: light)" srcset="./assets/banner-light.jpg" />
  <img src="./assets/banner-light.jpg" alt="EvoHelix — Distributed Agent Deterministic Replay & Self-Evolution Platform" width="100%" />
</picture>

# EvoHelix

**High-Concurrency Distributed Agent Deterministic Replay & Self-Evolution Platform**

[![Go Version](https://img.shields.io/badge/Go-1.23+-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![License](https://img.shields.io/badge/License-MIT-blue.svg)](./LICENSE)
[![Kubernetes](https://img.shields.io/badge/Kubernetes-K3s%20%2B%20KEDA-326CE5?logo=kubernetes&logoColor=white)](./docs/getting-started/installation.md)
[![Benchmarks](https://img.shields.io/badge/Benchmarks-M0--M8%20Verified-brightgreen)](./docs/benchmarks/overview.md)

**English** | [简体中文](./README_zh.md)

</div>

---

**EvoHelix** is a Go-based **pure-platform distributed AgentOps & evaluation infrastructure** that connects **production traffic capture**, **deterministic stateful tool replay**, **pluggable Double-SPI evaluation (`TargetAgent` & `RSIOptimizer`)**, **tamper-guarded sandbox verification**, **two-stage sealed anti-overfit gating**, and **dual-path canary rollout with online semantic circuit breaking**. The repository contains **zero built-in agent loops** and **zero built-in optimization/mutation algorithms**—external agents and RSI optimizers plug in cleanly over standard HTTP SPIs.

## Architecture at a Glance

```mermaid
flowchart LR
    Client["Online Clients (SSE / HTTP)"] --> GW["Gateway (x2+)<br/>Pure Edge Proxy + X-Config-Ref<br/>Vyukov MPMC + Concurrent Offload + WAL"]
    GW -->|"Forwarded + X-Config-*"| ExtAgent["External TargetAgent<br/>(TargetAgent SPI: /v1/invoke)"]
    GW -->|Non-blocking Traces| Kafka[("Kafka<br/>prod.traces / llm.req.* / llm.reply.events / llm.dlq")]
    GW -.->|"Watch + 6s Lease + Snapshot"| Etcd[("etcd<br/>Routes, ConfigEnvelope & Live Gateways")]
    GW -.->|1s Fast Buckets| Rel["Release Controller<br/>5-Dim Pareto & Two-Stage Sealed Gate"]

    Kafka --> Ingester["Trace Ingester (Pure ETL)"] --> CK[("ClickHouse<br/>traces + trace_evaluations")]
    Kafka -.->|"Independent Group (5% / 20% Canary)"| Bmk["Benchmark Service (No PG/etcd)<br/>Mining / Diagnostics / Triage / Ledger / Online Eval"]
    GW -.->|">64 KiB (8-way Offload)"| MinIO[("MinIO<br/>Single-Writer Prefixes")]

    Bmk -->|"RSIOptimizer SPI: /v1/optimize"| ExtOpt["External RSIOptimizer<br/>(GEPA / DSPy / Custom)"]
    ExtOpt <-->|"Config / Job / AB-Compare"| Sched["Scheduler (x2 Leader)<br/>Funnel Early-Abort & Outbox"]
    ExtOpt <-->|"Diagnostics / Ledger / Pareto"| Bmk
    ExtOpt -->|"Paired Release"| Rel
    Rel -->|Paired & Sealed Jobs| PG[("PostgreSQL<br/>State Machine & Outbox")]
    Rel -.->|"Exclusive datasets/sealed/*"| MinIO

    Sched <--> PG
    Sched -->|OutboxBridge| Kafka
    Worker["Eval Workers (KEDA 0->N->0)"] <--> PG
    Worker -->|"POST /v1/invoke + 10s Lease"| ExtAgent
    ExtAgent -->|"OpenAI /v1/chat/completions & /v1/embeddings"| IProxy["Inference Proxy (:8089)<br/>Chat->Kafka / Embed->Direct Quota"]
    ExtAgent -->|"L1/L2/L3 + Redis Lua Overlay/Audit"| Proxy["Replay Proxy (Stateless)<br/>4-Shard LRU + Shared Redis State"]
    ExtAgent -.->|"POST /v2/sandbox/sessions/{id}/exec"| Worker
    Worker -->|"Explore Pod -> Clean Verify Pod"| Sandbox["K8s Warm Pod Pool<br/>Dual-Pod Isolation + gVisor/Profiles"]

    IProxy <-->|"SubmitSync [0,1]"| Consumer["Model Consumer<br/>Non-Blocking Backoff + 9:1 Fair Slots + DLQ"]
    Kafka --> Consumer
    Consumer <--> Redis[("Redis<br/>Lua Dual Buckets + Usage Metering + Pub/Sub Mux")]
    Consumer --> LLM["LLM Providers / Testbed Mock LLM"]
    Consumer -->|Replies| Kafka

    Bmk -.->|"evohelix_online_eval_* Counter"| Prom[("Prometheus + Grafana + OTLP")]
    GW -.->|"Metrics + OTLP"| Prom
    Rel -.->|30s Slow + Semantic Window| Prom
    Rel -->|Generation CAS| Etcd
```

## Quick Start (3 Minutes)

### Prerequisites

- Docker & Docker Compose v2
- Go `1.23+` (only required for running Go unit tests / microbenchmarks locally)
- Python `3.10+` (only required for running the `bench/run.py` verification suite)

### 1. Start the Stack

```bash
git clone https://github.com/Tsubaki-01/EvoHelix.git
cd EvoHelix

# Local smoke/benchmark stack with built-in testbed doubles (default ports 8080-8090)
docker compose --profile testbed -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml up -d --build

# External real Agent & real LLM providers (starts zero mock containers; edit deploy/.env & deploy/config/*.json first)
cp deploy/.env.example deploy/.env
docker compose --env-file deploy/.env -p evohelix \
  -f deploy/docker-compose.yml -f deploy/apps.yml -f deploy/agent.example.yml up -d --build
```

> **Windows users:** Hyper-V / WinNAT often reserves ports in `8080–8090`. Add `-f deploy/compose.windows.yml` to map services onto `28080–28090` (gateway on `:28080`, inference-proxy on `:28089`) while keeping internal container ports unchanged:
>
> ```powershell
> docker compose --profile testbed -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml -f deploy/compose.windows.yml up -d --build
> ```

### 2. Verify the Metered Inference Proxy & `TargetAgent` SPI

```bash
# Replace 8089 / 8082 with 28089 / 28082 if using deploy/compose.windows.yml
# 1) Call standalone metered inference-proxy over Kafka SubmitSync
curl -s -X POST http://localhost:8089/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "X-EvoHelix-Lane: eval" \
  -H "X-EvoHelix-Execution-ID: demo-task/1" \
  -d '{"model":"gpt4o","messages":[{"role":"user","content":"Check order #42 status"}]}'

# 2) Inspect authoritative Redis token & micro-dollar usage
curl -s http://localhost:8089/internal/executions/demo-task/1/usage
```

*(For live online SSE traffic through `gateway` at `POST :8080/v1/agent`, point `UPSTREAM_URL` to your external online Agent HTTP/SSE service; for offline replay evaluation, `cmd/worker` invokes any external Agent exposing `POST /v1/invoke`—defaulting locally to the minimal `testbed mock-agent` test double.)*

### 3. Open Dashboards & Run Tests

- **Live Control Plane Web Console (`cmd/console` + `web/`):** `http://localhost:8095` *(or `http://localhost:28095` with `deploy/compose.windows.yml`)*
- **Grafana (`EvoHelix` 15-panel dashboard):** `http://localhost:3000` (`admin` / `admin`)
- **Prometheus (1s scrape across 8 core targets):** `http://localhost:9090`
- **MinIO Console:** `http://localhost:9001` (`evohelix` / `evohelix-local`)
- **Go unit & Double-SPI integration tests:** `go test -count=1 ./...`

Continue with the [Quickstart Guide](./docs/getting-started/quickstart.md) for a full record → seal → Double-SPI evaluation → paired 5-dim release walkthrough.

## Core Capabilities & Verified Benchmarks

Every metric below is audited from full-scale runs of `python bench/run.py --suite m0..m8` on the dedicated `benchmark` branch (see [Benchmark Overview](./docs/benchmarks/overview.md); raw artifact links live in `bench/results/REPORT.md` on the `benchmark` branch).

| Subsystem | Key Engineering Design | Verified Result |
| :--- | :--- | :--- |
| **Online Gateway & Collector** | Slim edge SSE/HTTP proxy (`X-Config-Ref`, validated implicit feedback, non-blocking `input` + streamed `output` capture, zero inference-bus coupling), dual lock-free Vyukov MPMC rings, independent high/normal flushers with `errgroup.SetLimit(8)` MinIO offload, `256 MiB` byte budget, framed WAL with `quarantine/` & `fsync` | **`17,434 QPS`** ceiling (`+0.258 ms` `ΔP99`); `1,000` SSE streams `0` err; **`7.93×`** concurrent offload speedup (`100%` high-priority capture); **`100%`** WAL recovery |
| **Deterministic Stateful Replay** | 4-shard bounded LRU (`32` sealed sets + timeout-isolated `singleflight`), $O(1)$ `exact`/`biz` per-case indexes, L1/L2/L3 matching, narrow PG advisory lock (live HTTP outside tx), stateless Redis-backed `SessionOverlay` & `WriteAudit` (`EVALSHA` Lua + `HMGET` hot-path + `/readyz` Redis ping) | **`35,048 QPS`** (`0.075 ms` L1 P50); **`366.6×`** regression speedup (`22.46×` net); **`0 B/op`** alloc overhead when `Execution==""`; `0` live writes |
| **Double-SPI Eval & Sandbox** | `TargetAgent` SPI (`POST /v1/invoke`, `full`/`prefix_fork`, `10s` `RunWithLease` Fencing CAS), interactive exploration session SPI (`worker` `:8092` drain-ordered token router, persistent `/tmp/workspace`, `RLIMIT_AS` exploration guard, symlink-safe export preserving `deleted_files`) → fresh tamper-proof verification Pod (`ProtectedPaths` + RO `overlay_files` + cgroup OOM `exit 137`), unified Layer 0 Rubric prompt (JSON mode + markdown fence tolerance), Write-Intent assertions, Funnel `early_abort`, stdlib Python SDK (`sdk/python/`) & examples (`examples/`) | **`6.38 s`** leader failover; **`5.01 s`** dead-worker reclaim; **`100%`** zombie fencing; **`0.203 s`** orphan reap; KEDA `0→N→0` wake `4.63–4.98 s` |
| **Metered Inference Bus** | Standalone `cmd/inference-proxy` (`/v1/chat/completions` over Kafka `SubmitSync` + direct `/v1/embeddings` bypassing Kafka + Redis authoritative `cost_micros`/`llm_turns` + `429` budget cap), configurable sync/eval reply partitions, per-model Kafka isolation, jittered bounded exponential backoff, Redis Lua dual buckets, `9:1` fair slots, `llm.dlq` | **`0 / 84,652`** upstream HTTP 429s (`100.00%` RPM); **`0.000%`** cross-model attenuation; **`443×`** online wait reduction under eval backoff; **`2,000 → 1`** Redis `SUBSCRIBE` |
| **Benchmark, Meta-Eval & SPI** | AST-isolated `cmd/benchmark-service` (zero PG/etcd): ClickHouse badcase + failed `rubric_results` mining (positive feedback excluded, approved HITL triage auto-consumed, dynamic active `stable_version` via `GET /route`), PII redaction, `/v1/embeddings` cross-window anti-leakage dedup & Greedy Centroid clustering (graceful fallback), immutable Judge calibration (Cohen's $\kappa$, `veto_fnr`, `length_bias_rate`), visible ASI diagnostics, Experiment Ledger (`POST/PATCH`) & 4-dim `ParetoFrontier`, `RSIOptimizer` SPI, asymmetric `5%`/`20%` online semantic evaluator | Live `deepseek-chat` Judge calibration **`16/16` ($\kappa=1.000$)**; reflective RSI **`+41.67 pp` (`p=0.000977`)**; compile-time AST enforcement (`internal/arch_test.go`); real PG+Redis CI `integration-storage` |
| **Statistical & Sealed Gate** | Default-on (`α = 0.05`) Exact McNemar, paired sign-flip permutation & 2,000-resample Cluster Bootstrap (`GateResult.significance` & `ab-compare`), `cost_micros`-first secondary ROI checks, model-bound HTTP `CalibrationClient` (`uncalibrated_judge` on visible + sealed gates), `InputRef` allowlist + sealed log redaction, exclusive write-only `datasets/sealed/*` two-stage gating (`REJECTED_OVERFIT` / `REJECTED_SAFETY`), etcd 6s-lease gateway quorum, `5→25→50→100%` canary, `3.5s` fast + `30s` slow/semantic + zero-tolerance online veto auto-rollback | **`3.469 s`** fatal E2E rollback (`0%` false trips on 2s spike); live L3 caught **`64.58 pp`** overfit gap & unseen safety veto on a `100%`-visible candidate |

## Documentation

| Category | Document | Description |
| :--- | :--- | :--- |
| **Getting Started** | [Quickstart](./docs/getting-started/quickstart.md) | Spin up the local Compose stack and walk through an end-to-end replay & evaluation loop |
| | [Kubernetes & KEDA Installation](./docs/getting-started/installation.md) | Deploy the sandboxed evaluation plane on K3s / Kubernetes with KEDA scale-to-zero |
| **Guides** | [Configuration & Tuning](./docs/guides/configuration.md) | Environment variables, `MODELS_CONFIG` pricing/quotas, `TOOL_POLICIES_FILE`, and production tuning knobs |
| | [Troubleshooting](./docs/guides/troubleshooting.md) | Diagnostics and recovery runbooks for ports, etcd, Kafka/WAL, fencing, quotas, and sandboxes |
| **Architecture** | [System Architecture Overview](./docs/architecture/overview.md) | Deep dive into all 4 layers, 9 core services, single-writer storage prefixes, and state machines |
| | [Architecture Decision Records (ADRs)](./docs/architecture/adr/README.md) | 10 ADRs covering ring collector, replay proxy, fencing, inference bus, sandbox pool, canary, hardening, Double-SPI isolation, statistical/meta-eval/interactive-sandbox extensions, and online closed-loop/runtime reliability |
| **Reference** | [Double-SPI Integration Reference](./docs/reference/spi.md) | Authoritative `TargetAgent` (`/v1/invoke`), interactive sandbox SPI, `RSIOptimizer` (`/v1/optimize`) schemas, Python SDK (`sdk/python/`), and examples (`examples/`) |
| | [HTTP API Reference](./docs/reference/api.md) | Exact endpoints, headers, schemas, and status codes for every EvoHelix service |
| | [CLI & Binaries Reference](./docs/reference/cli.md) | All 11 Go binaries under `cmd/` (including `console`), Docker build targets, and `deploy/k8s/apply.py` |
| | [Metrics & Observability](./docs/reference/metrics.md) | Prometheus metrics catalog across all 9 scrape jobs, online semantic counters, and Grafana panels |
| **Benchmarks** | [Benchmark & Chaos Verification](./docs/benchmarks/overview.md) | Methodology (`M0–M8`), 6-dimension KPIs, resolved bottlenecks, CI storage integration, and `benchmark` branch reproduction guide |
| | [Real-LLM RSI Empirical Benchmark](./docs/benchmarks/rsi-real-llm.md) | Live `deepseek-chat` multi-round RSI on `datasets/retail-ops/` (calibration, safety vetos, L3 overfit catch, zero live writes; datasets & runner on the `benchmark` branch) |
| **Web Console & Demo** | [Live Control Plane Console (`web/` + `cmd/console`)](./web/package.json) | Live bilingual (`ZH / EN`) AgentOps console (`:8095`): cluster topology, SSE playground & ClickHouse traces, Eval/A-B lab, RSI triage/Pareto/calibration, canary promote & rollback, and live Prometheus telemetry |
| | [Static Architecture & Benchmark Showcase](./demo/README.md) | Zero-backend bilingual (`ZH / EN`) static topology, `M0–M8` audit explorer, and trace waterfall |

## Contributing & Community

- Read [CONTRIBUTING.md](./CONTRIBUTING.md) for local development setup, test commands, and PR guidelines.
- Review [CHANGELOG.md](./CHANGELOG.md) for release history and notable engineering milestones.
- Report security issues privately via [SECURITY.md](./SECURITY.md).

## License

EvoHelix is released under the [MIT License](./LICENSE).
