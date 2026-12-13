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

**EvoHelix** is a Go-based distributed AgentOps platform that closes the loop from **production traffic capture** to **deterministic tool replay**, **distributed evaluation**, **sandboxed code verification**, and **dual-path canary rollout with sub-5s automatic rollback**. It lets teams evolve prompts, few-shot memories, and model routing continuously without risking production latency, memory blowups, external side effects, or silent quality regressions.

## Architecture at a Glance

```mermaid
flowchart LR
    Client["Online Clients (SSE / HTTP)"] --> GW["Gateway (x2+)<br/>Pure SSE/HTTP Pass-Through<br/>Vyukov MPMC + Concurrent Offload + WAL"]
    GW -->|"Forwarded + X-Config-*"| Agent["Target Agent / Testbed Mock Agent"]
    GW -->|Non-blocking Traces| Kafka[("Kafka<br/>prod.traces / llm.req.* / llm.reply.events / llm.dlq")]
    GW -.->|"Watch + 6s Lease + Snapshot"| Etcd[("etcd<br/>Routes, ConfigEnvelope & Live Gateways")]
    GW -.->|1s Fast Buckets| Rel["Release Controller<br/>Pure Infra Gate & Dynamic Quorum Breaker"]

    Kafka --> Ingester["Trace Ingester"] --> CK[("ClickHouse<br/>traces MergeTree 30d TTL")]
    GW -.->|">64 KiB (8-way Offload)"| MinIO[("MinIO<br/>Bodies / Datasets / Recordings")]

    CK -->|"Badcase Mining + PII Masking"| Evo["Evolution Worker<br/>Independent RSI Plugin (HTTP Only)"]
    Evo -->|"HTTP API"| Rel
    Rel -->|Paired Eval Jobs| PG[("PostgreSQL<br/>Workflow State Machine & Outbox")]

    Sched["Scheduler (x2 Leader)"] <--> PG
    Sched -->|OutboxBridge| Kafka
    Worker["Eval Workers (KEDA 0->N->0)"] <--> PG
    Worker -->|"L1/L2/L3 + Write Audit"| Proxy["Replay Proxy<br/>4-Shard LRU + O(1) Index + PG Lock"]
    Worker -->|Code Check| Sandbox["K8s Warm Pod Pool<br/>Random Claim + gVisor/Profiles"]

    Kafka --> Consumer["Model Consumer<br/>Non-Blocking Backoff + 9:1 Fair Slots + DLQ"]
    Consumer <--> Redis[("Redis<br/>Lua Dual Buckets + 1-Conn Pub/Sub Mux")]
    Consumer --> LLM["LLM Providers / Testbed Mock LLM"]
    Consumer -->|Replies| Kafka

    GW -.->|"Metrics + OTLP"| Prom[("Prometheus + Grafana + OTLP")]
    Rel -.->|30s Slow Window| Prom
    Rel -->|Generation CAS| Etcd
```

## Quick Start (3 Minutes)

### Prerequisites

- Docker & Docker Compose v2
- Go `1.23+` (only required for running Go unit tests / microbenchmarks locally)
- Python `3.10+` (only required for running the `bench/run.py` verification suite)

### 1. Start the Full Stack

```bash
git clone https://github.com/Tsubaki-01/EvoHelix.git
cd EvoHelix

# Linux / macOS (default ports 8080-8089)
docker compose -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml up -d --build
```

> **Windows users:** Hyper-V / WinNAT often reserves ports in `8080–8089`. Add `-f deploy/compose.windows.yml` to map services onto `28080–28089` (gateway on `:28080`) while keeping internal container ports unchanged:
>
> ```powershell
> docker compose -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml -f deploy/compose.windows.yml up -d --build
> ```

### 2. Send a Streaming Agent Request

```bash
# Replace 8080 with 28080 if using deploy/compose.windows.yml
curl -N -X POST http://localhost:8080/v1/agent \
  -H "Content-Type: application/json" \
  -d '{
    "session_id": "demo-session-1",
    "input": "Check order #42 status",
    "stream": true,
    "tools": [{"name": "read", "args": {"id": "order-42"}}]
  }'
```

### 3. Open Dashboards & Run Tests

- **Grafana (`EvoHelix` 15-panel dashboard):** `http://localhost:3000` (`admin` / `admin`)
- **Prometheus (1s scrape):** `http://localhost:9090`
- **MinIO Console:** `http://localhost:9001` (`evohelix` / `evohelix-local`)
- **Go unit tests:** `go test ./...`

Continue with the [Quickstart Guide](./docs/getting-started/quickstart.md) for a full record → seal → replay → evaluate → canary walkthrough.

## Core Capabilities & Verified Benchmarks

Every metric below is audited from full-scale runs of `python bench/run.py --suite m0..m8` (see [Benchmark Overview](./docs/benchmarks/overview.md) and [Raw Verification Report](./bench/results/REPORT.md)).

| Subsystem | Key Engineering Design | Verified Result |
| :--- | :--- | :--- |
| **Online Gateway & Collector** | Pure SSE/HTTP pass-through, dual lock-free Vyukov MPMC rings, independent high/normal flushers with `errgroup.SetLimit(8)` MinIO offload, `256 MiB` byte budget, framed WAL with corrupt-segment `quarantine/` & `fsync`, unified `/healthz` `/readyz` & `4 MiB` `MaxBytesReader` | **`17,031 QPS`** ceiling (`+0.330 ms` `ΔP99`); **`7.93×`** concurrent offload speedup (`1,204 → 152 ms`, `100%` high-priority isolation); **`100%`** healthy WAL recovery past corrupt head |
| **Deterministic Replay Proxy** | 4-shard bounded LRU (`32` sealed sets + `singleflight`), $O(1)$ `exact`/`biz` per-case indexes, L1/L2/L3 matching, PG advisory lock, `GET /v2/executions/{id}/writes` Write-Intent Audit + `OverlayStore` hook | **`21,305 QPS`** (`0.077 ms` L1 P50); **`249.4×`** regression speedup; **8-set thrashing `120 → 1`** read/set; **`-28.7%` L1 / `-31.7%` L2_biz** on 100-call cases |
| **Distributed Workflow & Eval** | PostgreSQL step state machine (`internal/workflow`: `idx_eval_tasks_pending`, `FOR UPDATE SKIP LOCKED`, `attempt_id` Fencing CAS, `OutboxBridge`, `6s/30s` leases) + evaluation engine (`internal/eval`) | **`5.14 s`** leader failover; **`4.50 s`** dead-worker reclaim; **`100%`** zombie fencing; **`0`** lost tasks on `SIGTERM` or outbox crash |
| **Async Pull Inference Bus** | Per-model Kafka topics, non-blocking per-lane quota backoff, 1-connection gateway Redis Pub/Sub mux, Kafka `llm.dlq` poison-pill isolation, Redis Lua dual RPM/TPM buckets, `9:1` fair slots (`5.01 ns/op, 0 allocs`) | **`0 / 83,495`** HTTP 429s; **`443×`** online wait reduction under eval TPM backoff (`239.8 → 0.54 ms`); **`2,000 → 1`** Redis `SUBSCRIBE`; `100%` DLQ poison-pill isolation |
| **Cloud-Native K8s Sandbox & OTLP** | Randomized warm-pod CAS claiming, pluggable `RuntimeClassName` (`gvisor`) & multi-image `SANDBOX_PROFILES`, full 35-resource Kustomize bundle (distroless nonroot, 2× HA `scheduler`, PDB/HPA, KEDA `0→N→0`), zero-dep OTLP/HTTP JSON exporter | **`4.37×`** faster P50 sandbox acquire; **`-61.1%`** simulated 409 CAS conflicts (`6,000 → 2,332`); `kubectl kustomize` base & gVisor verified (`35` resources) |
| **Release Control & Evolution** | Independent `release-controller` with etcd 6s-lease dynamic gateway quorum (`GatewayWatcher`), 4-metric offline gate, `5→25→50→100%` sticky rollout, 24h `gateway_seconds` GC; pluggable `evolution-worker` via HTTP APIs | **`3.735 s`** fatal E2E rollback (`0%` false trips on 2s spike); elastic join/crash quorum convergence; `100%` availability during etcd pause & `ErrCompacted` |

## Documentation

| Category | Document | Description |
| :--- | :--- | :--- |
| **Getting Started** | [Quickstart](./docs/getting-started/quickstart.md) | Spin up the local Compose stack and walk through an end-to-end replay & evaluation loop |
| | [Kubernetes & KEDA Installation](./docs/getting-started/installation.md) | Deploy the sandboxed evaluation plane on K3s / Kubernetes with KEDA scale-to-zero |
| **Guides** | [Configuration & Tuning](./docs/guides/configuration.md) | Environment variables, `MODELS_CONFIG`, `TOOL_POLICIES_FILE`, and production tuning knobs |
| | [Troubleshooting](./docs/guides/troubleshooting.md) | Diagnostics and recovery runbooks for ports, etcd, Kafka/WAL, fencing, quotas, and sandboxes |
| **Architecture** | [System Architecture Overview](./docs/architecture/overview.md) | Deep dive into all 6 subsystems, data flows, state machines, and storage boundaries |
| | [Architecture Decision Records (ADRs)](./docs/architecture/adr/README.md) | Engineering trade-offs behind the ring buffer, replay proxy, fencing, inference bus, sandbox pool, canary, and production hardening |
| **Reference** | [HTTP API Reference](./docs/reference/api.md) | Exact endpoints, headers, schemas, and status codes for every EvoHelix service |
| | [CLI & Binaries Reference](./docs/reference/cli.md) | Service binaries, Docker build targets, `bench/run.py`, and `bench/loadgen` flags |
| | [Metrics & Observability](./docs/reference/metrics.md) | Prometheus metrics catalog, labels, PromQL queries, and Grafana panels |
| **Benchmarks** | [Benchmark & Chaos Verification](./docs/benchmarks/overview.md) | Methodology (`M0–M8`), 6-dimension KPIs, resolved bottlenecks, and reproduction guide |
| **Interactive Demo** | [Static Architecture & Benchmark Showcase](./demo/README.md) | Zero-backend bilingual (`ZH / EN`) interactive topology, `M0–M8` audit explorer, and trace waterfall |

## Contributing & Community

- Read [CONTRIBUTING.md](./CONTRIBUTING.md) for local development setup, test commands, and PR guidelines.
- Review [CHANGELOG.md](./CHANGELOG.md) for release history and notable engineering milestones.
- Report security issues privately via [SECURITY.md](./SECURITY.md).

## License

EvoHelix is released under the [MIT License](./LICENSE).
