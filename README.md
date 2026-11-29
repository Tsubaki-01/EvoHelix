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
    Client["Online Clients (SSE / HTTP)"] --> GW["Gateway (x2)<br/>Session-Sticky Router<br/>Vyukov MPMC Collector + WAL"]
    GW -->|Non-blocking Traces| Kafka[("Kafka<br/>prod.traces / llm.req.* / llm.reply.events")]
    GW -.->|Watch + Snapshot| Etcd[("etcd<br/>Routes & Configs")]
    GW -.->|1s Fast Buckets| Canary["Canary Controller<br/>Offline Gate + Evolution"]

    Kafka --> Ingester["Trace Ingester"] --> CK[("ClickHouse<br/>OLAP Traces")]
    GW -.->|>64 KiB Offload| MinIO[("MinIO<br/>Bodies / Datasets / Recordings")]

    CK -->|Badcase Mining + PII Masking| Canary
    Canary -->|Paired Eval Jobs| PG[("PostgreSQL<br/>State Machine & Outbox")]

    Sched["Scheduler (Leader)"] <--> PG
    Sched -->|Outbox Publish| Kafka
    Worker["Eval Workers (KEDA 0->N->0)"] <--> PG
    Worker -->|L1/L2/L3 Replay| Proxy["Replay Proxy<br/>Redis + MinIO + PG Lock"]
    Worker -->|Code Check| Sandbox["K8s Warm Pod Pool<br/>Hardened One-Shot Sandboxes"]

    Kafka --> Consumer["Model Consumer<br/>Per-Model Isolation + 9:1 Fair Slots"]
    Consumer <--> Redis[("Redis<br/>Lua Dual RPM/TPM Buckets")]
    Consumer --> LLM["LLM Providers / Mock LLM"]
    Consumer -->|Replies| Kafka

    GW -.->|Metrics| Prom[("Prometheus + Grafana")]
    Canary -.->|30s Slow Window| Prom
    Canary -->|Generation CAS| Etcd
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
| **Online Gateway & Collector** | Dual lock-free Vyukov MPMC ring buffers, atomic `256 MiB` byte budget (`10%` anomaly reserve), adaptive tail sampling, `>64 KiB` MinIO offload, framed local WAL | **`17,031 QPS`** hot-path ceiling (`0` errors); **`+0.330 ms`** paired `ΔP99` at 1,235 QPS; **`100%` (1,029/1,029)** anomaly capture under 1,000 active 5s SSE streams & 10s Kafka outage |
| **Deterministic Replay Proxy** | L1 normalized exact match, L2 business-key + Jaccard similarity, L3 read/write split (`0` live writes), PG advisory lock (`Record` vs `Seal`), sealed in-memory `sync.Map` | **`21,305 QPS`** at `c=128` (`0.077 ms` warm server L1 P50); **`100%`** prompt drift recovery; **`249.4×`** total regression speedup (`4.20 s` for 2,000 cases) |
| **Distributed Eval Scheduler** | etcd leader election, PostgreSQL step state machine (`FOR UPDATE SKIP LOCKED`), monotonic `attempt_id` Fencing Token CAS, Transactional Outbox, two-layer leases (`6s` etcd / `30s` PG) | **`5.14 s`** leader failover; **`4.50 s`** dead-worker reclaim; **`100%`** zombie write fencing; **`0`** lost tasks on `SIGTERM` or outbox crash |
| **Async Pull Inference Bus** | Physically isolated per-model Kafka topics, Redis Lua continuous dual RPM/TPM token buckets, `9:1` guaranteed-floor fair slot scheduler with `100%` idle borrowing | **`0 / 83,495` (`0.000%`)** HTTP 429s at `99.98%` RPM utilization; **`-0.011%`** cross-model attenuation under 90% neighbor throttling; `5.01 ns/op`, `0 allocs/op` scheduler |
| **Hardened K8s Sandbox & KEDA** | `SharedInformer` one-shot Warm Pod Pool (`resourceVersion` CAS), non-root UID `1000`, read-only rootfs, deny-all Egress `NetworkPolicy`, KEDA PG + Kafka dual-trigger `0→N→0` | **`4.37×`** faster P50 sandbox acquire (`1,967.7 → 450.0 ms`); **`0.67 s`** orphan Pod reap; **`3.1–4.9 s`** KEDA wake from zero |
| **Self-Evolution & Dual-Path Canary** | ClickHouse badcase mining + PII redaction, paired 4-metric offline gate (`pass_rate`, `tool_error_rate`, `avg_agent_tokens < +10%`, `p99_latency_ms`), stepped `5→25→50→100%` sticky routing, fast/slow auto-rollback | **`3.735 s`** fatal E2E rollback (`0%` false trips on 2s spike); **`0.38–0.44 s`** slow-path convergence; `100%` availability during etcd pause & `ErrCompacted` recovery |

## Documentation

| Category | Document | Description |
| :--- | :--- | :--- |
| **Getting Started** | [Quickstart](./docs/getting-started/quickstart.md) | Spin up the local Compose stack and walk through an end-to-end replay & evaluation loop |
| | [Kubernetes & KEDA Installation](./docs/getting-started/installation.md) | Deploy the sandboxed evaluation plane on K3s / Kubernetes with KEDA scale-to-zero |
| **Guides** | [Configuration & Tuning](./docs/guides/configuration.md) | Environment variables, `MODELS_CONFIG`, `TOOL_POLICIES_FILE`, and production tuning knobs |
| | [Troubleshooting](./docs/guides/troubleshooting.md) | Diagnostics and recovery runbooks for ports, etcd, Kafka/WAL, fencing, quotas, and sandboxes |
| **Architecture** | [System Architecture Overview](./docs/architecture/overview.md) | Deep dive into all 6 subsystems, data flows, state machines, and storage boundaries |
| | [Architecture Decision Records (ADRs)](./docs/architecture/adr/README.md) | Engineering trade-offs behind the ring buffer, replay proxy, fencing, inference bus, sandbox pool, and canary |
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
