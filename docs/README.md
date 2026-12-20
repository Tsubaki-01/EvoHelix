# EvoHelix Documentation

Welcome to the **EvoHelix** documentation portal. Documentation is organized following the [Diataxis](https://diataxis.fr/) framework so you can jump straight to the right level of detail—whether you are running EvoHelix for the first time, tuning production parameters, studying system design trade-offs, or looking up exact APIs and metrics.

## Documentation Map

### 1. Getting Started (Tutorials)

*Learning-oriented walkthroughs to take you from zero to a running platform.*

- [**Quickstart Guide**](./getting-started/quickstart.md) — Start the full local Docker Compose stack and run an end-to-end flow: tool recording & sealing → `ConfigEnvelope` & visible dataset → Double-SPI replay evaluation → paired 5-dim Pareto canary release.
- [**Kubernetes & KEDA Installation**](./getting-started/installation.md) — Deploy the hardened `evohelix-sandboxes` Warm Pod Pool, RBAC/NetworkPolicy guardrails, and KEDA `0→N→0` autoscaled evaluation workers on K3s or Kubernetes.

### 2. Guides (How-To)

*Task-oriented manuals for configuring, tuning, and operating EvoHelix.*

- [**Configuration & Tuning Guide**](./guides/configuration.md) — Service-by-service environment variables, real OpenAI/vLLM provider setup (`MODELS_CONFIG`), replay proxy policies (`TOOL_POLICIES_FILE`), and memory/fairness/canary tuning.
- [**Troubleshooting Runbook**](./guides/troubleshooting.md) — Concrete diagnosis and recovery steps for Windows reserved ports, etcd compaction (`ErrCompacted`), Kafka outages & WAL replay, fencing rejections, upstream HTTP 429s, and sandbox pod failures.

### 3. Architecture (Explanation)

*Understanding-oriented deep dives into how EvoHelix works and why key choices were made.*

- [**System Architecture Overview**](./architecture/overview.md) — End-to-end topology, the 6 core subsystems, PostgreSQL/ClickHouse/Kafka/Redis/etcd/MinIO storage boundaries, state machines, and W3C Trace Context propagation.
- [**Architecture Decision Records (ADRs)**](./architecture/adr/README.md):
  - [ADR-0001: Dual Lock-Free Vyukov Ring Collector & Framed WAL](./architecture/adr/0001-lock-free-collector-and-wal.md)
  - [ADR-0002: Three-Tier Deterministic Replay Proxy & Advisory-Locked Sealing](./architecture/adr/0002-tiered-deterministic-replay-proxy.md)
  - [ADR-0003: PostgreSQL Step State Machine, Fencing Token CAS & Transactional Outbox](./architecture/adr/0003-pg-state-machine-fencing-and-outbox.md)
  - [ADR-0004: Async Pull Inference Bus, Redis Lua Dual Buckets & 9:1 Fair Slots](./architecture/adr/0004-async-pull-inference-and-fair-scheduling.md)
  - [ADR-0005: One-Shot Kubernetes Warm Pod Pool & Dual-Trigger KEDA Scaling](./architecture/adr/0005-oneshot-warm-pod-pool-and-keda.md)
  - [ADR-0006: Paired 4-Metric Offline Gate & Fast/Slow Dual-Path Canary Rollback](./architecture/adr/0006-dual-path-canary-and-offline-gate.md)
  - [ADR-0007: High-Concurrency, High-Availability & Cloud-Native Production Hardening](./architecture/adr/0007-high-concurrency-ha-cloud-native-hardening.md)
  - [ADR-0008: Pure-Platform Double-SPI Architecture, Standalone Inference Proxy & Compile-Time Sealed Isolation](./architecture/adr/0008-double-spi-and-sealed-isolation.md)
  - [ADR-0009: Statistical Gating, Judge Meta-Evaluation & Interactive Sandbox](./architecture/adr/0009-statistical-gating-meta-eval-and-interactive-sandbox.md)
  - [ADR-0010: Online Closed-Loop, Asymmetric Sampling & Runtime Hardening](./architecture/adr/0010-online-closed-loop-asymmetric-sampling-and-runtime-hardening.md)

### 4. Reference

*Information-oriented specifications for exact lookups.*

- [**Double-SPI Integration Reference**](./reference/spi.md) — Authoritative contracts for external `TargetAgent` (`POST /v1/invoke`) and `RSIOptimizer` (`POST /v1/optimize`) integrations, attempt-scoped `execution_id`, and L3 sealed anti-cheat guarantees.
- [**HTTP API Reference**](./reference/api.md) — Complete endpoints, headers, JSON schemas, and status codes for `gateway`, `inference-proxy`, `replay-proxy`, `scheduler`, `release-controller`, `benchmark-service`, and `testbed` (`mock-llm` / `demo-tools` / `mock-agent` / `mock-optimizer`).
- [**CLI & Binaries Reference**](./reference/cli.md) — All 11 Go binaries under `cmd/` (including `console`, `inference-proxy`, `release-controller`, `benchmark-service`, and unified `testbed`), Docker build arguments, and `deploy/k8s/apply.py`.
- [**Metrics & Observability Reference**](./reference/metrics.md) — Full Prometheus metrics catalog across all 9 scrape jobs, online semantic evaluation counters, PromQL queries, and Grafana 15-panel dashboard breakdown.

### 5. Benchmarks & Verification

*Empirical evidence and reproducible stress/chaos validation.*

- [**Benchmark & Chaos Verification Overview**](./benchmarks/overview.md) — `M0–M8` methodology, six-dimension KPI summary, resolved bottlenecks, known boundaries, and reproduction guide.
- [**Real-LLM RSI Empirical Benchmark (`datasets/retail-ops`)**](./benchmarks/rsi-real-llm.md) — Live `deepseek-chat` multi-round RSI runs verifying Judge calibration ($\kappa=1.000$), `REJECTED_SAFETY`, L3 `REJECTED_OVERFIT`, latent sealed safety catches, and zero live write side effects.
- **Reproducible Harness & Datasets (`benchmark` branch)** — Switch to `git checkout benchmark` for the executable `M0–M8` stress/chaos suite (`bench/`), `bench/results/REPORT.md`, RSI datasets (`datasets/`), and DeepSeek experiment overlay (`deploy/retail-ops.yml`).
