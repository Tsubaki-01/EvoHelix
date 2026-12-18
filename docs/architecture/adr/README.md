# Architecture Decision Records (ADRs)

This directory documents the major engineering decisions in **EvoHelix**—capturing the context, alternatives evaluated, final decision, measured evidence, and known trade-offs.

## Index

| ID | Title | Status | Primary Packages |
| :--- | :--- | :---: | :--- |
| [ADR-0001](./0001-lock-free-collector-and-wal.md) | Dual Lock-Free Vyukov Ring Collector, Byte Budget & Framed WAL | Accepted | `internal/collector`, `cmd/gateway` |
| [ADR-0002](./0002-tiered-deterministic-replay-proxy.md) | Three-Tier Deterministic Replay Proxy & Advisory-Locked Sealing | Accepted | `internal/proxy`, `cmd/replay-proxy` |
| [ADR-0003](./0003-pg-state-machine-fencing-and-outbox.md) | PostgreSQL Step State Machine, Fencing Token CAS & Transactional Outbox | Accepted | `internal/workflow`, `internal/eval` |
| [ADR-0004](./0004-async-pull-inference-and-fair-scheduling.md) | Per-Model Kafka Isolation, Redis Lua Dual Buckets & 9:1 Fair Slots | Accepted | `internal/inference`, `cmd/model-consumer` |
| [ADR-0005](./0005-oneshot-warm-pod-pool-and-keda.md) | One-Shot Kubernetes Warm Pod Pool & Dual-Trigger KEDA Autoscaling | Accepted | `internal/sandbox`, `deploy/k8s/` |
| [ADR-0006](./0006-dual-path-canary-and-offline-gate.md) | Paired 4-Metric Offline Gate & Fast/Slow Dual-Path Canary Rollback | Accepted | `internal/release`, `internal/configcenter` |
| [ADR-0007](./0007-high-concurrency-ha-cloud-native-hardening.md) | High-Concurrency, High-Availability & Cloud-Native Production Hardening | Accepted | `internal/inference`, `internal/collector`, `internal/proxy`, `internal/configcenter`, `internal/platform`, `internal/sandbox`, `deploy/k8s/` |
| [ADR-0008](./0008-double-spi-and-sealed-isolation.md) | Pure-Platform Double-SPI Architecture, Standalone Inference Proxy & Compile-Time Sealed Isolation | Accepted | `internal/protocol`, `internal/runner`, `internal/inference`, `cmd/inference-proxy`, `internal/eval`, `internal/proxy`, `internal/release`, `internal/benchmark`, `cmd/benchmark-service` |
| [ADR-0009](./0009-statistical-gating-meta-eval-and-interactive-sandbox.md) | Stateless Replay State, Statistical Gating, Judge Meta-Eval, Semantic Clustering & Interactive Sandbox SPI | Accepted | `internal/proxy`, `internal/protocol`, `internal/release`, `internal/inference`, `internal/benchmark`, `internal/sandbox`, `internal/eval`, `cmd/worker`, `sdk/python` |
| [ADR-0010](./0010-online-closed-loop-asymmetric-sampling-and-runtime-hardening.md) | Online-to-Offline RSI Closed-Loop Hardening, Asymmetric Candidate Sampling & Core Runtime Reliability | Accepted | `internal/gateway`, `internal/collector`, `internal/benchmark`, `internal/protocol`, `internal/eval`, `internal/release`, `internal/proxy`, `internal/inference`, `internal/sandbox`, `cmd/worker` |

## Adding a New ADR

When proposing a significant architectural change:

1. Copy the template below into `docs/architecture/adr/NNNN-short-kebab-title.md`.
2. Fill in **Context**, **Decision**, **Alternatives Considered**, **Consequences & Trade-offs**, and **Verification**.
3. Register the new ADR in the index table above in the same PR.

```markdown
# ADR-NNNN: <Title>

- **Status:** Proposed | Accepted | Superseded
- **Date:** YYYY-MM-DD
- **Components:** `internal/...`

## Context
## Decision
## Alternatives Considered
## Consequences & Trade-offs
## Verification
```
