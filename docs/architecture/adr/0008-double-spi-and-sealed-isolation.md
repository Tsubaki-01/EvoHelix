# ADR-0008: Pure-Platform Double-SPI Architecture, Standalone Inference Proxy & Compile-Time Sealed Isolation

- **Status:** Accepted
- **Date:** 2026-12-14
- **Components:** `internal/protocol`, `internal/runner`, `internal/inference`, `cmd/inference-proxy`, `internal/eval`, `internal/proxy`, `internal/release`, `internal/benchmark`, `cmd/benchmark-service`, `internal/arch_test.go`

## Context

Earlier iterations of EvoHelix coupled three distinct concerns inside the core Go repository:
1. **Evaluation Execution**: `internal/eval/engine.go` ran a hardcoded 5-step fake loop (`stepPlanLLM` → `stepToolCall` → `stepFinalLLM`) instead of evaluating real multi-turn external agents.
2. **Inference Proxying vs. Online Edge Routing**: `cmd/gateway` embedded the Kafka inference bus, model registry, and Redis Pub/Sub client (`QUEUE_TRANSPORT_ENABLED`), mixing offline/queued inference concerns with online edge pass-through traffic. Moreover, `inference.Bus` routed reply topics by `Lane` (`online` vs. `eval`), meaning synchronous HTTP requests on the `eval` lane would collide with async `eval-workers` consumers.
3. **Optimization Policy vs. Platform Primitives**: `internal/evolution` and `cmd/evolution-worker` embedded hardcoded prompt-mutation strategies (`FewShotStrategy`, `LLMPromptDiffStrategy`) inside the Go codebase, blurring the boundary between platform evaluation infrastructure and rapidly evolving recursive self-improvement (RSI) algorithms. At the same time, offline regression gating lacked structured rubrics, write-intent assertions, multi-trial reliability (`pass@k`/`pass^k`), cross-model cost ROI, and holdout overfitting protection.

## Decision

We establish EvoHelix as a **100% pure platform** enforcing four architectural boundaries verified at compile time by `internal/arch_test.go`:

1. **Double-SPI Externalization (Zero Agent Loop & Zero RSI Mutation Algorithms in Core)**:
   - Remove the legacy 5-step fake evaluation loop (`internal/eval/engine.go`), deprecated `protocol.BuildMessages`, `internal/evolution/`, and `cmd/evolution-worker/`.
   - Define `TargetAgent` SPI (`POST /v1/invoke` in `internal/protocol/runner.go` + `internal/runner`) supporting `full` and `prefix_fork` modes, 10s `RunWithLease` PostgreSQL Fencing CAS heartbeats (canceling the in-flight HTTP context immediately on ownership loss), and unified attempt-scoped `execution_id = "<task_id>/<attempt_id>"`.
   - Define `RSIOptimizer` SPI (`POST /v1/optimize` webhook in `internal/protocol/benchmark.go` + `internal/benchmark`) backed by a pure `cmd/benchmark-service` owning ClickHouse badcase mining, PII redaction, 20/80 Coreset splits, visible ASI diagnostics, Auto-Rubric drafting, MinIO HITL triage, and an immutable MinIO Experiment Causal Ledger + deterministic 4-dim `ParetoFrontier` API.
   - Keep `test/fakes/{mockllm,demotools,mockagent,mockoptimizer}` strictly as minimal Go protocol test doubles for CI.

2. **Standalone `cmd/inference-proxy` & Unified `Bus.SubmitSync` Routing**:
   - Extract OpenAI-compatible `POST /v1/chat/completions` proxying, Redis authoritative per-execution `cost_micros`/`llm_turns` metering (`GET /internal/executions/{id}/usage`), and `X-EvoHelix-Max-Cost-Micros` `429` budget capping into standalone `cmd/inference-proxy` (`:8089`).
   - Preserve OpenAI `tools`/`tool_calls`/`tool_call_id`/`temperature`/`finish_reason` and per-million token pricing across `internal/model` and `protocol.InferenceReply`.
   - Route `llm.reply.events` strictly by `ReplyTarget != ""` (sync HTTP proxy replies on partitions `[0,1]` consumed by `inference-sync-replies`) vs. `ReplyTarget == ""` (async PG Outbox Judge replies on partitions `[2,3]` consumed by KEDA-scaled `eval-workers`), unifying sync online and eval calls in `Bus.SubmitSync`.
   - Strip `internal/inference`, `internal/model`, and Redis from `cmd/gateway`, leaving `gateway` as a pure online edge proxy forwarding `X-Config-Ref` and extended implicit feedback signals.

3. **Modern Grader Primitives, Stateful Overlay & Sandbox Tamper Guards**:
   - Add concrete `SessionOverlay` (`internal/proxy/overlay.go`) for execution-local read-after-write consistency and slash-safe `GET /v2/executions/{id}/writes` auditing.
   - Lift the 29s sandbox timeout cap to configurable `SANDBOX_MAX_TIMEOUT_SECONDS` (default `600s`), strip `ProtectedPaths` from agent patch files before execution, and apply read-only `overlay_files` (`0444`) inside `deploy/k8s/sandbox/run.py`.
   - Add pure Layer 0 `protocol.ScoreRubric` (`essential`/`important`/`pitfall`/`veto`), `CheckWriteIntents`, `SummarizeResults` (`pass@k`/`pass^k`), and `CompareRuns`, shared across `eval` (Funnel `early_abort`, active-task job completion, stateless `POST /v2/jobs/ab-compare`) and `release` (cross-model 5-dimensional Pareto gate).

4. **Two-Stage L3 Sealed Gating, Single-Writer MinIO Prefixes & Independent Online Semantic Evaluation**:
   - Physically partition MinIO into single-writer prefixes: `traces/*` (`gateway`), `recordings/*` (`replay-proxy`), `datasets/visible/*` (`scheduler`), `datasets/sealed/*` (`release-controller`), `artifacts/*` (`worker`, skipped via 1-line `if !task.IsSealed` guard), and `benchmark/*` (`benchmark-service`).
   - Implement two-stage gating in `cmd/release-controller`: visible jobs run first (`GATE_PENDING`); failures reject immediately with zero wasted sealed compute; visible passes with `sealed_dataset_version` transition to `SEALED_GATE_PENDING` and return only aggregate `SealedGateResult` verdicts (`READY_FOR_CANARY` / `REJECTED_OVERFIT` / `REJECTED_SAFETY`).
   - Enforce compile-time AST isolation in `internal/arch_test.go`: `internal/benchmark` and `cmd/benchmark-service` cannot import `pgx`, `etcd`, `eval`, `workflow`, `release`, `configcenter`, `sandbox`, or `gateway`, nor invoke `storage.OpenPostgres`/`storage.OpenEtcd` (even via import aliases).
   - Host the online async semantic evaluator inside `internal/benchmark/online_eval.go` on an independent Kafka consumer group (`evohelix-online-eval`) so `cmd/trace-ingester` stays pure ETL; append evaluations to ClickHouse `trace_evaluations` (zero `ALTER TABLE UPDATE` mutations) and export additive Prometheus Counters (`evohelix_online_eval_{samples_total,score_sum,failures_total}`) consumed by `release`'s 30s slow-path sliding-window breaker.

## Alternatives Considered

- **Maintaining a built-in Python agent and optimizer inside this repository**: Rejected to avoid dual-runtime maintenance debt and algorithm lock-in; real agents and RSI strategies evolve independently and plug in cleanly over HTTP SPIs.
- **HMAC `ExecToken` revocation & remote `DELETE /v1/executions/{id}` cancellation**: Rejected as high-complexity overhead for rare edge cases; `RenewLease` Fencing CAS + HTTP context cancellation + attempt-scoped `execution_id` + `429` cost caps already prevent zombie corruption cleanly.
- **Stateful `comparisons` and `rule_lifecycles` PostgreSQL tables**: Rejected because rule confidence decay belongs to external RSI optimizers, and stateless A/B job submission + on-the-fly `CompareRuns` requires zero extra schema state.
- **Updating `traces` rows in ClickHouse via `ALTER TABLE UPDATE`**: Rejected as a MergeTree anti-pattern; append-only `trace_evaluations` with a 30-day TTL avoids background mutation stalls.

## Consequences & Trade-offs

- **Positive**: Any language/framework Agent or RSI optimizer integrates without touching Go core; online edge `gateway` has zero inference-bus blast radius; sealed holdout datasets are protected by storage prefixes, HTTP `403` guards, zero artifact persistence, and Go AST checks; cross-model cost migrations (`primary_metric: "cost_micros"`) and HTTP-200 silent hallucination rollbacks work natively.
- **Trade-offs**:
  - `SessionOverlay` and `WriteAudit` are in-process bounded FIFO structures (`4,096` executions) on `replay-proxy`; multi-replica deployments should use sticky routing by `X-Execution-ID` when pairing write-intent assertions with overlay reads.
  - `inference-proxy` enforces `X-EvoHelix-Max-Cost-Micros` pre-call, so the final in-flight turn can slightly exceed the cap before subsequent turns receive `429`.
  - `testbed mock-agent` remains strictly a minimal CI/local test double exposing `/v1/invoke` (offline `TargetAgent` SPI) and a thin `/v1/agent` pass-through double for local gateway smoke/benchmark runs; production deployments attach external agents to both endpoints.

## Verification

- `internal/arch_test.go`: Enforces the 4-layer dependency matrix, per-command deny lists, and AST selector bans on `storage.OpenPostgres`/`OpenEtcd` in `benchmark`.
- `test/spi_integration_test.go` (`TestDoubleSPI`): Verifies end-to-end HTTP interoperability across `TargetAgent` SPI, `SessionOverlay`, `WriteAudit`, authoritative metering, structured Rubric + Write-Intent grading, sealed zero-artifact isolation, `RSIOptimizer` webhook callbacks, visible diagnostics vs. sealed `403`, MinIO Experiment Ledger + `ParetoFrontier`, and two-stage L3 gating.
- Full verification: `go vet ./...`, `go test -count=1 ./...` (23 packages), `CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath ./cmd/...`, `python -m unittest discover -s deploy/k8s/sandbox`, `docker compose config`, and `kubectl kustomize deploy/k8s`.
