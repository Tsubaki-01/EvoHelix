# ADR-0009: Stateless Replay State, Statistical Gating, Judge Meta-Eval, Semantic Clustering & Interactive Sandbox SPI

- **Status:** Accepted
- **Date:** 2026-12-18
- **Components:** `internal/proxy`, `cmd/replay-proxy`, `internal/protocol`, `internal/release`, `internal/model`, `internal/inference`, `cmd/inference-proxy`, `internal/benchmark`, `cmd/benchmark-service`, `internal/sandbox`, `internal/eval`, `cmd/worker`, `deploy/k8s/sandbox/run.py`, `sdk/python`, `examples/`

## Context

Operating a pure-platform Double-SPI evaluation and self-evolution system at multi-replica scale exposed six architectural gaps:

1. **Replica-local replay state:** `cmd/replay-proxy` stored `SessionOverlay` and `WriteAudit` in process memory, breaking read-after-write consistency and write-intent auditing across horizontally scaled replicas.
2. **Unquantified gate noise:** Deterministic pass-count comparisons (`cand > base`) lacked statistical significance testing, allowing small-sample random improvements to pass offline quality gates and making single-case sealed jitter prone to false overfit rejections.
3. **Uncalibrated LLM Judges & prompt drift:** Offline evaluation (`internal/eval/engine.go`) and online semantic evaluation (`internal/benchmark/online_eval.go`) maintained separate Rubric prompt templates, and release gating had no mechanism to verify Judge accuracy, Cohen's $\kappa$, safety-veto recall, or length-bias resistance before trusting Rubric scores.
4. **Surface-level badcase clustering & cross-window split leakage:** Grouping failures solely by `(error_type, tool_name, signal_type)` lumped distinct `semantic_fail` root causes together, while stateless CRC32 splitting allowed paraphrased near-duplicates arriving across different mining windows to leak between `train` and `eval`.
5. **One-shot-only code sandboxes:** Coding agents could not iteratively inspect workspaces, edit files, and run intermediate tests inside an isolated environment before final tamper-proof grading.
6. **External integration boilerplate:** External Python agents and optimizers had to reimplement 0-based canonical `X-Occurrence` tracking, `429 budget_exceeded` handling, and platform HTTP client wrappers.

## Decision

All six enhancements preserve the existing four-layer compile-time dependency matrix (`internal/arch_test.go`), single-writer MinIO prefixes, and zero-agent-loop / zero-optimizer-algorithm core platform boundary:

1. **Stateless Redis-Backed Replay Overlay & Audit (`internal/proxy/redis_state.go`, `cmd/replay-proxy`):**
   - Upgraded `OverlayStore` and abstracted `AuditStore` with `context.Context` and explicit error returns; `cmd/replay-proxy` wires a shared `RedisStateStore` (`REPLAY_STATE_TTL`, default `2h`) and exposes Redis `Ping` on `/readyz`.
   - Non-read-only tool writes execute a single `EVALSHA` Lua script (`cjson`) with Cluster hash-tag keys (`replay:overlay:{<execution_id>}`, `replay:audit:{<execution_id>}`) to atomically merge top-level JSON patch fields and append `WriteIntent` records in one RTT, eliminating concurrent lost updates.
   - Read hot-path protection keeps `Execution == ""` at zero Redis calls and zero extra allocations, and issues a single `HMGET` (`"*"` + `entityKey`) when `Execution != ""`—cloning/merging the sealed body only when a patch matches. Redis errors fail closed with HTTP `502`.

2. **Pure-Go Paired Statistical Significance Gates (`internal/protocol/stats.go`, `internal/release/gate.go`):**
   - Implemented zero-dependency **Exact McNemar** one-sided binomial testing (using `math.Lgamma` to prevent factorial overflow) for single-trial `pass_rate`, and deterministic **Paired Cluster Bootstrap** (`B = 2000`, `math/rand/v2` PCG seeded from SHA-256 of sorted `expectedIDs`) for multi-trial and continuous metrics (`pass^k`, `pass@k`, `tool_error_rate`, `avg_agent_tokens`, `cost_micros`, `p99_latency_ms`), normalizing every metric to positive improvement `gain`.
   - Always attaches `GateResult.Significance` and `RunComparison.Significance` (`GET /v2/jobs/compare`). Hard statistical gating activates when `Options.SignificanceAlpha > 0` (default `0` preserves backward compatibility; production recommends `0.05`), with `MinStatCases` (default `20`), `LowPowerPolicy` (`"fallback_deterministic"` or `"reject"`), `NonInferiorityMargin` (default `0.02`), `p99_latency_ms` `< 30` ratio-bound fallback, and aggregate-only `SealedGateResult` generalization gap confidence bounds (zero `case_id` exposure).

3. **Unified Layer 0 Judge Prompt & Immutable Judge Meta-Eval (`internal/protocol/rubric.go`, `internal/benchmark/calibration.go`, `internal/release/clients.go`):**
   - Centralized Rubric Judge request construction in Layer 0 `protocol.BuildRubricJudgeRequest`, shared identically by offline evaluation, online evaluation, and Judge calibration.
   - Added `POST /v2/judge/calibrate` and `GET /v2/judge/calibrations/{version}` on `benchmark-service`, computing confusion matrix (`TP`/`TN`/`FP`/`FN`), `Accuracy`, `TPR`, `TNR`, **Cohen's $\kappa$** (explicitly marking `kappa_undefined = true` and failing when $1 - p_e < 10^{-9}$), `VetoFNR`, and `LengthBiasRate` (`bias_trap: "verbose_wrong"`), persisted immutably under `benchmark/calibrations/{judge_version}.json` (`409` on duplicate).
   - Added `DatasetSummary.UsesJudge` and HTTP `CalibrationClient` on `release.Controller` (no Go import of `internal/benchmark`), enforcing optional `REQUIRE_JUDGE_CALIBRATION` and `JUDGE_CALIBRATION_MAX_AGE` (default `720h`) fail-fast in `CreateWithSealed` (`400`) and in `checkVisibleGate` (`GATE_REJECTED`, `uncalibrated_judge`).

4. **Direct Metered `/v1/embeddings` & Cross-Window Semantic Dedup/Clustering (`internal/inference/proxy.go`, `internal/benchmark/embed_cluster.go`):**
   - Mounted `POST /v1/embeddings` directly on `cmd/inference-proxy` (max 128 inputs/batch), bypassing the Kafka chat bus to avoid multi-megabyte vector payloads blocking chat replies while reusing `RedisQuotaLimiter` dual RPM/TPM buckets and authoritative `inference:usage:{id}` budget/cost accounting. Added deterministic 64-dim character 3-gram feature hashing to `test/fakes/mockllm` for offline CI reproducibility.
   - Upgraded `benchmark.Service.Mine` to extract failed `trace_evaluations.rubric_results` (zero ClickHouse DDL changes), embed PII-masked failure contexts in batches of `<= 64`, persist high-threshold (`>= 0.90`) near-duplicate family centroids with permanent `train`/`eval` splits in MinIO `benchmark/dedup/families.json` (LRU-capped at 5,000 families), and perform medium-threshold (`0.75..0.89`) Greedy Centroid clustering to split semantic root causes without single-linkage chain drift. Leaving `EMBEDDING_MODEL` empty falls back cleanly to rule clustering and CRC32 splitting.

5. **Dual-Pod Interactive Code Sandbox Session SPI (`deploy/k8s/sandbox/run.py`, `internal/sandbox/session.go`, `cmd/worker`):**
   - Extended `CodeSpec.Interactive`, `InvokeEndpoints.SandboxExecURL`, and `X-EvoHelix-Sandbox-Token` without modifying any LLM tool schema.
   - Extended `run.py` with env-configurable `SANDBOX_RLIMIT_AS_MB` / `SANDBOX_RLIMIT_NPROC` and persistent `/tmp/workspace` `init` / `exec` / `export` modes (forbidding `overlay_files` during exploration, blocking symlink escapes during export, and capping export at 500 files / 8 MiB).
   - Hosted `SessionRouter` directly inside `cmd/worker` (`SANDBOX_SESSION_ADDR`, default `:8092`, advertised via Kubernetes Downward API `POD_IP` or `SANDBOX_SESSION_ADVERTISE_URL`) with constant-time 256-bit token verification, `RunWithLease`-bound workspace export into `state.Artifacts.PatchFiles`/`GitDiff`, and asynchronous exploration Pod deletion before running final verification in a brand-new tamper-proof Pod (`SanitizeFiles(ProtectedPaths)` + read-only `OverlayFiles`).

6. **Stdlib-Only Python Adapter SDK & Standalone Examples (`sdk/python/`, `examples/`):**
   - Delivered a ~330-line zero-dependency Python 3.10+ SDK (`EvoHelixAgentServer`, `ExecutionContext`, 0-based canonical `ToolClient`, `EvoHelixSandboxEnv`, `EvoHelixOptimizerServer`, `PlatformClient`) and runnable reference adapters (`examples/mini-swe-adapter/`, `examples/reflective-optimizer/`) completely outside the Go core binaries.

## Alternatives Considered

- **Routing `/v1/embeddings` through Kafka `llm.req.*`:** Rejected because a single 128-item embedding batch of 1536-dim floats reaches 2–4 MiB, exceeding Kafka's default 1 MiB message limit and introducing head-of-line blocking on chat replies.
- **Dedicated 11th microservice for interactive sandbox sessions:** Rejected because KEDA scales workers `0→N→0` and an extra proxy hop complicates Pod ownership and Fencing cleanup; advertising worker `POD_IP:8092` keeps exploration lifecycle strictly tied to `RunWithLease`.
- **Local `hasWritten` cache in `replay-proxy`:** Rejected because writes on replica A would be missed by reads on replica B; a single `HMGET` preserves multi-replica read-after-write consistency without cloning untouched bodies.
- **Single-linkage connected-component clustering:** Rejected due to chain drift merging unrelated failures across intermediate points; Greedy Centroid clustering preserves high cluster cohesion deterministically.

## Consequences & Trade-offs

- **Benefits:** Horizontal multi-replica safety for `replay-proxy`, statistically rigorous offline and sealed release gates, calibrated & unified Rubric Judges, cross-window anti-leakage badcase mining, safe iterative coding exploration with physically isolated final grading, and frictionless Python agent/optimizer onboarding.
- **Trade-offs:**
  - `benchmark/dedup/families.json` uses an in-process mutex suitable for single-writer `benchmark-service` deployments; running concurrent `benchmark-service` writers would require compare-and-swap object updates.
  - Interactive sandbox exploration relies on direct pod-IP routing (`POD_IP:8092`) in Kubernetes; local Docker Compose multi-replica worker services behind a single DNS name cannot pin session requests to one replica.
  - Statistical hard gating originally defaulted to `SignificanceAlpha = 0` (`< 30` P99 ratio-bound); [ADR-0010](./0010-online-closed-loop-asymmetric-sampling-and-runtime-hardening.md) subsequently updated `release.Defaults()` to enable `significance_alpha: 0.05` by default (with `fallback_deterministic` for low power), added paired sign-flip permutation p-values for multi-trial metrics, and raised the P99 bootstrap threshold to `100` cases.

## Verification

- `go vet ./...` and `go test -race -count=1 ./...` pass across all Go packages, including `TestArchitectureLayerBoundaries` (zero boundary relaxations), `TestDoubleSPI`, and `TestEndToEndRSIClosedLoop` (live Go services + live Python SDK agent and optimizer subprocesses across 4 evolution rounds).
- Python unit tests pass across `deploy/k8s/sandbox` (15 tests), `sdk/python/tests` (8 tests), `examples/` (3 tests), and `bench/` (16 tests).
- All 10 Linux binaries cross-compile (`GOOS=linux GOARCH=amd64 CGO_ENABLED=0`), and both `kubectl kustomize deploy/k8s` / `overlays/gvisor` and `docker compose config` validate cleanly.
- Go microbenchmarks confirm `BenchmarkProxyReplayRedis/NoExecution` retains `1,329 B/op` and `26 allocs/op` (0 B/op and 0 allocs/op overhead vs. baseline `L1`, 0 Redis calls).
