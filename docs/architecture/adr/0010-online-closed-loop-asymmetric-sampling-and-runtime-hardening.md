# ADR-0010: Online-to-Offline RSI Closed-Loop Hardening, Asymmetric Candidate Sampling & Core Runtime Reliability

- **Status:** Accepted
- **Date:** 2026-12-18
- **Components:** `internal/gateway`, `internal/collector`, `cmd/trace-ingester`, `deploy/sql/clickhouse.sql`, `internal/benchmark`, `cmd/benchmark-service`, `internal/protocol`, `internal/model`, `internal/eval`, `internal/release`, `internal/proxy`, `internal/inference`, `internal/platform`, `internal/storage`, `cmd/worker`, `internal/sandbox`, `deploy/k8s/`, `deploy/apps.yml`

## Context

Deep end-to-end review of the Double-SPI platform after [ADR-0009](./0009-statistical-gating-meta-eval-and-interactive-sandbox.md) uncovered three clusters of concrete functional and concurrency seams:

1. **Broken online-to-offline RSI seams:**
   - `gateway`, `collector`, and ClickHouse `traces` captured only request `input` without streamed `output`, leaving `OnlineEvaluator.judgeTrace` blind to actual agent answers.
   - At default `5%` online eval sampling (`ONLINE_EVAL_SAMPLE_RATE=0.05`) and `MinSamples=200`, canary stages averaged only `10` semantic samples (`< SemanticMinSamples=20`), starving the semantic breaker; additionally, `SemanticFailures` was queried from Prometheus but unused in `breaker.go`, and online Rubric vetoes could be diluted inside average scores.
   - `ScanBadcases` mined positive feedback (`signal_value > 0` / `thumbs_up`) as badcases; approved HITL triage items were never consumed by `Mine()`; periodic scans used a static startup `PARENT_VERSION` instead of the latest promoted version; `ParetoFrontier` kept `rejected_gate` / `rejected_overfit` records; embedding failures aborted `Mine()` outright; and interactive sandbox exploration silently resurrected deleted files during verification.
2. **Statistical gating, calibration, and sealed boundary gaps:**
   - `release.Defaults()` left `SignificanceAlpha = 0`, disabling statistical enforcement on default `POST /releases` calls; `interval()` hardcoded 95% bounds regardless of `Alpha`; `p99_latency_ms` bootstrapped the sample maximum below `100` cases; and uncentered bootstrap on multi-trial sparse wins (e.g., 4 wins / 0 losses / 16 ties) was anti-conservative (`p = 0.0145` vs. exact `0.0625`).
   - Judge requests lacked `response_format: {"type":"json_object"}` and markdown code-fence tolerance; `CalibrateJudge` passed veto rubrics with zero `expected_veto` samples; `release-controller` did not bind `report.judge_model` against dataset `oracle.model` or re-check calibration at sealed gates; and unvalidated `EvalCase.InputRef` allowed visible datasets to read `datasets/sealed/*` from shared MinIO.
3. **Core runtime concurrency and resilience bugs:**
   - `replay-proxy` held a PostgreSQL advisory-lock transaction open across 30s live outbound HTTP tool calls, risking DB pool exhaustion; `singleflight` shared the first caller's cancelable `ctx`.
   - `llm.reply.events` hardcoded `2` async reply partitions (limiting KEDA worker reply throughput) and `model-consumer` retried upstream 5xx/429 errors every `100ms` without bound or backoff.
   - Unvalidated `/v1/feedback` `stage` values could poison ClickHouse `UInt8` inserts and stall `trace-ingester`; `cmd/worker` shut down its interactive sandbox `SessionRouter` before `worker.Run` finished draining; `run.py` `_oneshot` timeouts did not kill child process groups; `client-go` used default `5 QPS / 10 Burst`; `overlays/gvisor` omitted the `RuntimeClass` object; and `http.Server` / `http.Transport` / `etcd` / PromQL `NaN` latency handling lacked key timeouts or missing-data guards.

## Decision

1. **End-to-End Output Capture & Asymmetric Candidate Online Sampling:**
   - Extended `collector.Event` (`Output`, `OutputRef`, `OutputState`), `collector.Capture` (reusing 4 KiB pooled chunks and `>64 KiB` MinIO `bodies/<event_id>/output` offload), `gateway.streamUpstream`, `trace-ingester`, and ClickHouse `traces` so `OnlineEvaluator` evaluates real PII-masked `input` + `output` (fetching `InputRef`/`OutputRef` from MinIO when offloaded).
   - Preserved `ONLINE_EVAL_SAMPLE_RATE=0.05` (5%) for steady-state/control traffic and added `ONLINE_EVAL_CANDIDATE_SAMPLE_RATE=0.20` (20%) applied solely when `ev.Cohort == "candidate"` (`max(sample_rate, candidate_sample_rate)`). A 200-request canary cohort now yields ~40 semantic samples (`>= SemanticMinSamples=20`) without multiplying baseline LLM Judge cost.
   - Added `evohelix_online_eval_vetos_total` (`Cohort.SemanticVetos`) triggering immediate zero-tolerance canary rollback regardless of `SemanticMinSamples`, and wired `Cohort.SemanticFailures` failure-rate regression checks into `semanticRegression`.

2. **Closed-Loop Badcase Mining, Dynamic Parent Resolution & Sandbox Deletions:**
   - Filtered positive feedback (`signal_value > 0` and `thumbs_up`/`positive`/`like`) out of `ScanBadcases`.
   - Updated `Service.Mine` to automatically incorporate approved HITL triage items carrying valid oracles and to fall back cleanly with `slog.Warn` to exact-key clustering when embeddings fail (with dimension checks in `cosine` and `centroid.add`).
   - Added read-only `GET /route` on `release-controller` and `ReleaseClient.CurrentStable` on `benchmark-service` so `RunPeriodicScan` tracks the promoted `stable_version` over HTTP without violating `internal/arch_test.go`'s zero-etcd/zero-PG boundary.
   - Added `PATCH /v2/experiments/{id}` to record terminal promotion/rejection outcomes and excluded `rejected_safety`, `rejected_gate`, and `rejected_overfit` records from `protocol.ParetoFrontier`.
   - Added `InvokeArtifacts.DeletedFiles` so files removed during interactive sandbox exploration stay deleted in the clean verification Pod while `ProtectedPaths` and `OverlayFiles` remain untouched.

3. **Statistically Sound Defaults, Judge Calibration Binding & Minimal Sealed Boundary:**
   - Added `ResponseFormat` (`{"type":"json_object"}`) to `model.Request` and `protocol.ExtractJSONObject` markdown-fence stripping across `ParseRubricResults`, `eval/state.go:ReduceReply`, and `benchmark/diagnostics.go:DraftRubrics`.
   - Fixed `protocol/stats.go`: `interval(values, alpha)` respects `cfg.Alpha`; `MinP99BootstrapCases` raised to `100`; multi-trial primary metrics compute `PValue` via deterministic 2,000-draw paired sign-flip permutation testing (balanced when $2^{\text{discordant}} \mid 2000$) plus discordant-pair low-power checks while keeping Paired Cluster Bootstrap for confidence intervals. Enabled `SignificanceAlpha = 0.05` by default in `release.Defaults()` (retaining `fallback_deterministic` for small low-power sets and explicit `0` opt-out).
   - Added `DatasetSummary.JudgeModels` (`protocol.Dataset.Summary`) and enforced `report.JudgeModel` matching across release creation, visible gate, and sealed gate; required at least one `ExpectedVeto: true` calibration sample whenever a calibration rubric defines `veto`-level items.
   - Enforced `protocol.ValidateInputRef` (`bodies/` and `traces/` prefix allowlist, no `..`) in both `ValidateDataset` and `eval.Engine.caseInput`, and redacted `case_id` / `source_trace_id` to `"[sealed]"` in worker logs and OTel spans for sealed tasks.

4. **Core Backend Infrastructure Reliability:**
   - **Replay Proxy:** Narrowed `Service.record` so live downstream HTTP calls run outside `pgSetLocker.WithLock`, re-checking `checkUnsealed` and writing drafts inside the brief shared lock; decoupled `singleflight` loads in `cache.go` via a 15s `context.WithoutCancel` timeout.
   - **Inference Bus:** Made `llm.reply.events` sync/eval partition counts configurable via `REPLY_SYNC_PARTITIONS` / `REPLY_EVAL_PARTITIONS` (default `2` each), and replaced fixed `100ms` upstream retries in `model-consumer` with jittered exponential backoff capped at `5` retries (`100ms..1600ms`, honoring `Retry-After`).
   - **Gateway, Ingester, Platform & Breaker:** Validated `/v1/feedback` (`stage ∈ [0, 100]`, `cohort ∈ {"", "control", "candidate"}`), skipped out-of-range `stage` rows with `slog.Warn` in `trace-ingester`, set `IdleTimeout: 120s`, `ResponseHeaderTimeout: 60s`, and etcd keepalive (`10s / 3s`), and guarded `breaker.go` against `NaN → 0` missing P99 latency.
   - **Worker & Sandbox:** Decoupled `SessionRouter` shutdown in `cmd/worker` so interactive sessions stay open until `worker.Run` completes drain; set Compose `worker` default `replicas: 1` to match `SANDBOX_SESSION_ADVERTISE_URL`; enabled POSIX process-group cleanup (`group = os.name == "posix"`) for `_oneshot` in `run.py`; raised `client-go` `QPS/Burst` to `50/100`; and added `gvisor-runtimeclass.yaml` (`node.k8s.io/v1` `RuntimeClass`) to `deploy/k8s/overlays/gvisor/`.

## Alternatives Considered

- **Raising global `ONLINE_EVAL_SAMPLE_RATE` to 20%:** Rejected because steady-state traffic dominates volume (`95%+` during initial canary stages), multiplying online LLM Judge costs 4× unnecessarily.
- **Letting `benchmark-service` read etcd directly for `stable_version`:** Rejected to preserve `internal/arch_test.go`'s compile-time zero-etcd/zero-PG isolation; HTTP `GET /route` on `release-controller` keeps the boundary intact.
- **Full mTLS/RBAC, multi-account MinIO IAM, or multi-model Judge panels:** Deliberately excluded as out-of-scope enterprise/research complexity relative to EvoHelix's core pure-platform mission.

## Consequences & Trade-offs

- **Benefits:** Online semantic judging now inspects actual outputs without inflating steady-state costs; safety vetoes trip canary rollback immediately; mining/triage/ledger/parent-version form a working multi-round loop; default releases enforce sound paired statistics and sealed `InputRef` isolation; and `replay-proxy`, `model-consumer`, `trace-ingester`, `worker`, and `sandbox` eliminate concrete production concurrency and shutdown faults.
- **Trade-offs:**
  - Existing ClickHouse deployments upgrading in place must run `ALTER TABLE traces ADD COLUMN IF NOT EXISTS output String DEFAULT '', ADD COLUMN IF NOT EXISTS output_ref Nullable(String), ADD COLUMN IF NOT EXISTS output_state String DEFAULT ''`.
  - Changing `REPLY_SYNC_PARTITIONS` or `REPLY_EVAL_PARTITIONS` requires matching Kafka topic partition provisioning and KEDA `partitionLimitation`.
  - When `Record` loses a race against `Seal` while a live downstream tool call is in flight, the tool call has already executed, though the unaccepted draft is cleanly rejected with `409 Conflict` without polluting the sealed manifest.

## Verification

- `go vet ./...`, `go build ./cmd/...`, and `go test -race -count=1 ./...` (with `CGO_ENABLED=1`) pass across all 24 Go test packages, including `TestArchitectureLayerBoundaries`, `TestDoubleSPI`, and `TestEndToEndRSIClosedLoop`.
- All 43 Python unit tests pass across `bench/` (16), `deploy/k8s/sandbox/` (16), `sdk/python/tests/` (8), and `examples/` (3).
- `kubectl kustomize deploy/k8s/overlays/gvisor` renders the `gvisor` `RuntimeClass` (`handler: runsc`) cleanly.
