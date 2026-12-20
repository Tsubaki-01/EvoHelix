# HTTP API Reference

This reference documents every HTTP endpoint exposed by EvoHelix services, verified directly against `cmd/` and `internal/`.

## Default Ports Overview

| Service | Container Port | Host Port (Default) | Host Port (`deploy/compose.windows.yml`) |
| :--- | :---: | :---: | :---: |
| `gateway` | `8080` | `8080` | `28080` |
| `gateway-b` | `8080` | `8090` | `28090` |
| `scheduler` | `8081` | `8081` | `28081` |
| `mock-agent` (`testbed`) | `8082` | `8082` | `28082` |
| `demo-tools` (`testbed`) | `8083` | `8083` | `28083` |
| `replay-proxy` | `8084` | `8084` | `28084` |
| `benchmark-service` | `8086` | `8086` | `28086` |
| `model-consumer` | `8087` | `8087` | `28087` |
| `release-controller` | `8088` | `8088` | `28088` |
| `inference-proxy` | `8089` | `8089` | `28089` |
| `console` | `8095` | `8095` | `28095` |
| `mock-optimizer` (`testbed` standalone) | `8091` | `8091` *(standalone CLI)* | `8091` *(standalone CLI)* |
| `mock-llm` (`testbed`) | `8080` | `18080` | `18080` |

All HTTP servers are wrapped with OpenTelemetry (`otelhttp`), accept/propagate W3C `traceparent` headers, enforce default `4 MiB` JSON body limits (`413 Request Entity Too Large`; `32 MiB` on bulk `PUT /datasets/{version}`), and expose built-in Kubernetes probes:
- **`GET /healthz`**: `200 OK` `{"status":"ok"}` while the process is alive.
- **`GET /readyz`**: `200 OK` when ready (gateway remains `200 OK` while serving from its local `STABLE_SNAPSHOT` fallback), or `503 Service Unavailable` (`{"status":"draining"}` immediately on `SIGTERM` / `{"status":"not_ready","error":"..."}` on dependency failure).

Standard error responses use JSON `{"error": "<message>"}` or plain-text HTTP error messages.

---

## 1. Gateway (`cmd/gateway` — `:8080`)

### `POST /v1/agent`

Executes an online Agent turn via pure HTTP/SSE edge pass-through (`UPSTREAM_URL`) with session-sticky canary routing and non-blocking trace capture of both `input` and streamed `output` payloads (`>64 KiB` offloaded to MinIO `bodies/<event_id>/{input,output}`). (Queued LLM inference is served exclusively by standalone `cmd/inference-proxy`.)

- **Optional Request Headers:**
  - `traceparent` — W3C trace context propagated end-to-end.
  - `X-Replay-Mode` — When non-empty (`record` or `replay`), forwarded upstream for tool replay.
  - `X-Recording-Set` — Recording set identifier forwarded upstream and stored on trace events.
  - `X-Case-ID` — Case identifier for recording/replay (defaults to active `trace_id`).
  - `X-Execution-ID` — Optional execution correlation ID.
  - `X-Config-Ref` — Optional external configuration reference forwarded upstream verbatim.
- **Request Body (`application/json`):**

```json
{
  "session_id": "sess-123",
  "input": "Check order #42",
  "stream": true,
  "model": "gpt4o"
}
```

`session_id` (body or `X-Session-ID`) and `input` or `messages` are required (`400 Bad Request` if missing). `model` defaults to the active route config's model (fallback `gpt4o`).

- **Response Headers:**
  - `X-Config-Version` — Resolved config version (`stable` or candidate).
  - `X-Release-ID` — Active canary release ID (empty when no rollout is active).
  - `X-Cohort` — `control` or `candidate`.
  - `X-Stage` — Active canary percentage (`0`, `5`, `25`, `50`, `100`).
  - `X-Route-Revision` — etcd `ModRevision` of the active route snapshot (when `ROUTING_ENABLED=true`).
- **Response Body:**
  - `stream: true` (or `text/event-stream`): Upstream SSE chunks streamed with 16 KiB pooled buffers.
  - `stream: false`: Upstream JSON response.
- **Status Codes:** Upstream status on success/error (`429`, etc.), `400 Bad Request`, `413 Request Entity Too Large`, `502 Bad Gateway`.

### `POST /v1/feedback`

Records explicit or implicit user feedback signals (such as `thumbs_down`, `user_correction`, `retry_abandon`, or `loop_detected`), incrementing `evohelix_gateway_feedback_total` and emitting a high-priority trace event (`100%` retained by tail sampling).

- **Request Body (`application/json`):**

```json
{
  "trace_id": "c3193c59...",
  "session_id": "sess-123",
  "release_id": "rel-1",
  "config_version": "v2",
  "cohort": "candidate",
  "stage": 5,
  "signal_type": "user_correction",
  "signal_value": -1.0,
  "correction_text": "Refund should only apply to canceled orders.",
  "loop_detected": false
}
```

`trace_id` is required (`400 Bad Request` if blank). `stage` must be in `[0, 100]` and `cohort` must be `""`, `"control"`, or `"candidate"` (`400 Bad Request` otherwise). `signal_type` defaults to `"thumbs_down"`.

- **Status Codes:** `202 Accepted`, `400 Bad Request`, `413 Request Entity Too Large`.

### `GET /metrics`

Exposes Prometheus metrics for gateway traffic, Go runtime/GC stats (`runtime/metrics`), trace collector/WAL, and etcd router watch health.

---

## 1.5 Inference Proxy (`cmd/inference-proxy` — `:8089`)

Standalone OpenAI-compatible metering proxy submitting synchronous inference over Kafka (`Bus.SubmitSync`, replies routed to `llm.reply.sync` via `inference-sync-replies`).

### `POST /v1/chat/completions`

Forwards a non-streaming OpenAI Chat Completions request (preserving `tools`, `tool_choice`, `tool_calls`, `tool_call_id`, `name`, `temperature`, `stream_options`, and `finish_reason`) through the fair-scheduled inference bus and meters authoritative usage in Redis.

- **Optional Request Headers:**
  - `X-EvoHelix-Lane` — `"eval"` (default) or `"online"`.
  - `X-EvoHelix-Execution-ID` — Attempt-scoped execution ID (e.g., `task-1/2`) for authoritative Redis metering (`inference:usage:<id>`).
  - `X-EvoHelix-Session-ID` — Kafka partition key (defaults to `X-EvoHelix-Execution-ID` or random UUID).
  - `X-EvoHelix-Max-Cost-Micros` — Positive integer micro-dollar ceiling; returns `429 Too Many Requests` (`{"error":{"code":"budget_exceeded","message":"..."}}`) once accumulated `cost_micros >= max`.
- **Status Codes:** `200 OK`, `400 Bad Request` (invalid request, unknown lane, or `stream: true`), `404 Not Found` (unregistered model), `413 Request Entity Too Large`, `429 Too Many Requests` (`budget_exceeded`), `502 Bad Gateway`, `504 Gateway Timeout`.

### `POST /v1/embeddings`

Direct OpenAI-compatible embeddings endpoint (**bypasses the Kafka chat bus** to keep multi-megabyte embedding batches off online reply channels) while enforcing distributed `RedisQuotaLimiter` RPM/TPM buckets and authoritative `inference:usage:<id>` budget/cost metering.

- **Request Body (`application/json`):** `{"model": "...", "input": "single text" | ["text-1", ...]}` (1 to `128` inputs per request).
- **Optional Request Headers:** `X-EvoHelix-Execution-ID`, `X-EvoHelix-Max-Cost-Micros` (`429 budget_exceeded` when exhausted).
- **Status Codes:** `200 OK`, `400 Bad Request` (missing model or batch outside `1..128`), `404 Not Found` (unregistered model), `413 Request Entity Too Large`, `429 Too Many Requests` (`rate_limit` with `Retry-After` or `budget_exceeded`), `502 Bad Gateway`, `504 Gateway Timeout`.

### `GET /internal/executions/{id}/usage`

Returns authoritative metered `protocol.ExecutionUsage` from Redis for execution `{id}` (supports attempt-scoped IDs containing `/` such as `task-1/2` and URL-encoded `%2F`):

```json
{
  "execution_id": "task-1/2",
  "prompt_tokens": 1200,
  "completion_tokens": 350,
  "total_tokens": 1550,
  "cost_micros": 6500,
  "llm_turns": 3
}
```

### `GET /metrics`

Exposes inference bus poison-pill DLQ counters (`inference_poison_pill_total`).

---

## 2. Replay Proxy (`cmd/replay-proxy` — `:8084`)

### `POST /tools/{name}`

Intercepts HTTP tool invocations for recording (`record`) or three-tier deterministic replay (`replay`).

- **Path Parameter:** `{name}` must exist in `PolicyRegistry` (default: `read`, `poll`, `write`), otherwise returns `404 Not Found`.
- **Request Headers:**
  - `X-Replay-Mode` *(required)* — `record` or `replay`.
  - `X-Recording-Set` *(required)* — Recording set name.
  - `X-Case-ID` *(required)* — Case identifier within the set.
  - `X-Occurrence` *(optional, default `0`)* — Non-negative repeat index for identical normalized calls.
  - `X-Business-Occurrence` *(optional)* — Non-negative repeat index for identical `business_keys` calls.
  - `X-Source-Trace` *(optional)* — Source trace ID (defaults to active W3C `trace_id`).
  - `X-Execution-ID` *(optional)* — Evaluation task/execution ID.
- **Request Body:** Must be a single JSON object (`{...}`).
- **Response Headers:**
  - `X-Replay-Source` — Resolution tier: `record`, `L1`, `L2`, `mock_write`, or `live_read`.
  - Forwarded headers when present: `Content-Type`, `ETag`, `Retry-After`, `X-Tool-Version`.
- **Status Codes:** Upstream/recorded status on success; `400 Bad Request` (missing required headers, unknown mode, or malformed JSON object), `404 Not Found` (unknown tool or unsealed set), `409 Conflict` (recording into an already-sealed set), `413 Request Entity Too Large`, `502 Bad Gateway`, `504 Gateway Timeout`.

### `POST /recordings/{set}/seal`

Acquires an exclusive PostgreSQL transaction advisory lock on `{set}`, sorts all `draft/` entries per case, writes immutable per-case indexes, and publishes `recordings/<b64(set)>/index` via S3 `If-None-Match: *`.

- **Status Codes:** `204 No Content`, `409 Conflict` (already sealed), `502 Bad Gateway`.

### `GET /v2/executions/{id}/writes`

Returns the ordered JSON array of `protocol.WriteIntent` records captured during replay mode for execution `{id}` (supports attempt-scoped IDs containing `/` such as `task-1/2` or URL-encoded `%2F`; captures both `L1`-matched writes and `mock_write` intercepts; returns `[]` when none exist). In production (`cmd/replay-proxy`), both `SessionOverlay` (`replay:overlay:{<id>}`) and `WriteAudit` (`replay:audit:{<id>}`) are persisted in shared Redis with TTL `REPLAY_STATE_TTL` (default `2h`) and updated atomically via a single `EVALSHA` Lua script so horizontally scaled replicas observe consistent read-after-write state and complete write audits.

```json
[
  {
    "execution_id": "exec-42",
    "recording_set": "demo-set-1",
    "case_id": "case-1",
    "tool": "write",
    "args": {"id": "order-42", "amount": 100},
    "source": "mock_write",
    "recorded_at": "2026-12-13T10:00:00Z"
  }
]
```

- **Status Codes:** `200 OK`, `502 Bad Gateway` (fail-closed on Redis state failure; `/readyz` pings Redis and returns `503` when unavailable).

### `GET /metrics`

---

## 3. Scheduler (`cmd/scheduler` — `:8081`)

All dataset, config, and job endpoints are mounted at both `/...` and `/v2/...`.

### `PUT /v2/datasets/{version}` *(also `PUT /datasets/{version}`)*

Creates an immutable visible evaluation dataset at `datasets/visible/{version}.json` in MinIO (`If-None-Match: *`). Cases support deterministic rules (`pattern`, `schema`, `expected`), structured `rubric_items` (`essential`, `important`, `pitfall`, `veto`), `write_intents`, `prefix_history`, `budget`, and `code` (`files`, `protected_paths`, `overlay_files`, `interactive`, `command`, `timeout_seconds`). Any non-empty `input_ref` must target `bodies/` or `traces/` without path traversal (`..`).

- **Status Codes:** `200 OK`, `400 Bad Request`, `409 Conflict`, `413 Request Entity Too Large`.

### `GET /v2/datasets`, `GET /v2/datasets/{version}` & `GET /v2/datasets/{version}/summary`

- `GET /v2/datasets` lists visible dataset versions from MinIO `datasets/visible/` (`[{"version":"..."}]`; never scans `datasets/sealed/`).
- `GET /v2/datasets/{version}` returns the visible `protocol.Dataset` JSON (never serves `datasets/sealed/*`).
- `GET /v2/datasets/{version}/summary` returns lightweight `protocol.DatasetSummary` (`version`, `case_count`, `case_ids`, `uses_tools`, `uses_judge`, `judge_version`, `judge_models`) consumed by `release-controller`.

### `GET /v2/configs`, `PUT /v2/configs/{version}` & `GET /v2/configs/{version}`

Lists (`GET /v2/configs` returning `version`, `model`, `create_revision`, `mod_revision` sorted newest first), creates, or fetches immutable agent-agnostic `protocol.ConfigEnvelope` objects at `/evohelix/config/versions/{version}` in etcd.

### `POST /v2/jobs` *(also `POST /jobs`)*

Submits a visible evaluation job (`is_sealed=false`, `status: "PENDING"`) with optional multi-trial, `prefix_fork`, and Funnel early-abort settings:

```json
{
  "dataset_version": "ds-1",
  "config_version": "v2",
  "trials_per_case": 3,
  "mode": "full",
  "early_abort": {
    "min_completed": 10,
    "min_pass_rate": 0.4,
    "max_safety_vetos": 1
  }
}
```

- **Response (`200 OK`):** `{"job_id": "<uuid>"}`
- **Status Codes:** `200 OK`, `400 Bad Request`, `404 Not Found`.

### `GET /v2/jobs`, `GET /v2/jobs/{id}` & `GET /v2/jobs/{id}/artifacts` *(also `/jobs*`)*

- `GET /v2/jobs?limit=50&status=&dataset_version=&config_version=` lists recent visible (`is_sealed=false`) jobs ordered by `created_at DESC` with aggregated task `progress` counts (`total`, `pending`, `running`, `waiting_llm`, `succeeded`, `failed`, `aborted`).
- `GET /v2/jobs/{id}` returns the visible `eval_jobs` record with `summary` (`pass_rate`, `pass_at_k`, `pass_pow_k`, `total_cost_micros`, `safety_vetos`, `aborted_tasks`), `progress`, and per-`(case_id, trial_idx)` `results` (including `rubric_results`, `write_checks`, `cost_micros`, `artifacts_ref`, `safety_veto`).
- `GET /v2/jobs/{id}/artifacts?case_id=<id>&trial_idx=0` returns the stored execution artifact JSON from MinIO `artifacts/*` for a visible job (`403 Forbidden` if sealed, `404 Not Found` if absent).

- **Status Codes:** `200 OK`, `400 Bad Request`, `403 Forbidden` (if `is_sealed=true`), `404 Not Found`.

### `POST /v2/jobs/ab-compare` & `GET /v2/jobs/compare?a=<idA>&b=<idB>`

Stateless micro-evaluation comparison (zero extra PostgreSQL tables):
- `POST /v2/jobs/ab-compare` accepts `{"dataset_version","baseline_config","candidate_config","trials_per_case","mode","early_abort"}`, submits two normal visible jobs, and returns `{"baseline_job_id","candidate_job_id"}`.
- `GET /v2/jobs/compare?a=<idA>&b=<idB>` computes `protocol.RunComparison` (`baseline`, `candidate`, `wins`, `losses`, `ties`, `pass_rate_delta`, `pass_pow_k_delta`, `cost_micros_delta`, `p99_delta`, and `significance` via Exact McNemar or Paired Cluster Bootstrap). Returns `403 Forbidden` if either job is sealed.

### Worker Interactive Sandbox Sessions (`cmd/worker` — `:8092`)

When `SANDBOX_ENABLED=true`, each worker exposes `POST /v2/sandbox/sessions/{escaped_execution_id}/exec` authenticated by the one-time 256-bit `X-EvoHelix-Sandbox-Token` header for `CodeSpec.Interactive` cases.

- **Request Body:** `{"command": ["pytest", "-q"], "timeout_seconds": 30}`
- **Response (`200 OK`):** `{"exit_code": 0, "stdout": "...", "stderr": "...", "timed_out": false, "duration_ms": 142}`
- **Status Codes:** `200 OK`, `400 Bad Request` (empty command), `401 Unauthorized` (token mismatch), `404 Not Found` (unknown or closed session), `500 Internal Server Error`.

### `GET /metrics`

Exposes scheduler fencing/reclaim counters (`evohelix_scheduler_*`) and, when `SANDBOX_ENABLED=true`, sandbox warm-pool gauges/histograms (`evohelix_sandbox_*`).

---

## 4. Release Controller (`cmd/release-controller` — `:8088`)

Release and exclusive L3 sealed-dataset control plane (PostgreSQL + etcd + MinIO `datasets/sealed/*` + Prometheus + Scheduler HTTP summary client; zero ClickHouse or LLM dependencies).

### `PUT /v2/sealed-datasets/{version}`

Write-only internal control-plane endpoint storing an immutable sealed holdout/red-team dataset at MinIO `datasets/sealed/{version}.json` (`If-None-Match: *`). No `GET` endpoint is exposed.

- **Status Codes:** `200 OK` (`{"version":"..."}`), `400 Bad Request`, `409 Conflict`, `503 Service Unavailable`.

### `GET /releases`

- When any of `dataset_version`, `parent_version`, or `config_version` query parameters is supplied, looks up whether a matching release exists and returns `{"exists": true, "release_id": "<uuid>"}`.
- When all three parameters are omitted, lists recent releases (`?limit=50&status=`) ordered by `created_at DESC` with sealed job IDs and `sealed_gate_result.job_pair` stripped identically to `GET /releases/{id}`.

### `POST /releases`

Creates a paired cross-model-capable release with optional two-stage L3 sealed gating:

```json
{
  "dataset_version": "ds-visible-1",
  "sealed_dataset_version": "ds-sealed-1",
  "parent_version": "stable",
  "config_version": "v2-qwen",
  "primary_metric": "cost_micros",
  "options": {
    "trials_per_case": 3,
    "max_overfit_gap": 0.15,
    "significance_alpha": 0.05,
    "min_stat_cases": 20,
    "low_power_policy": "fallback_deterministic",
    "non_inferiority_margin": 0.02,
    "observe_seconds": 60,
    "min_samples": 200,
    "error_tolerance": 0.01,
    "latency_tolerance": 0.10,
    "consecutive": 2,
    "manual_at": 25,
    "semantic_min_samples": 20,
    "semantic_score_tolerance": 0.10,
    "semantic_score_floor": 0.70
  }
}
```

- `primary_metric`: One of `pass_rate` (default), `pass_pow_k`, `pass_at_k`, `tool_error_rate`, `avg_agent_tokens`, `cost_micros`, `p99_latency_ms`.
- `baseline_job_id` / `candidate_job_id` *(optional pair)*: Reuse an existing non-sealed visible A/B job pair matching `(dataset_version, parent_version, config_version, trials_per_case)` instead of running duplicate visible jobs; `options.early_abort` optionally propagates Funnel early-abort thresholds onto newly created gate jobs.
- **Statistical Gating:** `GateResult.significance` is always computed (`exact_mcnemar` for single-trial `pass_rate`, deterministic paired sign-flip permutation p-values + 2,000-resample `paired_cluster_bootstrap` confidence intervals at `alpha/2`..`1-alpha/2` for multi-trial and continuous metrics, and `ratio_bound` fallback for `p99_latency_ms` below `100` cases). `significance_alpha` defaults to `0.05` on `POST /releases` (set explicitly to `0` to disable statistical enforcement), with `low_power_policy` controlling `"fallback_deterministic"` (default, falling back smoothly when `cases < 20` or discordant pairs lack power) vs. `"reject"`. When `REQUIRE_JUDGE_CALIBRATION=true` and `summary.uses_judge` is true, uncalibrated, model-mismatched (`report.judge_model` vs. `summary.judge_models`), failed, or expired `judge_version` reports are rejected fail-fast (`400`) on creation and (`GATE_REJECTED`, `uncalibrated_judge`) at both visible and sealed gate evaluation.
- **Two-Stage Gate Flow:** `GATE_PENDING` (visible jobs) → if failed, immediate `GATE_REJECTED` / `REJECTED_SAFETY` (zero sealed jobs created); if passed and `sealed_dataset_version` is set, expands `is_sealed=true` jobs (`SEALED_GATE_PENDING`) → `READY_FOR_CANARY` / `REJECTED_OVERFIT` / `REJECTED_SAFETY` / `GATE_REJECTED` (returning aggregate `generalization_gap_ci_low`/`generalization_gap_ci_high` and `sealed_significance` with zero case IDs).
- **Response (`200 OK`):** `{"release_id": "<uuid>"}`.

### `GET /releases/{id}`

Returns the `config_releases` row (with `sealed_baseline_job_id`, `sealed_candidate_job_id`, and internal `sealed_gate_result.job_pair` stripped; `sealed_gate_result` exposes aggregate verdict & gap only, zero per-case details) plus ordered `history` entries (`404 Not Found` if missing).

### `POST /releases/{id}/promote`

Manually approves promotion past a stage guarded by `options.manual_at`. Returns `404 Not Found` if missing and `409 Conflict` when the release is not in `CANARY` status or `expected_stage` does not match the current ratio.

### `POST /releases/{id}/rollback`

Immediately triggers an emergency manual rollback for an active `CANARY` release, enforcing `expected_stage` optimistic locking (`409 Conflict` on stage mismatch or concurrent transition), recording `reason` (default `"manual rollback"`) in `release_history`, and synchronously applying the rollback route (`canary_ratio = 0`) to etcd via Generation CAS.

- **Request Body:** `{"expected_stage": 25, "reason": "manual rollback"}`
- **Response (`200 OK`):** `{"rolled_back": true}`

### `POST /gateway-seconds`

Internal fast-path ingestion endpoint called every second by each gateway's `ReportLoop`.

### `GET /route`

Returns the active etcd `protocol.RouteConfig` (`stable_version`, `canary_version`, `release_id`, `canary_ratio`, `generation`) used by `benchmark-service` periodic mining to resolve the current promoted `parent_version` without accessing etcd directly.

### `GET /metrics`

Exposes `evohelix_release_active_gateways` and `evohelix_canary_ratio{release,stable,candidate}`.

---

## 5. Benchmark Service (`cmd/benchmark-service` — `:8086`)

Pure benchmark, diagnostics, HITL triage, experiment audit, online semantic evaluator, and `RSIOptimizer` SPI trigger service (see [Double-SPI Integration Reference](./spi.md) for the full webhook payload and callback contract). Compile-time AST checks forbid PostgreSQL (`pgx`) and `etcd` access.

### `POST /v2/benchmark/mine`

Scans ClickHouse `traces` and `trace_evaluations` (including failed `rubric_results`, while excluding positive feedback with `signal_value > 0` or `thumbs_up`/`positive`/`like`) over `window_seconds`, redacts PII (email, 18-digit ID, phone, tokens/secrets), clusters failures, automatically consumes approved HITL triage items with valid oracles alongside explicit `annotations`, enqueues unannotated leads into MinIO `benchmark/triage/`, freezes an 80% held-out visible dataset via `scheduler` (`PUT /v2/datasets/{version}`), and fires `POST <OPTIMIZER_URL>/v1/optimize` when threshold or `trigger_optimizer: true` is met. When `EMBEDDING_MODEL` is configured, badcases are embedded in batches (`<= 64`) via `inference-proxy` `/v1/embeddings` to assign persistent near-duplicate families in `benchmark/dedup/families.json` (preserving permanent `train`/`eval` splits across mining windows) and split semantic failure modes via Greedy Centroid clustering (`semantic_label`, `family_count`), degrading gracefully to exact-key clustering on embedding errors.

### `POST /v2/judge/calibrate`, `GET /v2/judge/calibrations` & `GET /v2/judge/calibrations/{version}`

Evaluates a labeled calibration set using the unified Layer 0 Rubric Judge prompt (`protocol.BuildRubricJudgeRequest` with `response_format: {"type":"json_object"}` and markdown-fence extraction) over the `eval` lane and persists an immutable calibration report at `benchmark/calibrations/{judge_version}.json` (`409 Conflict` on duplicate version, `404 Not Found` on missing `GET`; `GET /v2/judge/calibrations` lists all stored reports sorted newest first). Reports include `confusion` (`tp`, `tn`, `fp`, `fn`), `accuracy`, `tpr`, `tnr`, `cohens_kappa` (`kappa_undefined: true` fails calibration on degenerate sets), `veto_fnr` (rubrics containing `veto`-level items fail calibration if zero `expected_veto: true` samples are supplied), `length_bias_rate` (for `bias_trap: "verbose_wrong"`), and `passed`.

### `GET /v2/traces`

Queries recent online agent requests from ClickHouse `traces` left-joined with latest `trace_evaluations` (`?limit=50&window_seconds=86400&trace_id=&release_id=&cohort=&config_version=&only_bad=true`), returning PII-masked previews (`input`, `output`, `correction_text` capped at 2,048 runes alongside `input_ref`/`output_ref`), feedback signals, and online `rubric_results`. Returns `503 Service Unavailable` when ClickHouse is unconfigured.

### `GET /v2/jobs/{id}/diagnostics`

Aggregates visible job failure modes (`top_failed_rubrics` with verbatim Judge `evidence`, `top_write_failures`, `top_tool_errors` from `artifacts/*`, and `sample_failure_artifacts`). Propagates `403 Forbidden` if `{id}` is sealed.

### `POST /v2/datasets/draft-rubrics`

Drafts structured `[]protocol.RubricItem` (`essential`/`important`/`pitfall`/`veto`) via `inference-proxy` (`X-EvoHelix-Lane: eval`) and validates each draft with `protocol.ScoreRubric`.

### `GET /v2/triage`, `POST /v2/triage`, `POST /v2/triage/{id}/decision`

Manages the MinIO-backed HITL triage queue (`benchmark/triage/*.json`). Supports filtering via `?status=pending|approved|rejected` and recording approval/rejection decisions with curated `oracle` definitions.

### `POST /v2/experiments`, `PATCH /v2/experiments/{id}`, `GET /v2/experiments`, `GET /v2/experiments/{id}`, `GET /v2/experiments/pareto`

MinIO-backed Experiment Causal Ledger (`benchmark/experiments/*.json`, `409 Conflict` on duplicate `experiment_id` on `POST`, `PATCH /v2/experiments/{id}` updates `status` in `recorded|promoted|rejected_gate|rejected_overfit|rejected_safety` and optional `release_id`) and deterministic 4-dimensional non-dominated frontier query (`GET /v2/experiments/pareto?dataset_version=<v>`, maximizing `pass_rate` & `pass_pow_k`, minimizing `cost_micros` & `p99_latency_ms`, excluding `safety_vetos > 0` or `status` in `rejected_safety`/`rejected_gate`/`rejected_overfit`).

### `GET /metrics`

Exposes online semantic evaluator additive Counters (`evohelix_online_eval_samples_total`, `evohelix_online_eval_score_sum`, `evohelix_online_eval_failures_total`, `evohelix_online_eval_vetos_total`).

---

## 5.5 Console Gateway (`cmd/console` — `:8095`)

Stateless reverse-proxy and SPA host serving the live `web/` Control Plane Console (`CONSOLE_STATIC_DIR`), configured with optional constant-time Bearer token auth (`CONSOLE_API_TOKEN`) and read-only mode (`CONSOLE_READ_ONLY=true`). Compile-time AST checks forbid importing any internal business package, PostgreSQL, or etcd.

- **`GET /api/console/status`**: Concurrently probes `/readyz` (`/-/ready` for Prometheus) across all 7 configured upstream services (`1s` timeout) and returns `{"status":"ok"|"degraded","read_only":false,"auth_required":false,"grafana_url":"...","services":{...}}`.
- **Allowlisted Same-Origin Proxies**:
  - `/api/scheduler/v2/{datasets*,configs*,jobs*}` → `scheduler`
  - `/api/release/{route,releases*}` → `release-controller` (explicitly blocks `/gateway-seconds` and `/v2/sealed-datasets/*`)
  - `/api/benchmark/v2/*` → `benchmark-service`
  - `/api/gateway/v1/{agent,feedback}` → `gateway` (SSE flush-enabled `FlushInterval: -1`)
  - `/api/replay/{v2/executions/*,recordings/{id}/seal}` → `replay-proxy`
  - `/api/inference/internal/executions/*` → `inference-proxy`
  - `/api/prom/api/v1/{query,query_range,targets}` → `prometheus` (read-only)

---

## 6. Testbed Protocol Doubles (`cmd/testbed` — `mock-llm`, `demo-tools`, `mock-agent`, `mock-optimizer`)

Unified fake runner backed by `test/fakes/{mockllm,demotools,mockagent,mockoptimizer}` (`testbed mock-llm | demo-tools | mock-agent | mock-optimizer`).

### `mock-agent` (`:8082`)

- **`POST /v1/invoke`**: Minimal Go `TargetAgent` SPI test double (see [Double-SPI Integration Reference](./spi.md)). Executes `req.Tools` against `req.Endpoints.ToolProxyURL` and calls `req.Endpoints.LLMBaseURL` while forwarding `req.InjectHeaders`.
- **`POST /v1/agent`**: Minimal online edge test double backing local `gateway` (`UPSTREAM_URL`) smoke & benchmark runs—forwards `tools` through `replay-proxy` (when `X-Replay-Mode` is set) or `demo-tools`, emits `X-Tool-Calls` / `X-Tool-Errors` headers, and streams JSON or SSE chunks from `mock-llm`.

### `mock-optimizer` (`:8091`)

- **`POST /v1/optimize`**: Minimal Go `RSIOptimizer` SPI test double accepting `protocol.OptimizeTriggerRequest` and returning `{"accepted": true, "run_id": "..."}`.

### `mock-llm`

- **`POST /v1/chat/completions`**: OpenAI-compatible chat completions endpoint (both JSON and `stream: true` 3-chunk SSE) guarded by an in-memory continuous dual RPM/TPM token bucket. Special system prompt prefix:
  - `EVOHELIX_JUDGE:` returns `{"score":1}` when `output` (or legacy `answer`) contains `expected`, else `{"score":0}`.
  - Status codes: `200 OK`, `400 Bad Request` (`max_tokens` outside `0..4096` or empty messages), `404 Not Found` (unregistered model), `429 Too Many Requests` (with `Retry-After` header).
- **`POST /v1/embeddings`**: Deterministic 64-dimensional unit-vector embeddings via character 3-gram feature hashing (`1..128` inputs per batch, dual RPM/TPM quota enforced) for reproducible local and CI semantic clustering tests.
- **`GET /metrics`**: Exposes `evohelix_mock_requests_total`, `evohelix_mock_429_total`, `evohelix_mock_completed_total`, and `evohelix_mock_actual_tokens_total`.

### `demo-tools`

- **`POST /tools/{name}`** (`name` in `read`, `write`, `poll`): Countable mock tool backend accepting `{"id": "...", "delay_ms": 0, "fail": false, "size": 0}`. Returns `200 OK` `{"id": "...", "status": "complete"|"processing", "data": "..."}` (first `poll` call per `id` returns `"processing"`, subsequent calls return `"complete"`), or `503 Service Unavailable` when `fail: true`.
- **`GET /counts`**: Returns JSON map of total live invocations per tool name (e.g., `{"read": 10, "write": 0}`).
