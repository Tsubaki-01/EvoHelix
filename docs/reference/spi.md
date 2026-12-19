# Double-SPI Integration Reference (`TargetAgent` & `RSIOptimizer`)

EvoHelix operates as a **pure evaluation, deterministic replay, telemetry, diagnostics, and release-governance platform**. It contains **zero built-in agent loops** and **zero built-in prompt mutation, search, or rule-decay algorithms**.

External agents and external optimization engines integrate over two stable HTTP Service Provider Interfaces (SPIs) defined in `internal/protocol/runner.go` and `internal/protocol/benchmark.go`:

1. **`TargetAgent` SPI (`POST /v1/invoke`)** — Pluggable agent execution contract invoked by `cmd/worker` (`internal/runner.HTTPRunner`).
2. **`RSIOptimizer` SPI (`POST /v1/optimize` + platform HTTP callbacks)** — Pluggable recursive self-improvement trigger and control loop orchestrated by `cmd/benchmark-service`, `cmd/scheduler`, and `cmd/release-controller`.

---

## 1. Unified Attempt-Scoped `execution_id`

Every evaluation attempt generates a single attempt-scoped identifier:

```text
execution_id = "<task_id>/<attempt_id>"
```

EvoHelix propagates this exact `execution_id` across all four runtime boundaries:
- `TargetAgent` SPI request body (`execution_id`) and `inject_headers`
- `cmd/inference-proxy` (`X-EvoHelix-Execution-ID`) for authoritative Redis token and micro-dollar metering (`GET /internal/executions/{id}/usage`) and `429` budget enforcement
- `cmd/replay-proxy` (`X-Execution-ID`) for execution-local `SessionOverlay` read-after-write state and `WriteAudit` (`GET /v2/executions/{id}/writes`)
- `internal/sandbox` (`SandboxExecSpec.ExecutionID`) for single-use K8s verification pods

Because retries increment `attempt_id`, every retry automatically receives a fresh `execution_id` with zero cross-attempt contamination.

---

## 2. `TargetAgent` SPI (`POST /v1/invoke`)

Any external agent framework (e.g., `mini-swe-agent`, LangGraph, OpenAI Agents SDK, CrewAI, or a custom runtime in Python/Go/TypeScript) can be evaluated by exposing a single HTTP endpoint: `POST <TARGET_AGENT_URL>/v1/invoke`.

### 2.1 Request Schema (`protocol.InvokeRequest`)

```json
{
  "execution_id": "task-8c1e/2",
  "job_id": "job-4a92",
  "case_id": "order-refund-01",
  "trial_idx": 0,
  "mode": "full",
  "input": "Check order #42 and issue a refund if it was canceled.",
  "input_ref": "",
  "prefix_history": [],
  "tools": [
    {"name": "read", "args": {"id": "order-42"}}
  ],
  "workspace": {
    "files": {"app.py": "def solve(): return 1\n"},
    "protected_paths": ["tests/"],
    "profile": "python"
  },
  "config_version": "candidate-v3",
  "config_model": "gpt4o",
  "config_payload": {
    "system": "Verify order state before issuing any write action.",
    "max_tokens": 512,
    "temperature": 0.0
  },
  "endpoints": {
    "llm_base_url": "http://inference-proxy:8089",
    "tool_proxy_url": "http://replay-proxy:8084",
    "sandbox_exec_url": "http://10.42.0.18:8092/v2/sandbox/sessions/task-8c1e%2F2/exec"
  },
  "inject_headers": {
    "X-EvoHelix-Lane": "eval",
    "X-EvoHelix-Execution-ID": "task-8c1e/2",
    "X-EvoHelix-Session-ID": "task-8c1e/2",
    "X-EvoHelix-Max-Cost-Micros": "50000",
    "X-EvoHelix-Sandbox-Token": "<one-time-256-bit-hex-token>",
    "X-Replay-Mode": "replay",
    "X-Recording-Set": "orders-set-v1",
    "X-Case-ID": "order-refund-01",
    "X-Source-Trace": "0123456789abcdef0123456789abcdef",
    "X-Execution-ID": "task-8c1e/2"
  },
  "budget": {
    "timeout_seconds": 300,
    "max_turns": 12,
    "max_cost_micros": 50000
  }
}
```

#### Key Fields & Agent Responsibilities

| Field | Contract |
| :--- | :--- |
| `mode` | `"full"` (fresh task execution) or `"prefix_fork"` (continue from `prefix_history` checkpoint to evaluate counterfactual forks). |
| `endpoints.llm_base_url` | OpenAI-compatible base URL (`<llm_base_url>/v1/chat/completions`) hosted by `cmd/inference-proxy`. Agents **must** send all LLM calls here with `inject_headers` attached so EvoHelix meters authoritative token/cost usage and enforces `9:1` fair scheduling. |
| `endpoints.tool_proxy_url` | Deterministic replay proxy base URL (`<tool_proxy_url>/tools/{name}`). Agents **must** forward `inject_headers` (and 0-based `X-Occurrence` per `(tool, canonical_args)` if repeating identical tool calls) so L1/L2/L3 replay, Redis-backed `SessionOverlay`, and `WriteAudit` remain active across replicas. |
| `endpoints.sandbox_exec_url` | Present when `CodeSpec.Interactive == true`. Worker-hosted exploration session endpoint (`POST /v2/sandbox/sessions/{escaped_execution_id}/exec`) authenticated by `X-EvoHelix-Sandbox-Token`. Runs commands inside a persistent `/tmp/workspace` Exploration Pod (`Files` only, zero `OverlayFiles`, `egress: []`). On completion or lease cancellation, `worker` safely exports modified and deleted files (no symlink traversal, `<= 500` files / `<= 8 MiB`) into `artifacts.patch_files`, `artifacts.deleted_files`, and `git_diff`, destroys the Exploration Pod, and grades patches in a brand-new Verification Pod with `deleted_files` applied, `ProtectedPaths` stripped, and read-only `OverlayFiles` (`0444`). |
| `config_payload` | Opaque JSON envelope stored in etcd (`ConfigEnvelope.Payload`). EvoHelix never parses prompt templates or agent-internal hyperparameters. |
| `workspace` | Present for coding tasks. `protected_paths` signals files/directories (e.g., `tests/`) that the verification sandbox will strip from agent patches and replace with read-only `overlay_files`. |
| `budget` | Soft/hard limits. `cmd/worker` enforces `timeout_seconds` on the HTTP context and renews its PostgreSQL lease every `10s`; if lease Fencing CAS is lost, `cmd/worker` immediately cancels the HTTP request. `cmd/inference-proxy` returns HTTP `429` (`code: "budget_exceeded"`) once accumulated `cost_micros >= max_cost_micros`. |

### 2.2 Response Schema (`protocol.InvokeResponse`)

```json
{
  "status": "ok",
  "output": "Order #42 was canceled; refund issued.",
  "error": "",
  "tool_calls": 2,
  "tool_errors": 0,
  "sources": {"L1": 1, "mock_write": 1},
  "loop_detected": false,
  "artifacts": {
    "messages": [
      {"role": "system", "content": "Verify order state before issuing any write action."},
      {"role": "user", "content": "Check order #42 and issue a refund if it was canceled."},
      {"role": "assistant", "content": "Order #42 was canceled; refund issued."}
    ],
    "deleted_files": [],
    "patch_files": {
      "app.py": "def solve(): return 42\n"
    },
    "git_diff": "",
    "steps": [
      {"kind": "tool", "tool": "read", "status": 200, "replay_source": "L1", "duration_ms": 4},
      {"kind": "tool", "tool": "write", "status": 200, "replay_source": "mock_write", "duration_ms": 2}
    ]
  }
}
```

| Field | Semantics |
| :--- | :--- |
| `status` *(required)* | `"ok"`, `"error"`, `"timeout"`, or `"budget_exceeded"`. Non-`"ok"` responses skip sandbox/judge steps, still collect authoritative metered usage from `inference-proxy`, and record `execution_error`. |
| `artifacts` | Full agent trajectory (`messages`, `steps`, `deleted_files`, `patch_files`, `git_diff`). Passed to the heterogeneous Judge when a rubric is configured; archived to MinIO `artifacts/<job_id>/<case_id>/trial-<idx>.json` **only for visible jobs** (`is_sealed=false`). Sealed jobs skip artifact upload completely. |

---

## 3. `RSIOptimizer` SPI (`POST /v1/optimize` + Platform Callbacks)

Any external optimization strategy (e.g., GEPA, DSPy, TextGrad, tree search, or human-in-the-loop prompt pipelines) integrates by exposing `POST <OPTIMIZER_URL>/v1/optimize` and calling back EvoHelix's HTTP APIs.

### 3.1 Platform Webhook Trigger (`protocol.OptimizeTriggerRequest`)

Sent by `cmd/benchmark-service` when periodic or manual badcase mining meets `BENCHMARK_MIN_TRIGGER_COUNT` (or `trigger_optimizer: true`):

```json
{
  "trigger_id": "trig-7b41",
  "reason": "badcase_threshold",
  "parent_version": "stable",
  "visible_dataset_version": "golden-20261214",
  "sealed_dataset_ref": "sealed-v1",
  "cluster_summary": [
    {
      "error_type": "semantic_fail",
      "tool_name": "write",
      "signal_type": "user_correction",
      "count": 14,
      "sample_traces": ["trace-1", "trace-2"],
      "representative_input": "Refund order for [email]"
    }
  ],
  "platform_endpoints": {
    "scheduler_url": "http://scheduler:8081",
    "benchmark_url": "http://benchmark-service:8086",
    "release_url": "http://release-controller:8088"
  },
  "triggered_at": "2026-12-14T02:00:00Z"
}
```

Expected response (`200 OK`, `protocol.OptimizeTriggerResponse`):

```json
{
  "accepted": true,
  "run_id": "opt-run-991",
  "message": "queued optimization batch"
}
```

### 3.2 Standard Optimizer Callback Loop

An external optimizer interacts strictly with public/visible HTTP APIs:

1. **Inspect Visible Diagnostics, Calibration & Triage (`benchmark-service`)**
   - `GET /v2/jobs/{id}/diagnostics` — Aggregated failed Rubric items (with verbatim Judge `evidence` quotes), Write-Intent failures, tool errors, and visible `artifacts/*` references.
   - `POST /v2/judge/calibrate` & `GET /v2/judge/calibrations/{version}` — Run or inspect immutable Judge calibration reports (confusion matrix, Cohen's $\kappa$, `veto_fnr`, `length_bias_rate`).
   - `GET /v2/triage?status=approved` — Human-approved badcase leads and curated oracles.
   - `POST /v2/datasets/draft-rubrics` — Optional LLM-assisted structured Rubric drafting for new visible datasets.
2. **Publish Candidate Config & Run Visible Micro-Evals (`scheduler`)**
   - `PUT /v2/configs/{version}` — Store immutable `ConfigEnvelope` (supports cross-model candidates).
   - `POST /v2/jobs` — Submit visible multi-trial (`trials_per_case`), `prefix_fork`, or Funnel `early_abort` evaluation jobs.
   - `POST /v2/jobs/ab-compare` & `GET /v2/jobs/compare?a=<idA>&b=<idB>` — Stateless A/B micro-evaluation with paired statistical significance (`significance`: Exact McNemar or Paired Cluster Bootstrap `p_value` and 95% CI).
3. **Record Causal Lineage & Query Pareto Frontier (`benchmark-service`)**
   - `POST /v2/experiments` & `PATCH /v2/experiments/{id}` — Record causal experiment lineage (`parent_id`, `hypothesis`, `mutation_summary`, `metrics`, `status`) to MinIO `benchmark/experiments/` and update terminal `status` (`promoted`, `rejected_gate`, `rejected_overfit`, `rejected_safety`) and `release_id` after release evaluation.
   - `GET /v2/experiments/pareto?dataset_version=<v>` — Retrieve the deterministic 4-dimensional non-dominated frontier (`pass_rate`, `pass^k`, `cost_micros`, `p99_latency_ms`; safety-veto, gate-rejected, and overfit-rejected records excluded).
4. **Submit Candidate for Two-Stage Release & Sealed Gate (`release-controller`)**
   - `POST /releases` with `dataset_version`, optional `sealed_dataset_version` (referencing `sealed_dataset_ref`), `parent_version`, `config_version`, and `primary_metric`.
   - `GET /releases/{id}` — Poll status (`GATE_PENDING` → `SEALED_GATE_PENDING` → `READY_FOR_CANARY` / `GATE_REJECTED` / `REJECTED_OVERFIT` / `REJECTED_SAFETY`).

### 3.3 Anti-Cheat Isolation Guarantees

External optimizers and `benchmark-service` **cannot** access L3 sealed holdout datasets or per-case sealed results:

- Sealed datasets live exclusively under MinIO `datasets/sealed/*` (written only via internal `PUT /v2/sealed-datasets/{version}` on `release-controller`; no `GET` endpoint exists), and `EvalCase.InputRef` is strictly allowlisted to `bodies/` and `traces/` without `..` traversal so visible datasets cannot read `datasets/sealed/*`.
- Sealed evaluation jobs (`is_sealed=true`) skip MinIO `artifacts/*` uploads completely and redact `case_id` / `source_trace_id` to `"[sealed]"` in worker logs and OpenTelemetry spans.
- `scheduler` returns `403 Forbidden` on `GET /jobs/{id}`, `GET /v2/jobs/{id}`, and `GET /v2/jobs/compare` for any sealed job (`benchmark-service` propagates `403` on `/v2/jobs/{id}/diagnostics`).
- `GET /releases/{id}` strips `sealed_baseline_job_id` and `sealed_candidate_job_id` and returns only aggregate `sealed_gate_result` fields (`status`, `reason`, `visible_pass_rate`, `sealed_pass_rate`, `generalization_gap`, `sealed_pass_pow_k`, `candidate_safety_vetos`).

---

## 4. Python Adapter SDK & Reference Examples

To integrate external Python agents and optimizers without duplicating SPI plumbing, use the zero-dependency Python 3.10+ stdlib SDK under [`sdk/python/`](../../sdk/python/pyproject.toml):

- **`EvoHelixAgentServer` & `ExecutionContext` (`evohelix_sdk.agent`)**: Hosts `POST /v1/invoke` (offline `TargetAgent` SPI), optional `POST /v1/agent` (online `gateway` upstream via `ExecutionContext.from_online()` decoding base64 `X-Config-Payload` and returning `X-Tool-Calls`/`X-Tool-Errors`/`X-Tool-Records` headers via `gateway_headers()`), and `GET /healthz` with graceful `SIGTERM` handling; exposes `llm_client_kwargs()` / `chat_completions(..., response_format=...)` (mapping `429 budget_exceeded` automatically to `status: "budget_exceeded"`) and `ToolClient` with automatic 0-based canonical JSON `X-Occurrence` tracking and step/source collection.
- **`EvoHelixSandboxEnv` (`evohelix_sdk.sandbox`)**: Drop-in `execute(cmd, timeout=...)` adapter forwarding `X-EvoHelix-Sandbox-Token` and `X-Execution-ID` to `endpoints.sandbox_exec_url`.
- **`EvoHelixOptimizerServer` & `PlatformClient` (`evohelix_sdk.optimizer`)**: Hosts `POST /v1/optimize` and wraps scheduler, benchmark (diagnostics, calibration, mining, experiments, `update_experiment_status`, Pareto), release (`get_route`, `create_release`, `promote_release`), and async polling helpers (`wait_job`, `wait_release`).

Runnable standalone reference implementations live outside the Go core binaries under:
- [`examples/mini-swe-adapter/adapter.py`](../../examples/mini-swe-adapter/adapter.py) — Multi-turn OpenAI tool-calling ReAct agent bridging `replay-proxy` tools and interactive `run_shell` sandbox execution onto both `POST /v1/invoke` and online `POST /v1/agent`.
- [`examples/reflective-optimizer/optimizer.py`](../../examples/reflective-optimizer/optimizer.py) — LLM-reflective optimizer (`OPTIMIZER_LLM_URL`, JSON mode) that checks Judge calibration, runs and awaits async `ab-compare` jobs, rejects safety-veto or non-improving candidates locally, submits two-stage sealed releases, and optionally syncs terminal experiment status via `PATCH /v2/experiments/{id}`.
- [`deploy/agent.example.yml`](../../deploy/agent.example.yml) & [`examples/Dockerfile`](../../examples/Dockerfile) — Mock-free Compose overlay launching `agent` (`:8082`) and `optimizer` (`:8091`) wired to `deploy/.env` and `deploy/config/`.

## 5. Reference Test Doubles (`cmd/testbed`)

For CI and local smoke tests, `cmd/testbed` provides minimal Go SPI protocol doubles (not production agents or optimizers):
- `testbed mock-agent` (`test/fakes/mockagent`, default `:8082`) — Minimal `TargetAgent` SPI double implementing `POST /v1/invoke`.
- `testbed mock-optimizer` (`test/fakes/mockoptimizer`, default `:8091`) — Minimal `RSIOptimizer` SPI double implementing `POST /v1/optimize`.
