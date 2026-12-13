# HTTP API Reference

This reference documents every HTTP endpoint exposed by EvoHelix services, verified directly against `cmd/` and `internal/`.

## Default Ports Overview

| Service | Container Port | Host Port (Default) | Host Port (`deploy/compose.windows.yml`) |
| :--- | :---: | :---: | :---: |
| `gateway` | `8080` | `8080` | `28080` |
| `gateway-b` | `8080` | `8089` | `28089` |
| `scheduler` | `8081` | `8081` | `28081` |
| `mock-agent` (`testbed`) | `8082` | `8082` | `28082` |
| `demo-tools` (`testbed`) | `8083` | `8083` | `28083` |
| `replay-proxy` | `8084` | `8084` | `28084` |
| `evolution-worker` | `8086` | `8086` | `28086` |
| `model-consumer` | `8087` | `8087` | `28087` |
| `release-controller` | `8088` | `8088` | `28088` |
| `mock-llm` (`testbed`) | `8080` | `18080` | `18080` |

All HTTP servers are wrapped with OpenTelemetry (`otelhttp`), accept/propagate W3C `traceparent` headers, enforce default `4 MiB` JSON body limits (`413 Request Entity Too Large`; `32 MiB` on bulk `PUT /datasets/{version}`), and expose built-in Kubernetes probes:
- **`GET /healthz`**: `200 OK` `{"status":"ok"}` while the process is alive.
- **`GET /readyz`**: `200 OK` when ready (gateway remains `200 OK` while serving from its local `STABLE_SNAPSHOT` fallback), or `503 Service Unavailable` (`{"status":"draining"}` immediately on `SIGTERM` / `{"status":"not_ready","error":"..."}` on dependency failure).

Standard error responses use JSON `{"error": "<message>"}` or plain-text HTTP error messages.

---

## 1. Gateway (`cmd/gateway` — `:8080`)

### `POST /v1/agent`

Executes an online Agent turn with optional tool calls, session-sticky canary routing, SSE streaming pass-through, and non-blocking trace capture.

- **Query Parameters:**
  - `transport=queue` *(optional)* — Routes the model call through Kafka (`llm.req.online`) + Redis Pub/Sub wakeup instead of direct HTTP pass-through. Requires `stream: false` and `QUEUE_TRANSPORT_ENABLED=true`.
- **Optional Request Headers:**
  - `traceparent` — W3C trace context propagated end-to-end.
  - `X-Replay-Mode` — When non-empty (`record` or `replay`), routes tool calls to `REPLAY_PROXY_URL` instead of `TOOL_BASE_URL`.
  - `X-Recording-Set` — Recording set identifier forwarded to `replay-proxy` and stored on trace events.
  - `X-Case-ID` — Case identifier for recording/replay (defaults to active `trace_id`).
  - `X-Execution-ID` — Optional execution correlation ID.
- **Request Body (`application/json`):**

```json
{
  "session_id": "sess-123",
  "input": "Check order #42",
  "stream": true,
  "model": "gpt4o",
  "max_tokens": 128,
  "tools": [
    {"name": "read", "args": {"id": "order-42"}}
  ],
  "history": [
    {"role": "user", "content": "Hi"},
    {"role": "assistant", "content": "Hello!"}
  ]
}
```

`session_id` and `input` are required (`400 Bad Request` if missing). `model` defaults to the active route config's model (fallback `gpt4o`).

- **Response Headers:**
  - `X-Config-Version` — Resolved config version (`stable` or candidate).
  - `X-Release-ID` — Active canary release ID (empty when no rollout is active).
  - `X-Cohort` — `control` or `candidate`.
  - `X-Stage` — Active canary percentage (`0`, `5`, `25`, `50`, `100`).
  - `X-Route-Revision` — etcd `ModRevision` of the active route snapshot (when `ROUTING_ENABLED=true`).
- **Response Body:**
  - Direct mode (`stream: true`): `text/event-stream` OpenAI-compatible SSE chunks terminating with `data: [DONE]`.
  - Direct mode (`stream: false`): Upstream OpenAI-compatible JSON completion.
  - Queue mode (`?transport=queue`): `200 OK` JSON `{"Model": "...", "Content": "...", "Usage": {"PromptTokens": 0, "CompletionTokens": 0, "TotalTokens": 0}}`.
- **Status Codes:** `200 OK`, `400 Bad Request`, `429 Too Many Requests` (propagated from upstream), `502 Bad Gateway`.

### `POST /v1/feedback`

Records explicit negative user feedback (`thumbs_down`), incrementing `evohelix_gateway_feedback_total` and emitting a high-priority trace event (`100%` retained by tail sampling).

- **Request Body (`application/json`):**

```json
{
  "trace_id": "c3193c59...",
  "session_id": "sess-123",
  "release_id": "rel-1",
  "config_version": "v2",
  "cohort": "candidate",
  "stage": 5
}
```

`trace_id` is required (`400 Bad Request` if blank).

- **Status Codes:** `202 Accepted`, `400 Bad Request`.

### `GET /metrics`

Exposes Prometheus metrics for gateway traffic, Go runtime/GC stats (`runtime/metrics`), trace collector/WAL, and etcd router watch health.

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
- **Status Codes:** Upstream/recorded status on success; `400 Bad Request`, `404 Not Found` (unknown tool or unsealed set), `409 Conflict` (recording into an already-sealed set), `502 Bad Gateway`, `504 Gateway Timeout`.

### `POST /recordings/{set}/seal`

Acquires an exclusive PostgreSQL transaction advisory lock on `{set}`, sorts all `draft/` entries per case, writes immutable per-case indexes, and publishes `recordings/<b64(set)>/index` via S3 `If-None-Match: *`.

- **Status Codes:** `204 No Content`, `409 Conflict` (already sealed), `502 Bad Gateway`.

### `GET /v2/executions/{id}/writes`

Returns the ordered JSON array of `protocol.WriteIntent` records captured during replay mode for execution `{id}` (both `L1`-matched replay writes and `mock_write` intercepts; returns `[]` when none exist; bounded FIFO retention up to `4,096` execution IDs).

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

- **Status Codes:** `200 OK`.

### `GET /metrics`

---

## 3. Scheduler (`cmd/scheduler` — `:8081`)

### `PUT /datasets/{version}`

Creates an immutable evaluation dataset object at `datasets/{version}.json` in MinIO (`If-None-Match: *`).

- **Request Body (`application/json`):**

```json
{
  "judge_version": "judge-v1",
  "cases": [
    {
      "case_id": "case-1",
      "source_trace_id": "trace-abc",
      "input": "Check order #42",
      "input_ref": "",
      "recording_set_id": "demo-set-1",
      "tools": [{"name": "read", "args": {"id": "order-42"}}],
      "oracle": {
        "pattern": "order",
        "schema": null,
        "rubric": "",
        "expected": "",
        "model": "",
        "threshold": 1.0
      },
      "code": {
        "files": {"test_ok.py": "assert 1 + 1 == 2"},
        "command": ["python", "test_ok.py"],
        "timeout_seconds": 10
      }
    }
  ]
}
```

**Validation Rules (`ValidateDataset`):**
- At least 1 case; `case_id` must be non-empty and unique.
- Each case requires `input` or `input_ref`.
- Cases with `tools` require `recording_set_id`.
- Each case requires at least one oracle (`pattern`, `schema`, `rubric`, `expected`) or a `code` block.
- When `rubric` is set, `threshold` (default `1.0`) must be within `[0, 1]`.

- **Status Codes:** `200 OK` (returns dataset JSON), `400 Bad Request`, `409 Conflict` (version already exists).

### `GET /datasets/{version}` & `GET /datasets/{version}/summary`

- `GET /datasets/{version}` returns the full stored `protocol.Dataset` JSON.
- `GET /datasets/{version}/summary` returns lightweight `protocol.DatasetSummary` (`version`, `case_count`, `case_ids`, `uses_tools`, `judge_version`) consumed by `release-controller` over HTTP without MinIO access.

### `PUT /configs/{version}` & `GET /configs/{version}`

Creates or fetches an immutable agent-agnostic `protocol.ConfigEnvelope` at `/evohelix/config/versions/{version}` in etcd (idempotent if identical JSON already exists; `400 Bad Request` if version exists with different content or invalid JSON payload).

- **Request Body (`application/json`):**

```json
{
  "model": "gpt4o",
  "payload": {
    "system": "Answer concisely using verified tool output.",
    "few_shot": [
      {"role": "user", "content": "Example input"},
      {"role": "assistant", "content": "Example answer"}
    ]
  },
  "meta": {"owner": "agentops"}
}
```

- **Status Codes:** `200 OK`, `400 Bad Request`, `404 Not Found` (`GET`).

### `POST /jobs`

Submits a standalone evaluation job (`status: "PENDING"`), which the scheduler leader expands into `eval_tasks`.

- **Request Body:** `{"dataset_version": "ds-1", "config_version": "v2"}`
- **Response (`200 OK`):** `{"job_id": "<uuid>"}`
- **Status Codes:** `200 OK`, `400 Bad Request`, `404 Not Found` (dataset missing).

### `GET /jobs/{id}`

Returns the `eval_jobs` record enriched with `progress` (counts by task status) and `results` (per-case `eval_results` plus optional `code_result` JSON from the sandbox step).

- **Status Codes:** `200 OK`, `404 Not Found`.

### `GET /metrics`

Exposes scheduler fencing/reclaim counters (`evohelix_scheduler_*`) and, when `SANDBOX_ENABLED=true`, sandbox warm-pool gauges/histograms (`evohelix_sandbox_*`).

---

## 4. Release Controller (`cmd/release-controller` — `:8088`)

Pure Infra release control plane (PostgreSQL + etcd + Prometheus + Scheduler HTTP summary client; zero ClickHouse or LLM dependencies).

### `GET /releases`

Looks up whether a release already exists for `(dataset_version, parent_version, config_version)` query parameters so `evolution-worker` never queries PostgreSQL directly.

- **Response (`200 OK`):** `{"exists": true, "release_id": "<uuid>"}` (or `{"exists": false, "release_id": ""}`).

### `POST /releases`

Validates that `parent_version` and `config_version` share the same `model`, then atomically creates paired baseline & candidate evaluation jobs alongside a `GATE_PENDING` release record.

- **Request Body (`application/json`):**

```json
{
  "dataset_version": "ds-1",
  "parent_version": "stable",
  "config_version": "v2",
  "primary_metric": "pass_rate",
  "options": {
    "observe_seconds": 60,
    "min_samples": 200,
    "error_tolerance": 0.01,
    "latency_tolerance": 0.10,
    "consecutive": 2,
    "manual_at": 25
  }
}
```

- `primary_metric`: One of `pass_rate` (default), `tool_error_rate`, `avg_agent_tokens`, `p99_latency_ms`.
- `options`: Optional; omitted fields use `Defaults()` (`observe_seconds=60`, `min_samples=200`, `error_tolerance=0.01`, `latency_tolerance=0.10`, `consecutive=2`, `manual_at=0`).
- **Response (`200 OK`):** `{"release_id": "<uuid>"}`

### `GET /releases/{id}`

Returns the full `config_releases` row (including `status`, `canary_ratio`, `gate_result`, `slow_hits`, `rollback_reason`) plus ordered `history` entries from `release_history`.

### `POST /releases/{id}/promote`

Manually approves promotion past a stage guarded by `options.manual_at` (e.g., approving promotion from `5%` to `25%` when `manual_at: 25`).

- **Request Body:** `{"expected_stage": 5}`
- **Response (`200 OK`):** `{"received": true}`

### `POST /gateway-seconds`

Internal fast-path ingestion endpoint called every second by each gateway's `ReportLoop`.

- **Request Body (`gateway.Report`):**

```json
{
  "instance": "gateway",
  "incarnation": "<uuid>",
  "revision": 42,
  "rows": [
    {
      "release_id": "rel-1",
      "config_version": "v2",
      "cohort": "candidate",
      "stage": 5,
      "unix": 1764321000,
      "completed": 120,
      "failed": 2
    }
  ]
}
```

- **Response (`200 OK`):** `true`

---

## 5. Evolution Worker (`cmd/evolution-worker` — `:8086`)

Independent pluggable RSI service connecting to ClickHouse, MinIO, and the LLM API, submitting datasets, candidate configs, and releases strictly over HTTP to `scheduler` and `release-controller`.

### `POST /evolution/generate`

Mines ClickHouse badcases over `window_seconds`, redacts PII/secrets, deterministically splits ~20% examples / ~80% regression cases, generates a new versioned config via `few_shot` or `llm_diff`, writes the dataset & config, and optionally submits a canary release.

- **Request Body (`evolution.Plan`):**

```json
{
  "window_seconds": 3600,
  "parent_version": "stable",
  "dataset_version": "ds-evo-1",
  "candidate_version": "v2-evo",
  "judge_version": "judge-v1",
  "primary_metric": "pass_rate",
  "strategy": "few_shot",
  "submit_release": true,
  "annotations": {
    "<source_trace_id>": {
      "case_id": "case-1",
      "oracle": {"expected": "verified order status"},
      "example_answer": "Order #42 is complete."
    }
  }
}
```

- `strategy`: `"few_shot"` (default) or `"llm_diff"`.
- **Status Codes:** `200 OK` (returns `evolution.Report`), `400 Bad Request`, `422 Unprocessable Entity` (returns `{"error": "...", "report": {...}}`).

### `GET /evolution/leads`

Returns the latest periodically mined badcase leads snapshot stored in MinIO at `evolution/leads/latest.json`.

- **Status Codes:** `200 OK`, `404 Not Found` (no leads generated yet), `502 Bad Gateway`.

### `GET /metrics`

Exposes `evohelix_canary_ratio{release,stable,candidate}` in Prometheus text exposition format.

---

## 6. Testbed Fakes (`cmd/testbed` — `mock-llm`, `demo-tools`, `mock-agent`)

Unified fake runner backed by `test/fakes/{mockllm,demotools,mockagent}` (`testbed mock-llm`, `testbed demo-tools`, `testbed mock-agent`).

### `mock-agent` (`:8082`)

- **`POST /v1/agent`**: Testbed Target Agent downstream of `gateway`. Decodes `X-Config-Payload` / `X-Config-Model`, executes optional `tools` against `TOOL_BASE_URL` or `REPLAY_PROXY_URL`, streams completion from `mock-llm`, and emits `X-Tool-Calls`, `X-Tool-Errors`, `X-Tool-Records` headers for gateway telemetry.

### `mock-llm`

- **`POST /v1/chat/completions`**: OpenAI-compatible chat completions endpoint (both JSON and `stream: true` 3-chunk SSE) guarded by an in-memory continuous dual RPM/TPM token bucket. Special system prompt prefixes:
  - `EVOHELIX_JUDGE:` returns `{"score":1}` when `answer` contains `expected`, else `{"score":0}`.
  - `EVOHELIX_EVOLVE:` returns a deterministic improved system prompt for `llm_diff` testing.
  - Status codes: `200 OK`, `400 Bad Request` (`max_tokens` outside `0..4096` or empty messages), `404 Not Found` (unregistered model), `429 Too Many Requests` (with `Retry-After` header).
- **`GET /metrics`**: Exposes `evohelix_mock_requests_total`, `evohelix_mock_429_total`, `evohelix_mock_completed_total`, and `evohelix_mock_actual_tokens_total`.

### `demo-tools`

- **`POST /tools/{name}`** (`name` in `read`, `write`, `poll`): Countable mock tool backend accepting `{"id": "...", "delay_ms": 0, "fail": false, "size": 0}`. Returns `200 OK` `{"id": "...", "status": "complete"|"processing", "data": "..."}` (first `poll` call per `id` returns `"processing"`, subsequent calls return `"complete"`), or `503 Service Unavailable` when `fail: true`.
- **`GET /counts`**: Returns JSON map of total live invocations per tool name (e.g., `{"read": 10, "write": 0}`).
