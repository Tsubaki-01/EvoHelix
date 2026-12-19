# Configuration & Tuning Guide

All EvoHelix services are configured explicitly through environment variables (parsed in `internal/platform` and `internal/storage`) plus optional JSON policy/model files. There are no hidden config files—every default below is verified directly against the Go entrypoints.

---

## 1. Common Infrastructure & Logging Variables

Shared across all services that connect to infrastructure backends:

| Variable | Default | Used By | Description |
| :--- | :--- | :--- | :--- |
| `LOG_LEVEL` | `INFO` | All services | Structured JSON `slog` level on stderr (`DEBUG`, `INFO`, `WARN`/`WARNING`, `ERROR`) |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `""` *(propagation only)* | All services | Base OTLP/HTTP endpoint (e.g., `http://tempo:4318`); exports OTLP v1 JSON spans to `/v1/traces` via `BatchSpanProcessor` |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | `""` | All services | Optional explicit traces URL overriding `OTEL_EXPORTER_OTLP_ENDPOINT + /v1/traces` |
| `OTEL_EXPORTER_OTLP_HEADERS` | `""` | All services | Optional comma-separated `key=value` headers sent on OTLP trace export requests |
| `OTEL_SERVICE_NAME` | Binary basename | All services | OpenTelemetry `service.name` resource attribute |
| `SHUTDOWN_DRAIN_DELAY` | `0s` (`3s` in K8s) | HTTP services | Delay between flipping `/readyz` to `503` on `SIGTERM` and closing the HTTP listener |
| `PLATFORM_PROBE_ADDR` | `""` (`:8085` on `trace-ingester`) | Headless workers | Optional `/healthz` + `/readyz` probe listener address for processes without a main HTTP server |
| `PG_URL` | `postgres://evohelix:evohelix@localhost:15432/evohelix?sslmode=disable` | `replay-proxy`, `scheduler`, `worker`, `release-controller` | PostgreSQL connection string (`pgxpool`) |
| `REDIS_ADDR` | `localhost:6379` | `inference-proxy`, `replay-proxy`, `scheduler`, `worker`, `model-consumer` | Redis `host:port` for replay cache, Lua quotas, authoritative usage metering, and Pub/Sub wakeup |
| `ETCD_ENDPOINTS` | `localhost:2379` | `gateway`, `scheduler`, `worker`, `release-controller` | Comma-separated etcd client endpoints |
| `KAFKA_BROKERS` | `localhost:19092` | `gateway`, `inference-proxy`, `scheduler`, `worker`, `model-consumer`, `trace-ingester`, `benchmark-service` | Comma-separated Kafka seed brokers |
| `MINIO_ADDR` | `localhost:9000` | `gateway`, `replay-proxy`, `scheduler`, `worker`, `release-controller`, `benchmark-service` | MinIO / S3-compatible endpoint (`host:port`) |
| `MINIO_USER` | `evohelix` | Same as above | MinIO static access key |
| `MINIO_PASSWORD` | `evohelix-local` | Same as above | MinIO static secret key |
| `MINIO_BUCKET` | `evohelix` | Same as above | Bucket name enforcing single-writer prefixes (`traces/`, `recordings/`, `datasets/visible/`, `datasets/sealed/`, `artifacts/`, `benchmark/`) |
| `CK_URL` | `http://localhost:8123` | `trace-ingester`, `benchmark-service` | ClickHouse HTTP interface URL |
| `CK_USER` | `evohelix` | `trace-ingester`, `benchmark-service` | ClickHouse HTTP basic-auth user |
| `CK_PASSWORD` | `evohelix-local` | `trace-ingester`, `benchmark-service` | ClickHouse HTTP basic-auth password |

---

## 2. Service-Specific Environment Variables

### `cmd/gateway`

| Variable | Default | Description |
| :--- | :--- | :--- |
| `LISTEN_ADDR` | `:8080` | HTTP listen address (`/v1/agent`, `/v1/feedback`, `/metrics`) |
| `UPSTREAM_URL` | `http://localhost:8082/v1/agent` | Downstream online Agent HTTP/SSE endpoint (point to your external online Agent; Compose defaults to `http://mock-agent:8082/v1/agent` when running `--profile testbed`) |
| `DEFAULT_MODEL` | `""` *(none)* | Optional fallback `X-Config-Model` header value when neither the active etcd route nor the request specifies a model |
| `COLLECTOR_MODE` | `optimized` | Collector mode (`optimized`, `on`, or `off`; invalid values fail fast on startup; `off` disables trace capture for A/B overhead benchmarks) |
| `COLLECTOR_BUDGET_BYTES` | `268435456` (`256 MiB`) | Positive `int64` hard byte ceiling for in-memory trace capture; top `10%` is reserved for high-priority anomalies |
| `WAL_DIR` | `var/gateway-wal` | Local directory for crash-safe framed binary WAL segments (`512 MiB` max, `128 MiB` high-priority reserve) |
| `SLOW_THRESHOLD` | `1s` | Go duration above which requests are classified as high-priority anomalies (`100%` tail-sampled) |
| `ROUTING_ENABLED` | `false` (`"1"` in Compose) | Enable etcd Watch canary routing and 1-second fast-path reporting to `release-controller` |
| `STABLE_SNAPSHOT` | `var/stable.json` | Local fallback snapshot file written atomically whenever the `stable` version changes |
| `CONTROLLER_URL` | `http://localhost:8088` | `release-controller` URL for `POST /gateway-seconds` reports |
| `GATEWAY_ID` | `gateway` | Unique gateway instance identifier registered under `/evohelix/gateways/<id>` (6s etcd lease) and included in fast-path reports (also used with static `GATEWAY_INSTANCES` fallback) |
| `PPROF_ADDR` | `""` *(disabled)* | Optional separate bind address (e.g., `:6060`) serving `net/http/pprof` |

### `cmd/inference-proxy`

| Variable | Default | Description |
| :--- | :--- | :--- |
| `LISTEN_ADDR` | `:8089` | HTTP listen address (`/v1/chat/completions`, `/v1/embeddings`, `/internal/executions/{id}/usage`, `/metrics`, `/healthz`, `/readyz`) |
| `MODELS_CONFIG_FILE` | `""` *(required unless `MODELS_CONFIG` is set)* | Path to a JSON array of `model.Spec` entries (mounted at `/etc/evohelix/*.json` in Compose and K8s; see Section 3) |
| `MODELS_CONFIG` | `""` *(overrides `MODELS_CONFIG_FILE`)* | Optional inline JSON array of `model.Spec` entries taking precedence over `MODELS_CONFIG_FILE` (useful for temporary overrides and benchmark sweeps) |
| `MODEL_BASE_URL` | `""` | Optional fallback OpenAI-compatible provider base URL for `model.Spec` entries omitting `base_url` |
| `REPLY_SYNC_PARTITIONS` / `REPLY_EVAL_PARTITIONS` | `2` / `2` | Positive partition counts for `llm.reply.events` (`[0, sync)` synchronous HTTP replies, `[sync, sync+eval)` async worker Judge replies; keep Kafka topic partition count and KEDA `partitionLimitation` aligned if changed) |

### `cmd/replay-proxy`

| Variable | Default | Description |
| :--- | :--- | :--- |
| `LISTEN_ADDR` | `:8084` | HTTP listen address (`/tools/{name}`, `/recordings/{set}/seal`, `/v2/executions/{id}/writes`, `/metrics`, `/healthz`, `/readyz` with Redis ping) |
| `TOOLS_URL` | `http://localhost:8083` | Live downstream tool backend base URL (used in `record` mode and `L3_live_read` fallback) |
| `TOOL_POLICIES_FILE` | `""` *(required)* | Path to a non-empty JSON array of `ToolPolicy` definitions (fail-fast if unset, empty, or containing duplicate tool names; see Section 4) |
| `REPLAY_STATE_TTL` | `2h` | Positive Go duration TTL for shared Redis replay state (`replay:overlay:{id}` and `replay:audit:{id}`), renewed on every write |

### `cmd/scheduler`

| Variable | Default | Description |
| :--- | :--- | :--- |
| `LISTEN_ADDR` | `:8081` | HTTP listen address (`/datasets/{version}`, `/configs/{version}`, `/jobs`, `/jobs/{id}`, `/metrics`) |
| `MODELS_CONFIG_FILE` / `MODELS_CONFIG` | `""` *(required)* | Model registry JSON file or inline JSON (validates `BOOTSTRAP_CONFIG_FILE` and builds Kafka eval topic topology) |
| `BOOTSTRAP_CONFIG_FILE` | `""` *(optional)* | Path to a `protocol.ConfigEnvelope` JSON file seeded into etcd `stable` on fresh clusters via `EnsureDefault` (model must exist in the model registry) |
| `SANDBOX_ENABLED` | `false` | Enable Kubernetes `SharedInformer` Warm Pod Pool reconciler under scheduler leader |
| `SANDBOX_NAMESPACE` | `evohelix-sandboxes` | Target namespace for isolated sandbox pods |
| `SANDBOX_IMAGE` | `evohelix/sandbox:local` | Container image for sandbox pods |
| `SANDBOX_MODE` | `warm` | `warm` (pre-warmed one-shot pool) or `cold` (create-on-demand per step) |
| `SANDBOX_CAPACITY` | `4` | Desired ready + starting warm sandbox pod count per profile (`>= 0`) |
| `SANDBOX_MAX_TIMEOUT_SECONDS` | `600` | Maximum allowed per-execution sandbox timeout in seconds (`> 0`) |
| `SANDBOX_RUNTIME_CLASS` | `""` *(cluster default)* | Optional Kubernetes `RuntimeClassName` (e.g., `gvisor` or `kata`) attached to sandbox pods |
| `SANDBOX_PROFILES` | `""` *(single `"python"` profile)* | Optional JSON map of execution profile name → container image (e.g., `{"python":"evohelix/sandbox:local","node":"..."}`) |

### `cmd/worker`

| Variable | Default | Description |
| :--- | :--- | :--- |
| `WORKER_SLOTS` | `4` | Maximum concurrent task steps executed by this worker replica |
| `TARGET_AGENT_URL` | `http://localhost:8082` | External `TargetAgent` SPI endpoint (`POST <TARGET_AGENT_URL>/v1/invoke`) |
| `INFERENCE_PROXY_URL` | `http://localhost:8089` | Metered inference proxy URL injected into `TargetAgent` and queried for authoritative `ExecutionUsage` |
| `REPLAY_PROXY_URL` | `http://localhost:8084` | Replay proxy endpoint injected into `TargetAgent` and queried for `WriteAudit` assertions |
| `AGENT_STEP_TIMEOUT` | `5m` | Default timeout budget for a single `TargetAgent` SPI invocation (protected by `10s` `RenewLease` heartbeats) |
| `MODEL_STEP_TIMEOUT` | `2m` | Deadline window for an individual async Judge `WAITING_LLM` step |
| `WORKER_DRAIN_TIMEOUT` | `90s` | Maximum graceful drain wait on `SIGTERM` before canceling in-flight invocations and releasing PG leases (match K8s `terminationGracePeriodSeconds: 120`) |
| `SANDBOX_ENABLED` | `false` | Enable executing `code` assertions via the Kubernetes sandbox pool |
| `SANDBOX_NAMESPACE` / `SANDBOX_IMAGE` / `SANDBOX_MODE` / `SANDBOX_CAPACITY` / `SANDBOX_MAX_TIMEOUT_SECONDS` | Same as `scheduler` | Sandbox pool client settings (worker uses `SharedInformer` to claim warm pods) |
| `SANDBOX_SESSION_ADDR` | `:8092` | Worker HTTP listen address for interactive sandbox session execution (`POST /v2/sandbox/sessions/{id}/exec`) when `SANDBOX_ENABLED=true` |
| `SANDBOX_SESSION_ADVERTISE_URL` | `""` *(auto from `POD_IP` or `127.0.0.1`)* | Explicit base URL advertised in `InvokeEndpoints.SandboxExecURL` (for Compose/local setups) |
| `POD_IP` | `""` *(K8s Downward API `status.podIP`)* | Pod IP used to construct direct peer-to-peer `http://<POD_IP>:<port>` session URLs in Kubernetes |
| `SANDBOX_RLIMIT_AS_MB` / `SANDBOX_RLIMIT_NPROC` | `128` / `32` | Per-process virtual memory (MiB) and process-count `rlimit` enforced inside `deploy/k8s/sandbox/run.py` |
| `WORKER_METRICS_ADDR` | `""` *(disabled)* | Optional Prometheus `/metrics` listen address (e.g., `:8090` in K8s) |

### `cmd/model-consumer`

| Variable | Default | Description |
| :--- | :--- | :--- |
| `MODEL_CONSUMER_ADDR` | `:8087` | Prometheus `/metrics` HTTP listen address |
| `MODEL_TOTAL_SLOTS` | `100` | Maximum concurrent in-flight upstream HTTP calls per model pool |
| `MODEL_ONLINE_MAX_SLOTS` | `90` | Upper concurrency cap for `online` lane; `MODEL_TOTAL_SLOTS - MODEL_ONLINE_MAX_SLOTS` (`10`) is guaranteed floor for `eval` |
| `MODELS_CONFIG_FILE` / `MODELS_CONFIG` | `""` *(required)* | Model registry JSON file or inline JSON (see Section 3 below) |
| `REPLY_SYNC_PARTITIONS` / `REPLY_EVAL_PARTITIONS` | `2` / `2` | Must match `cmd/inference-proxy` and `cmd/worker` partition layout on `llm.reply.events` |

### `cmd/release-controller`

| Variable | Default | Description |
| :--- | :--- | :--- |
| `LISTEN_ADDR` | `:8088` | HTTP listen address (`/releases`, `/releases/{id}`, `/releases/{id}/promote`, `/gateway-seconds`, `/route`, `/metrics`) |
| `SCHEDULER_URL` | `http://localhost:8081` | Scheduler HTTP base URL for `GET /datasets/{version}/summary` |
| `BENCHMARK_SERVICE_URL` | `http://localhost:8086` | Benchmark service HTTP base URL for `GET /v2/judge/calibrations/{version}` |
| `REQUIRE_JUDGE_CALIBRATION` | `false` | When `true`, datasets with `uses_judge: true` require a fresh, passing, model-matched calibration report for `judge_version` at release creation (`400`) and at both visible and sealed gate evaluation (`GATE_REJECTED`, `uncalibrated_judge`) |
| `JUDGE_CALIBRATION_MAX_AGE` | `720h` | Positive Go duration maximum age allowed for Judge calibration reports |
| `GATEWAY_INSTANCES` | `gateway` | Static fallback CSV when dynamic etcd gateway discovery (`/evohelix/gateways/`) has no live entries |
| `PROMETHEUS_URL` | `http://localhost:9090` | Prometheus HTTP API base URL queried by the 30s slow-path detector |

### `cmd/benchmark-service`

| Variable | Default | Description |
| :--- | :--- | :--- |
| `LISTEN_ADDR` | `:8086` | HTTP listen address (`/v2/benchmark/mine`, `/v2/jobs/{id}/diagnostics`, `/v2/judge/calibrate`, `/v2/judge/calibrations/{version}`, `/v2/datasets/draft-rubrics`, `/v2/triage`, `/v2/experiments`, `/v2/experiments/pareto`, `/metrics`) |
| `EMBEDDING_MODEL` | `""` *(rule clustering & CRC32 fallback)* | Model ID called via `INFERENCE_PROXY_URL` `/v1/embeddings` during `Mine` for cross-window anti-leakage dedup and Greedy Centroid semantic clustering |
| `EMBEDDING_DEDUP_THRESHOLD` | `0.90` | Cosine similarity threshold in `(0, 1]` for assigning badcases to persistent near-duplicate families (`benchmark/dedup/families.json`) |
| `EMBEDDING_CLUSTER_THRESHOLD` | `0.75` | Cosine similarity threshold in `(0, EMBEDDING_DEDUP_THRESHOLD]` for Greedy Centroid semantic failure sub-clustering |
| `SCHEDULER_URL` | `http://localhost:8081` | Scheduler HTTP base URL for visible dataset upload and visible job fetches |
| `BENCHMARK_SERVICE_URL` | `http://localhost:8086` | Self URL advertised inside `RSIOptimizer` webhook `platform_endpoints` |
| `RELEASE_CONTROLLER_URL` | `http://localhost:8088` | Release controller URL advertised in `RSIOptimizer` webhooks and queried via `GET /route` by periodic mining to resolve the current `stable_version` |
| `INFERENCE_PROXY_URL` | `http://localhost:8089/v1` | Metered inference proxy URL used by Auto-Rubric drafting and online semantic evaluation (`X-EvoHelix-Lane: eval`) |
| `OPTIMIZER_URL` | `""` *(disabled)* | External `RSIOptimizer` SPI base URL (`POST <OPTIMIZER_URL>/v1/optimize`) |
| `BENCHMARK_SCAN_INTERVAL` | `5m` | Periodic badcase mining & triage enqueue interval (`> 0`) |
| `BENCHMARK_MIN_TRIGGER_COUNT` | `10` | Minimum mined badcases required to fire the `RSIOptimizer` webhook automatically |
| `PARENT_VERSION` / `SEALED_DATASET_REF` | `""` | Fallback parent config version (used only if `release-controller` `GET /route` is unavailable/empty) and opaque sealed dataset reference passed in periodic webhook triggers |
| `SLOW_THRESHOLD` | `1s` | Latency threshold (ms) used for ClickHouse slow-trace mining and online semantic health scoring |
| `ONLINE_EVAL_ENABLED` | `false` | Enable independent Kafka consumer group `evohelix-online-eval` on `prod.traces` |
| `ONLINE_EVAL_SAMPLE_RATE` | `0.05` | Deterministic steady-state / control trace sampling fraction in `[0, 1]` for online semantic evaluation |
| `ONLINE_EVAL_CANDIDATE_SAMPLE_RATE` | `0.20` | Deterministic elevated sampling fraction in `[0, 1]` applied when `ev.Cohort == "candidate"` (`max(sample_rate, candidate_sample_rate)`) so low-ratio canaries clear `semantic_min_samples` (`20`) without raising steady-state LLM Judge cost |
| `ONLINE_EVAL_JUDGE_MODEL` | `""` | Judge model ID for optional domain static Rubric evaluation on sampled online traces (**required** when `ONLINE_EVAL_RUBRIC_FILE` is set) |
| `ONLINE_EVAL_RUBRIC_FILE` | `""` *(deterministic health only)* | Optional JSON array file of `protocol.RubricItem` evaluated on sampled online traces |

### `cmd/testbed` (`mock-llm`, `demo-tools`, `mock-agent`, `mock-optimizer`)

| Variable | Default | Mode | Description |
| :--- | :--- | :--- | :--- |
| `TESTBED_MODE` | *(CLI arg 1)* | All | Subcommand fallback (`mock-llm`, `demo-tools`, `mock-agent`, `mock-optimizer`) |
| `MOCK_ADDR` | `:8080` | `mock-llm` | HTTP listen address (`/v1/chat/completions`, `/v1/embeddings`, `/metrics`) |
| `MOCK_LOG_MESSAGES` | `false` | `mock-llm` | Log full request message arrays for debugging |
| `MODELS_CONFIG_FILE` / `MODELS_CONFIG` | `""` *(required)* | `mock-llm` | Model registry JSON specifying RPM/TPM quotas and optional `"first_delay"` / `"chunk_delay"` mock timings |
| `LISTEN_ADDR` | `:8083` / `:8082` / `:8091` | `demo-tools` / `mock-agent` / `mock-optimizer` | HTTP listen address for testbed protocol doubles |
| `MODEL_BASE_URL` / `TOOL_BASE_URL` / `REPLAY_PROXY_URL` | `http://localhost:18080/v1` / `:8083` / `:8084` | `mock-agent` | Default downstream endpoints when omitted in `InvokeRequest.Endpoints` |

---

## 3. External Config Files & Real LLM Providers (`deploy/config/`, `MODELS_CONFIG_FILE`)

Core Go services contain **zero hardcoded mock models, tool policies, or bootstrap prompts**. Every runtime config lives in independent JSON files under [`deploy/config/`](../../deploy/config/) (mounted read-only at `/etc/evohelix` in Docker Compose and via `ConfigMap/evohelix-config` in Kubernetes):

| File | Purpose |
| :--- | :--- |
| `deploy/config/models.local.json` / `models.example.json` | Local testbed vs. real LLM provider specs (`MODELS_CONFIG_FILE`) |
| `deploy/config/tools.local.json` / `tools.example.json` | Replay proxy tool policies (`TOOL_POLICIES_FILE`) |
| `deploy/config/bootstrap-agent.local.json` / `bootstrap-agent.example.json` | Optional fresh-cluster etcd `stable` seed config (`BOOTSTRAP_CONFIG_FILE`) |
| `deploy/config/online-rubric.example.json` | Online semantic evaluation Rubric template (`ONLINE_EVAL_RUBRIC_FILE`) |
| `deploy/.env.example` | Switchable env template for real Agent, LLM, tool, optimizer, and online-eval endpoints |
| `deploy/agent.example.yml` | Mock-free Compose overlay running the real multi-turn Python `agent` (`:8082`) and `optimizer` (`:8091`) |

To connect real OpenAI-compatible providers (OpenAI, DeepSeek, OpenRouter, vLLM, SGLang), copy `deploy/.env.example` to `deploy/.env`, edit a model JSON file (zero plaintext secrets via `api_key_env`), and launch Compose **without** `--profile testbed` (starting zero mock containers):

```json
[
  {
    "id": "gpt-4o-mini",
    "provider": "openai",
    "base_url": "https://api.openai.com/v1",
    "api_key_env": "OPENAI_API_KEY",
    "rpm": 60,
    "tpm": 60000,
    "input_price_per_million_micros": 150000,
    "output_price_per_million_micros": 600000
  },
  {
    "id": "deepseek-chat",
    "provider": "deepseek",
    "base_url": "https://api.deepseek.com/v1",
    "api_key_env": "DEEPSEEK_API_KEY",
    "rpm": 60,
    "tpm": 60000,
    "input_price_per_million_micros": 270000,
    "output_price_per_million_micros": 1100000
  },
  {
    "id": "claude-sonnet",
    "provider": "openrouter",
    "base_url": "https://openrouter.ai/api/v1",
    "api_key_env": "OPENROUTER_API_KEY",
    "rpm": 60,
    "tpm": 60000,
    "upstream_model": "anthropic/claude-3.5-sonnet",
    "input_price_per_million_micros": 3000000,
    "output_price_per_million_micros": 15000000
  }
]
```

**Field semantics (`internal/model/registry.go`):**

- `id`: Kafka-safe internal model identifier (`^[A-Za-z0-9._-]+$`) used for `llm.req.eval.<id>`, Redis quotas, and metrics. `kafka-init` automatically extracts every `id` from `MODELS_CONFIG_FILE` and provisions `llm.req.eval.<id>` plus `llm.reply.events` (`REPLY_SYNC_PARTITIONS + REPLY_EVAL_PARTITIONS`).
- `upstream_model`: Optional provider model name sent in upstream `/v1/chat/completions` and `/v1/embeddings` requests (defaults to `id`; use when upstream model IDs contain `/`).
- `api_key_env`: Environment variable name holding the provider secret. For non-`mock` providers, startup fails fast if the referenced variable is empty.
- `first_delay` / `chunk_delay`: Optional mock latency timings accepting Go duration strings (e.g., `"20ms"`) or integer nanoseconds.
- Precedence: inline `MODELS_CONFIG` overrides `MODELS_CONFIG_FILE`; if neither is set, services fail fast at startup.

---

## 4. Configuring Tool Replay Policies (`TOOL_POLICIES_FILE`)

Point `TOOL_POLICIES_FILE` on `replay-proxy` to a JSON array of `ToolPolicy` definitions:

```json
[
  {
    "name": "get_order",
    "read_only": true,
    "volatile_fields": ["nonce", "timestamp", "trace_id", "request_id"],
    "business_keys": ["order_id", "tenant_id"],
    "l2_min_similarity": 0.6
  },
  {
    "name": "refund_order",
    "read_only": false,
    "volatile_fields": ["nonce", "timestamp", "trace_id", "request_id"],
    "safe_mock": {
      "status": 200,
      "body": {"status": "mocked_refund_ok"},
      "source": "mock_write"
    }
  }
]
```

**Field semantics (`internal/proxy/policy.go`):**

- `read_only`: Controls L2/L3 behavior. When `false`, L2 fuzzy matching is skipped and any L1 miss returns `safe_mock` (`L3_write_mock`)—never hitting the live downstream tool.
- `volatile_fields`: Recursively stripped from JSON objects before computing L1 exact SHA-256 hashes. Defaults to `["nonce", "timestamp", "trace_id", "request_id"]`.
- `business_keys`: Subset of top-level normalized fields hashed for L2 structured business-key matching (`L2_biz`). Ambiguous parameter families sharing the same business key are rejected and fall through cleanly.
- `l2_min_similarity`: Minimum Jaccard token similarity threshold in `(0, 1]` for L2 fallback (`L2_sim`, default `0.6`, built-in `read`/`poll` default `0.5`).
- `safe_mock`: Static HTTP response returned for unrecorded write calls in replay mode.

---

## 5. Production Tuning Recommendations

| Dimension | Knob(s) | Guidance |
| :--- | :--- | :--- |
| **Gateway Memory Ceiling** | `COLLECTOR_BUDGET_BYTES` | Default `256 MiB` safely handles 1,000+ concurrent 5s SSE streams (measured peak `176.27 MiB`). Adaptive tail sampling begins shedding normal traffic at `60%` fill and reserves the top `10%` strictly for high-priority anomalies. |
| **Collector Disk Spillover** | `WAL_DIR` | Mount on fast local SSD / `emptyDir`. Capacity is bounded at `512 MiB` with `128 MiB` reserved for high-priority records; high-priority appends evict queued normal segments when full. |
| **Online vs Eval Fairness** | `MODEL_TOTAL_SLOTS`, `MODEL_ONLINE_MAX_SLOTS` | Default `100` / `90` enforces `9:1` weighted turns under contention with a `10`-slot eval floor and `100%` idle borrowing. Size `MODEL_TOTAL_SLOTS` to match upstream concurrency limits per model replica. |
| **Worker Concurrency & Drain** | `WORKER_SLOTS`, `WORKER_DRAIN_TIMEOUT`, `stop_grace_period` / `terminationGracePeriodSeconds` | Worker drains in-flight agent/sandbox steps for up to `WORKER_DRAIN_TIMEOUT` (default `90s`) on `SIGTERM` before releasing remaining PG leases (`4s` cleanup). Set container grace period `>= 120s` (both Compose and K8s use `120s`). |
| **Canary Safety Thresholds** | Release `options` JSON (`significance_alpha`, `observe_seconds`, `min_samples`, `error_tolerance`, `latency_tolerance`, `consecutive`, `manual_at`, `trials_per_case`, `max_overfit_gap`, `semantic_min_samples`, `semantic_score_tolerance`, `semantic_score_floor`) | Defaults: `significance_alpha=0.05` (`fallback_deterministic` for low power), `60s` observation, `200` candidate samples, `1%` error tolerance, `10%` P99 tolerance, `2` consecutive 30s slow-window hits, `max_overfit_gap=0.15`, `semantic_min_samples=20` (paired with `20%` candidate vs `5%` steady-state online sampling and immediate rollback on `evohelix_online_eval_vetos_total > 0`), `semantic_score_floor=0.70`, `semantic_score_tolerance=0.10`. |
| **Windows Local Port Safety** | `deploy/compose.windows.yml` | Always append `-f deploy/compose.windows.yml` on Windows hosts to bypass WinNAT port exclusions on `8080–8090`. |
