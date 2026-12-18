# Metrics & Observability Reference

EvoHelix exports fine-grained Prometheus metrics across 9 scrape jobs at a `1s` scrape interval (`deploy/prometheus.yml`) and ships a pre-provisioned 15-panel Grafana dashboard (`deploy/grafana/dashboards/evohelix.json`).

---

## 1. Prometheus Scrape Targets (`deploy/prometheus.yml`)

| Job Name | Targets | Endpoint |
| :--- | :--- | :--- |
| `gateways` | `gateway:8080`, `gateway-b:8080` | `GET /metrics` |
| `replay-proxy` | `replay-proxy:8084` | `GET /metrics` |
| `scheduler` | `scheduler:8081` | `GET /metrics` |
| `inference` | `model-consumer:8087` | `GET /metrics` |
| `inference-proxy` | `inference-proxy:8089` | `GET /metrics` |
| `benchmark-service` | `benchmark-service:8086` | `GET /metrics` |
| `release` | `release-controller:8088` | `GET /metrics` |
| `mock-llm` | `mock-llm:8080` | `GET /metrics` |
| `kafka` | `kafka-exporter:9308` | `GET /metrics` |

*(Optional: `cmd/worker` also exposes scheduler fencing/reclaim and sandbox pool metrics when `WORKER_METRICS_ADDR` is configured.)*

---

## 2. Complete Metrics Catalog

### 2.1 Gateway Traffic & Runtime (`internal/gateway/metrics.go`)

Route cohort labels: `release`, `stage`, `version`, `cohort` (`control` | `candidate`).

| Metric | Type | Labels / Buckets | Description |
| :--- | :--- | :--- | :--- |
| `evohelix_gateway_requests_total` | Counter | `release, stage, version, cohort` | Total completed agent requests (full pre-sampling traffic) |
| `evohelix_gateway_failed_requests_total` | Counter | `release, stage, version, cohort` | Total failed requests (HTTP/stream/model error or any tool error) |
| `evohelix_gateway_tool_calls_total` | Counter | `release, stage, version, cohort` | Total tool invocations initiated by gateway |
| `evohelix_gateway_tool_errors_total` | Counter | `release, stage, version, cohort` | Total tool call errors/timeouts |
| `evohelix_gateway_feedback_total` | Counter | `release, stage, version, cohort` | Total negative user feedback reports (`POST /v1/feedback`) |
| `evohelix_gateway_latency_ms` | Histogram | `release, stage, version, cohort`<br/>Buckets: `1, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10000, 30000, 60000` | End-to-end request latency in milliseconds |
| `evohelix_gateway_ttft_ms` | Histogram | Same labels & buckets | Streaming Time-To-First-Chunk (TTFT) in milliseconds |
| `evohelix_gateway_heap_bytes` | Gauge | — | Live heap object bytes read via Go `runtime/metrics` (zero STW) |
| `evohelix_gateway_alloc_bytes_total` | Counter | — | Cumulative heap bytes allocated by gateway |
| `evohelix_gateway_gc_cpu_fraction` | Gauge | — | Fraction of CPU time spent in GC (`runtime/metrics`) |

### 2.2 Collector, Tail Sampling & WAL (`internal/collector/collector.go`)

| Metric | Type | Labels | Description |
| :--- | :--- | :--- | :--- |
| `evohelix_collector_buffer_bytes` | Gauge | — | Current memory bytes charged against `COLLECTOR_BUDGET_BYTES` |
| `evohelix_collector_peak_bytes` | Gauge | — | High-water mark of memory charged to collector |
| `evohelix_collector_budget_bytes` | Gauge | — | Configured memory ceiling in bytes |
| `evohelix_collector_sampled_out_total` | Counter | — | Normal traces shed by adaptive tail sampling |
| `evohelix_collector_enqueued_total` | Counter | `priority` (`high` \| `normal`) | Traces accepted into Vyukov ring buffers |
| `evohelix_collector_dropped_total` | Counter | `priority`, `reason` (`queues_full` \| `budget` \| `storage_error` \| `invalid_record`) | Traces dropped by priority lane and failure reason |
| `evohelix_collector_wal_bytes` | Gauge | — | Bytes currently buffered on disk in `WAL_DIR` |
| `evohelix_collector_replayed_total` | Counter | — | Records successfully replayed from WAL back to Kafka |
| `evohelix_collector_wal_dropped_total` | Counter | `priority` (`high` \| `normal`) | Records dropped or normal segments evicted at WAL capacity |
| `evohelix_collector_wal_corrupt_total` | Counter | — | Structurally corrupt WAL segments atomically moved into `quarantine/` |

### 2.3 Config Center & etcd Router (`internal/configcenter/routing.go`)

| Metric | Type | Labels | Description |
| :--- | :--- | :--- | :--- |
| `evohelix_config_degraded_mode` | Gauge | — | `1` while serving from local fallback snapshot or awaiting etcd reload; `0` when synced |
| `evohelix_config_watch_compacted_total` | Counter | — | Full etcd route reloads triggered by `ErrCompacted` |
| `evohelix_config_snapshot_write_errors_total` | Counter | — | Non-fatal errors persisting `STABLE_SNAPSHOT` on local disk |

### 2.4 Replay Proxy (`internal/proxy/replay.go`)

| Metric | Type | Labels / Buckets | Description |
| :--- | :--- | :--- | :--- |
| `evohelix_proxy_requests_total` | Counter | `mode` (`record` \| `replay`), `tier` (`record`, `L1`, `L2_biz`, `L2_sim`, `L3_write_mock`, `L3_live_read`, `error`) | Proxy tool calls by mode and resolved tier |
| `evohelix_proxy_latency_ms` | Histogram | Same labels<br/>Buckets: `0.1, 0.5, 1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000` | Server-side proxy handling latency in milliseconds |

### 2.5 Workflow & Evaluation State Machine (`internal/workflow/store.go`)

| Metric | Type | Labels | Description |
| :--- | :--- | :--- | :--- |
| `evohelix_scheduler_fencing_rejected_total` | Counter | `op` (`advance`, `renew`, `wait`, `resume`, `finish`, `retry`) | Stale worker or reply transitions rejected by Fencing Token CAS |
| `evohelix_scheduler_lease_reclaimed_total` | Counter | `reason` (`dead_worker`, `step_timeout`, `wait_timeout`) | Task leases reclaimed after etcd worker expiry or PG lease/wait timeout |

### 2.6 Inference Bus & Model Consumer (`internal/inference/pool.go`)

| Metric | Type | Labels / Buckets | Description |
| :--- | :--- | :--- | :--- |
| `inference_inflight` | Gauge | `model`, `lane` (`online` \| `eval`) | Concurrent upstream LLM calls currently in flight |
| `inference_starts_total` | Counter | `model`, `lane` | Upstream calls admitted after slot + Redis Lua quota checks |
| `inference_reserved_tokens_total` | Counter | `model`, `lane` | Cumulative estimated tokens admitted |
| `inference_http_429_total` | Counter | `model`, `lane` | Upstream HTTP `429` responses received |
| `inference_quota_wait_ms_total` | Counter | `model`, `lane` | Cumulative milliseconds spent waiting on Redis Lua token buckets |
| `inference_queue_wait_ms` | Histogram | `model`, `lane`, `size_bucket` (`short` `<512` \| `long` `>=512`)<br/>Buckets: `1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000` | End-to-end wait from enqueue to upstream admission (ms) |
| `inference_poison_pill_total` | Counter | `topic`, `group` | Malformed Kafka records quarantined to `llm.dlq` without stalling partitions |

### 2.7 Kubernetes Sandbox Pool (`internal/sandbox/pool.go`)

| Metric | Type | Labels / Buckets | Description |
| :--- | :--- | :--- | :--- |
| `evohelix_sandbox_pods` | Gauge | `state` (`ready`, `starting`, `leased`, `deleting`) | Sandbox pod counts in `SANDBOX_NAMESPACE` by lifecycle state |
| `evohelix_sandbox_cas_conflicts_total` | Counter | — | Optimistic `resourceVersion` CAS conflicts during warm pod claims |
| `evohelix_sandbox_acquire_ms` | Histogram | `mode` (`warm` \| `cold`), `waited` (`true` \| `false`)<br/>Buckets: `1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 20000` | Sandbox pod acquisition & readiness latency (ms) |

### 2.8 Online Semantic Evaluator (`internal/benchmark/online_eval.go`)

Exported on `cmd/benchmark-service` (`:8086/metrics`) as additive Counters (multi-replica safe, queried by `release-controller`'s 30s slow-path `increase(...[30s])` sliding window):

| Metric | Type | Labels | Description |
| :--- | :--- | :--- | :--- |
| `evohelix_online_eval_samples_total` | Counter | `release`, `stage`, `cohort` | Total sampled `prod.traces` requests evaluated by `evohelix-online-eval` |
| `evohelix_online_eval_score_sum` | Counter | `release`, `stage`, `cohort` | Cumulative semantic evaluation score sum (windowed average = `increase(score_sum) / increase(samples_total)`) |
| `evohelix_online_eval_failures_total` | Counter | `release`, `stage`, `cohort` | Total evaluated requests scoring below `pass_threshold` or triggering a Rubric `veto` (checked by slow-path breaker alongside average score) |
| `evohelix_online_eval_vetos_total` | Counter | `release`, `stage`, `cohort` | Total evaluated requests triggering a Rubric `veto` (zero-tolerance immediate canary rollback without waiting for `semantic_min_samples`) |

### 2.9 Release Controller & Testbed Mock LLM (`internal/release/rollout.go`, `test/fakes/mockllm/mock.go`)

| Metric | Type | Labels | Description |
| :--- | :--- | :--- | :--- |
| `evohelix_release_active_gateways` | Gauge | — | Count of live gateways currently participating in release convergence & fast-path quorum |
| `evohelix_canary_ratio` | Gauge | `release`, `stable`, `candidate` | Active canary traffic percentage (`0`, `5`, `25`, `50`, `100`) |
| `evohelix_mock_requests_total` | Counter | `model` | Total requests received by `mock-llm` |
| `evohelix_mock_429_total` | Counter | `model` | Total requests rejected with HTTP `429` by `mock-llm` |
| `evohelix_mock_completed_total` | Counter | `model` | Total completed requests served by `mock-llm` |
| `evohelix_mock_actual_tokens_total` | Counter | `model` | Total actual prompt + completion tokens emitted by `mock-llm` |

---

## 3. Pre-Provisioned Grafana Dashboard (`EvoHelix`)

Access Grafana at `http://localhost:3000` (`admin` / `admin`) → Dashboard UID `evohelix` (auto-refreshes every `5s`, 15 panels):

| Panel | Title | Primary Metrics |
| :---: | :--- | :--- |
| 1 | Collector Buffer / WAL Bytes | `evohelix_collector_buffer_bytes`, `peak_bytes`, `wal_bytes` |
| 2 | Collector Drops & WAL Replay | `evohelix_collector_dropped_total`, `replayed_total`, `wal_dropped_total` |
| 3 | Kafka Consumer Group Lag | `sum by (consumergroup,topic)(kafka_consumergroup_lag)` |
| 4 | Per-Model RPM & Reserved TPM | `increase(inference_starts_total[1m])`, `increase(inference_reserved_tokens_total[1m])` |
| 5 | Model In-Flight Slots & Upstream 429s | `inference_inflight`, `increase(evohelix_mock_429_total[1m])` |
| 6 | Canary Completions & Error Rate | `evohelix_gateway_requests_total`, `failed_requests_total / requests_total` |
| 7 | Canary Latency P99 (ms) | `histogram_quantile(0.99, rate(evohelix_gateway_latency_ms_bucket[30s]))` |
| 8 | Active Canary Release & Ratio | `evohelix_canary_ratio` |
| 9 | Gateway TTFT P99 (ms) | `histogram_quantile(0.99, rate(evohelix_gateway_ttft_ms_bucket[1m]))` |
| 10 | Replay Proxy Tier Rate | `sum by (mode,tier)(rate(evohelix_proxy_requests_total[1m]))` |
| 11 | Replay Proxy P99 (ms) | `histogram_quantile(0.99, rate(evohelix_proxy_latency_ms_bucket[1m]))` |
| 12 | Inference Queue Wait P95 (ms) | `histogram_quantile(0.95, rate(inference_queue_wait_ms_bucket[1m]))` |
| 13 | Scheduler Fencing & Lease Reclaims | `evohelix_scheduler_fencing_rejected_total`, `lease_reclaimed_total` |
| 14 | Sandbox Pod States | `sum by (state)(evohelix_sandbox_pods)` |
| 15 | Sandbox Acquire P99 (ms) | `histogram_quantile(0.99, rate(evohelix_sandbox_acquire_ms_bucket[1m]))` |

---

## 4. Key Error Types & HTTP Status Semantics

| Error / Status | Component | Meaning |
| :--- | :--- | :--- |
| `tool_error` / `tool_timeout` | Gateway trace event | Tool call returned HTTP `>= 400` or exceeded `20s` client deadline; automatically promotes trace to `high` priority |
| `model_error` / `stream_write` / `upstream_read` | Gateway trace event | Upstream LLM call or SSE stream failed; promotes trace to `high` priority and increments `evohelix_gateway_failed_requests_total` |
| `thumbs_down` | Gateway `POST /v1/feedback` | Explicit negative user feedback; always `100%` captured into `high` ring |
| `budget_exceeded` (`429 Too Many Requests`) | Inference Proxy | Accumulated Redis `cost_micros` for `X-EvoHelix-Execution-ID` reached or exceeded `X-EvoHelix-Max-Cost-Micros` |
| `sealed job` (`403 Forbidden`) | Scheduler / Benchmark Service | External caller attempted to read, compare, or diagnose an `is_sealed=true` evaluation job |
| `storage.ErrExists` (`409 Conflict`) | Replay Proxy / Scheduler / Release / Benchmark | Attempted write to an immutable dataset, sealed dataset, recording set, or duplicate `experiment_id` |
| `storage.ErrNotFound` (`404 Not Found`) | Replay Proxy / Scheduler / Benchmark | Referenced dataset, job, sealed recording index, triage item, or experiment record does not exist |
| `model request deadline exceeded` | Model Consumer | Queued request passed `Deadline` before or during quota wait; returned as failed reply so task retries cleanly |
| `invalid judge score` / `missing judge items` | Worker `ReduceReply` | Judge model output failed JSON parsing, returned a score outside `[0, 1]`, or returned invalid structured rubric items |
