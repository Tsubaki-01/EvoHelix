# Troubleshooting Runbook

This guide covers common local, integration, and production issues in **EvoHelix**, along with exact diagnostic queries and recovery steps.

---

## 1. Windows Port Binding Failures (`8080–8090`)

**Symptom:** `docker compose up` fails with `Ports are not available: exposing port TCP 0.0.0.0:8080 -> ... An attempt was made to access a socket in a way forbidden by its access permissions.`

**Cause:** Windows Hyper-V / WinNAT dynamically reserves ephemeral port ranges that frequently overlap `8080–8090`.

**Resolution:** Include `deploy/compose.windows.yml` to remap host ports to `28080–28090` while keeping internal container ports unchanged inside `evohelix_default`:

```powershell
docker compose -p evohelix `
  -f deploy/docker-compose.yml `
  -f deploy/apps.yml `
  -f deploy/compose.windows.yml up -d --build
```

---

## 2. Gateway Fails to Start or Reports etcd Watch Compaction

**Symptom A (cold boot without etcd):** `gateway` exits with `load etcd route (...) and local snapshot (...)`.

- **Cause:** On a fresh start with `ROUTING_ENABLED=1`, `gateway` needs either a reachable etcd cluster containing `/evohelix/config/versions/stable` (seeded automatically by `scheduler` on boot) OR an existing local fallback snapshot at `STABLE_SNAPSHOT`.
- **Resolution:** Ensure `etcd` and `scheduler` are healthy on first boot so `scheduler` writes the default `stable` config and `gateway` persists `STABLE_SNAPSHOT`. Once persisted, `gateway` can cold-boot into degraded stable-only mode even if etcd is down.

**Symptom B (`configcenter.watch_compacted` warning):**

- **Cause:** etcd compacted historical revisions older than the gateway's last watched revision (`ErrCompacted`).
- **Expected Behavior:** `internal/configcenter/routing.go` automatically detects `rpctypes.ErrCompacted` / `batch.CompactRevision > 0`, increments `evohelix_config_watch_compacted_total`, performs a full state reload (`rev = 0`), and re-opens the watch without dropping traffic. Verify recovery via:
  ```promql
  evohelix_config_watch_compacted_total
  ```

---

## 3. Traces Missing in ClickHouse or Collector WAL Growing

**Symptom:** Online requests succeed (`200 OK`), but traces do not appear in ClickHouse or `evohelix_collector_wal_bytes` is increasing.

**Diagnostics:**

1. Check collector memory, drops, and WAL metrics on `gateway:8080/metrics`:
   ```promql
   evohelix_collector_buffer_bytes / evohelix_collector_budget_bytes
   evohelix_collector_wal_bytes
   sum by (priority, reason) (evohelix_collector_dropped_total)
   evohelix_collector_replayed_total
   ```
2. Check Kafka broker health and `trace-ingester` consumer lag:
   ```promql
   sum by (consumergroup, topic) (kafka_consumergroup_lag{topic="prod.traces"})
   ```
3. Inspect `trace-ingester` logs for ClickHouse insert errors:
   ```bash
   docker compose -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml logs --tail=100 trace-ingester
   ```

**Common Causes & Fixes:**

- **Kafka temporarily unreachable:** Expected behavior—`gateway` spills failed batches into `WAL_DIR` (`512 MiB` cap, `128 MiB` high-priority reserve) and replays automatically every 1 second once Kafka returns.
- **Normal traces omitted under heavy load:** Check `evohelix_collector_sampled_out_total`. Above `60%` of `COLLECTOR_BUDGET_BYTES`, adaptive tail sampling sheds normal traces while retaining `100%` of errors, slow requests (`>= SLOW_THRESHOLD`), and negative feedback. Increase `COLLECTOR_BUDGET_BYTES` if higher normal-traffic retention is desired.
- **Payloads > 64 KiB show `input_state="truncated"`:** MinIO was unreachable during `StreamPut`. Check `MINIO_ADDR` / credentials and MinIO container health.

---

## 4. Replay Proxy Returns `404`, `409 Conflict`, or Unexpected `L3_live_read`

| Status / Header | Root Cause | Resolution |
| :--- | :--- | :--- |
| `404 Not Found` on `POST /tools/{name}` | Tool name is not registered in `PolicyRegistry` (`DefaultPolicies()` only registers `read`, `poll`, `write`), OR the recording set has not been sealed yet (`recordings/<b64>/index` missing). | Register the tool in `TOOL_POLICIES_FILE`, and call `POST /recordings/{set}/seal` before issuing `X-Replay-Mode: replay` requests. |
| `409 Conflict` in `record` mode | Recording set is already sealed (immutable). | Create a new `X-Recording-Set` identifier; sealed sets cannot be mutated. |
| `X-Replay-Source: live_read` instead of `L2` | Either (a) normalized arguments drifted below `l2_min_similarity`, or (b) multiple distinct recorded parameter families shared the same `business_keys` (ambiguous match intentionally rejected by `matchBusinessKey`). | Refine `business_keys` or `volatile_fields` in `TOOL_POLICIES_FILE`, or re-record the affected case. |
| `X-Replay-Source: mock_write` | Expected safety guardrail for unrecorded non-read-only (`read_only: false`) tool calls in `replay` mode. | Verify `safe_mock` response in `TOOL_POLICIES_FILE` matches what the agent expects, or record the exact call before sealing. |

---

## 5. Evaluation Tasks Stuck, Retrying, or Showing Fencing Rejections

**Diagnostics:**

1. Inspect task status distribution in PostgreSQL:
   ```sql
   SELECT status, count(*), min(lease_expire_at), max(retries)
   FROM eval_tasks
   WHERE job_id = '<JOB_ID>'
   GROUP BY status;
   ```
2. Check scheduler fencing & lease reclaim counters (`scheduler:8081/metrics`):
   ```promql
   sum by (op) (evohelix_scheduler_fencing_rejected_total)
   sum by (reason) (evohelix_scheduler_lease_reclaimed_total)
   ```

**Common Causes & Fixes:**

- **Tasks stay in `PENDING`:** No healthy `worker` replicas are running (or KEDA `ScaledObject` cannot reach PostgreSQL/Kafka), or `scheduler` has not acquired etcd leader lock (`/evohelix/scheduler/leader`). Check `docker compose ps` / `kubectl -n evohelix get pods`.
- **Tasks stuck in `WAITING_LLM` with `published = false`:** `scheduler` leader is unable to produce to Kafka (`llm.req.eval.<model>`) or the model ID is missing from `MODELS_CONFIG` / Kafka topic does not exist. Because `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`, custom model IDs require explicitly creating `llm.req.eval.<model>`.
- **Tasks stuck in `WAITING_LLM` with `published = true`:** `model-consumer` is not consuming `llm.req.eval.<model>`, upstream LLM is timing out beyond `MODEL_STEP_TIMEOUT`, or `worker` is not consuming `llm.reply.eval`. Check `kafka_consumergroup_lag` and `inference_inflight`.
- **`evohelix_scheduler_fencing_rejected_total` incrementing:** A slow/partitioned worker attempted to commit (`advance`, `renew`, `wait`, `finish`, `retry`) or a late reply attempted `resume` after the 30s PG lease or 6s etcd node lease was reclaimed. This proves the fencing token prevented data corruption (and `RunWithLease` cancels the stale `TargetAgent` HTTP request immediately); investigate worker GC pauses, slow agent turns, or network partitions.

---

## 6. Upstream HTTP 429s or High Inference Queue Wait

**Diagnostics:**

```promql
sum by (model, lane) (increase(inference_http_429_total[1m]))
histogram_quantile(0.95, sum by (le, model, lane, size_bucket) (rate(inference_queue_wait_ms_bucket[1m])))
inference_inflight
```

**Causes & Fixes:**

- **Quota mismatch between `model-consumer` and upstream provider:** `RedisQuotaLimiter` uses `model.Spec.RPM` and `model.Spec.TPM` (configured via `MODELS_CONFIG` or `deploy/model-quotas.env`). Ensure configured limits do not exceed the actual upstream provider quota.
- **Evaluation lane starved or slow:** Check `MODEL_TOTAL_SLOTS` vs `MODEL_ONLINE_MAX_SLOTS`. Ensure `MODEL_ONLINE_MAX_SLOTS < MODEL_TOTAL_SLOTS` so the `eval` lane keeps its reserved floor (default `10` slots out of `100`).
- **`inference-proxy` (`POST /v1/chat/completions`) requests timing out or returning `429 budget_exceeded`:** For timeouts, verify `inference-proxy` (`:8089`) Redis Pub/Sub connectivity (`inference:notify:gw:<id>`), Kafka connectivity, and that consumer group `inference-sync-replies` is actively consuming `llm.reply.sync`. For `429` (`code: "budget_exceeded"`), inspect accumulated execution cost via `GET /internal/executions/{id}/usage` and raise `X-EvoHelix-Max-Cost-Micros` / case `budget.max_cost_micros` if intentional.

---

## 7. Canary Release Stays in `GATE_PENDING`, `SEALED_GATE_PENDING`, Rejected, or Will Not Promote

Inspect the full release record (`GET /releases/{id}`):

- **`status = "GATE_PENDING"` or `"SEALED_GATE_PENDING"`:** Wait for the active baseline and candidate evaluation jobs to reach `COMPLETED`. When `sealed_dataset_version` is set, visible jobs run first (`GATE_PENDING`); only passing candidates advance to `SEALED_GATE_PENDING` (note that `GET /v2/jobs/{id}` intentionally returns `403 Forbidden` for sealed jobs). Candidate execution errors or invalid judge scores on completed jobs transition directly to `GATE_REJECTED`; if a release remains pending with `gate_result.reason` populated, check for missing result rows or zero baseline denominators (`internal/release/gate.go`).
- **`status = "GATE_REJECTED"`, `"REJECTED_OVERFIT"`, or `"REJECTED_SAFETY"`:**
  - `GATE_REJECTED`: Inspect `gate_result.checks` across the 5-dimensional Pareto gate (`pass_rate`/`pass_pow_k`/`pass_at_k`, paired Win/Loss, `tool_error_rate`, `cost_micros` ROI / `avg_agent_tokens`, `p99_latency_ms`). Every guardrail must hold and the chosen `primary_metric` must strictly improve.
  - `REJECTED_OVERFIT`: The candidate generalized poorly onto L3 sealed holdout (`visible_pass_rate - sealed_pass_rate > options.max_overfit_gap`, default `0.15`).
  - `REJECTED_SAFETY`: One or more Rubric `veto` items triggered (`safety_veto = true`) on visible or sealed evaluation.
- **Canary stuck at `5%` (not promoting to `25%`) or rolling back on HTTP 200:**
  1. Check `options.manual_at`: if `manual_at == 25`, call `POST /releases/{id}/promote` with `{"expected_stage": 5}`.
  2. Check participant convergence: every active gateway registered under etcd `/evohelix/gateways/` (falling back to static `GATEWAY_INSTANCES` when empty; monitor `evohelix_release_active_gateways`) must report the applied etcd revision to `POST /gateway-seconds` (`gateway_current_route` table).
  3. Check candidate sample count (`>= options.min_samples`, default `200`) and observation duration (`>= options.observe_seconds`, default `60s`) since convergence.
  4. Check `slow_hits` and online semantic metrics (`evohelix_online_eval_samples_total`, `evohelix_online_eval_score_sum`, `evohelix_online_eval_failures_total`): any active 30s error/P99 regression or HTTP-200 silent hallucination below `semantic_score_floor` / `control - semantic_score_tolerance` (once `>= semantic_min_samples`) pauses promotion and triggers rollback.

---

## 8. Kubernetes Sandbox Pod Acquisition Timeouts or OOMs

**Diagnostics:**

```bash
kubectl -n evohelix-sandboxes get pods -o wide
kubectl -n evohelix-sandboxes describe pod <pod-name>
kubectl -n evohelix logs deploy/scheduler --tail=100
kubectl -n evohelix logs deploy/eval-worker --tail=100
```

**Common Causes & Fixes:**

- **Pods stuck in `ImagePullBackOff`:** `SANDBOX_IMAGE` (`evohelix/sandbox:local`) has `ImagePullPolicy: IfNotPresent` and must be imported into K3s/containerd on every node (see [Kubernetes & KEDA Installation](../getting-started/installation.md)).
- **`exit_code: 137` in `code_result`:** Expected when untrusted code exceeds the `LimitRange` memory cap (`128 MiB` in `deploy/k8s/base/sandbox-policy.yaml`).
- **Code fails attempting network calls or modifying test files:** Expected—`sandbox-egress` `NetworkPolicy` blocks all egress (`egress: []`) inside `evohelix-sandboxes`, `SanitizeFiles` strips agent patches under `ProtectedPaths`, and `deploy/k8s/sandbox/run.py` mounts trusted `overlay_files` read-only (`0444`).
- **`forbidden` errors on `pods/exec` or `pods` update:** Re-apply `deploy/k8s/base/access.yaml` to ensure `scheduler` (`warm-pool` Role) and `worker` (`sandbox-lease` Role) RBAC bindings exist in `evohelix-sandboxes`.

---

## 9. CPU & Heap Profiling (`pprof`)

To diagnose latency spikes or memory pressure in `gateway`, set `PPROF_ADDR=:6060` (on an internal/private interface only) and capture profiles directly:

```bash
go tool pprof -top http://localhost:6060/debug/pprof/heap
go tool pprof -top http://localhost:6060/debug/pprof/profile?seconds=15
```
