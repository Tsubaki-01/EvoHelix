# Quickstart Guide

This tutorial brings up the full **EvoHelix** local stack with Docker Compose and walks you through a complete end-to-end pure-platform AgentOps lifecycle:

1. Start all middleware and EvoHelix services.
2. Record external tool calls through `replay-proxy` and seal an immutable recording set.
3. Register an opaque candidate `ConfigEnvelope` and visible dataset (with Write-Intent / Rubric checks), then run a deterministic `TargetAgent` SPI evaluation job (`mock-agent` → `inference-proxy` + `replay-proxy`).
4. Submit a paired 5-dimensional Pareto release (with optional two-stage L3 sealed holdout gating) and inspect diagnostics & live dashboards.

> **Time required:** ~5 minutes (excluding initial Docker image downloads/builds).

---

## Prerequisites

- **Docker Engine** & **Docker Compose v2** (`docker compose version`)
- `curl` (or `Invoke-RestMethod` on PowerShell)
- **Go 1.23+** *(optional, only for running `go test -count=1 ./...` locally)*

---

## Step 1: Start the Local Stack

Clone the repository and launch the middleware stack (`deploy/docker-compose.yml`) together with the EvoHelix services (`deploy/apps.yml`). Pass `--profile testbed` to include the local protocol doubles (`mock-llm`, `demo-tools`, `mock-agent`) used by this walkthrough; omit `--profile testbed` and pass `--env-file deploy/.env` (from [`deploy/.env.example`](../../deploy/.env.example)) when connecting your own external Agent, tools, and LLM providers.

### Linux / macOS

```bash
git clone https://github.com/Tsubaki-01/EvoHelix.git
cd EvoHelix

docker compose --profile testbed -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml up -d --build
```

Default host ports: `gateway=8080`, `scheduler=8081`, `mock-agent=8082`, `demo-tools=8083`, `replay-proxy=8084`, `benchmark-service=8086`, `model-consumer=8087`, `release-controller=8088`, `inference-proxy=8089`, `gateway-b=8090`, `mock-llm=18080`.

### Windows (WSL2 / Docker Desktop)

Windows Hyper-V / WinNAT commonly reserves TCP ports inside `8080–8090`. Add `-f deploy/compose.windows.yml` to remap host ports to `28080–28090` while keeping internal container ports unchanged inside `evohelix_default`:

```powershell
docker compose --profile testbed -p evohelix `
  -f deploy/docker-compose.yml `
  -f deploy/apps.yml `
  -f deploy/compose.windows.yml up -d --build
```

Verify that all core services are running and init jobs exited cleanly:

```bash
docker compose --profile testbed -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml ps
```

In the commands below, set shell variables matching your port layout:

```bash
# Linux / macOS
export GW=http://localhost:8080
export SCHED=http://localhost:8081
export TOOLS=http://localhost:8083
export PROXY=http://localhost:8084
export BENCH=http://localhost:8086
export RELEASE=http://localhost:8088
export IPROXY=http://localhost:8089

# Windows (with deploy/compose.windows.yml): use 28080, 28081, 28083, 28084, 28086, 28088, 28089
```

---

## Step 2: Record Tool Calls & Seal an Immutable Recording Set

Call `demo-tools` through `replay-proxy` in `record` mode (`X-Replay-Mode: record`) under recording set `demo-set-1` and case `case-order-42`. Each call forwards live to `demo-tools` and saves a draft entry in MinIO:

```bash
curl -s -X POST "$PROXY/tools/read" \
  -H "Content-Type: application/json" \
  -H "X-Replay-Mode: record" \
  -H "X-Recording-Set: demo-set-1" \
  -H "X-Case-ID: case-order-42" \
  -d '{"id": "order-42"}'

curl -s -X POST "$PROXY/tools/write" \
  -H "Content-Type: application/json" \
  -H "X-Replay-Mode: record" \
  -H "X-Recording-Set: demo-set-1" \
  -H "X-Case-ID: case-order-42" \
  -d '{"id": "order-42", "status": "refunded"}'
```

Freeze all draft tool recordings in `demo-set-1` into an immutable per-case manifest in MinIO (coordinated with a PostgreSQL transaction advisory lock):

```bash
curl -i -X POST "$PROXY/recordings/demo-set-1/seal"
# Expected: HTTP/1.1 204 No Content
```

Check `demo-tools` live call counters before running replay:

```bash
curl -s "$TOOLS/counts"
# Expected: {"read":1,"write":1}
```

> **Online traffic & implicit feedback note:** `gateway` (`POST $GW/v1/agent`) proxies live SSE/JSON traffic to `UPSTREAM_URL` (Compose defaults to `testbed mock-agent`'s minimal `/v1/agent` test double; in production point `UPSTREAM_URL` to your external online Agent). You can also test implicit feedback ingestion into ClickHouse via `POST $GW/v1/feedback`:
>
> ```bash
> curl -s -X POST "$GW/v1/feedback" \
>   -H "Content-Type: application/json" \
>   -d '{"trace_id":"quickstart-trace-1","session_id":"sess-1","signal_type":"user_correction","signal_value":-1.0,"correction_text":"Confirm order status before refunding."}'
> ```

---

## Step 3: Register a ConfigEnvelope & Visible Dataset, Then Run Double-SPI Evaluation

1. **Create an immutable opaque `ConfigEnvelope` (`v2`) in etcd via `scheduler`:**

```bash
curl -s -X PUT "$SCHED/v2/configs/v2" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gpt4o",
    "payload": {
      "system": "Answer concisely using verified tool output.",
      "max_tokens": 256,
      "temperature": 0.0
    }
  }'
```

2. **Upload an immutable visible evaluation dataset (`ds-demo-1`) to MinIO (`datasets/visible/ds-demo-1.json`):**

```bash
curl -s -X PUT "$SCHED/v2/datasets/ds-demo-1" \
  -H "Content-Type: application/json" \
  -d '{
    "cases": [
      {
        "case_id": "case-order-42",
        "source_trace_id": "quickstart-trace-1",
        "input": "Summarize order #42",
        "recording_set_id": "demo-set-1",
        "tools": [
          {"name": "read", "args": {"id": "order-42"}},
          {"name": "write", "args": {"id": "order-42", "status": "refunded"}}
        ],
        "oracle": {
          "pattern": "Summarize order #42",
          "write_intents": [
            {"tool": "write", "args_subset": {"id": "order-42", "status": "refunded"}}
          ]
        }
      }
    ]
  }'
```

3. **Submit a Double-SPI evaluation job against `v2`:**

```bash
curl -s -X POST "$SCHED/v2/jobs" \
  -H "Content-Type: application/json" \
  -d '{"dataset_version": "ds-demo-1", "config_version": "v2", "trials_per_case": 1}'
# Returns: {"job_id":"<JOB_ID>"}
```

4. **Poll job status, results, and visible diagnostics:**

```bash
curl -s "$SCHED/v2/jobs/<JOB_ID>"
curl -s "$BENCH/v2/jobs/<JOB_ID>/diagnostics"
```

During execution, `worker` invokes `mock-agent` via `POST /v1/invoke` with attempt-scoped `execution_id = "<task_id>/<attempt_id>"`; `mock-agent` calls `replay-proxy` (L1 replay + `SessionOverlay` + `WriteAudit`) and `inference-proxy` (`:8089` → Kafka `SubmitSync` → `model-consumer` → Redis authoritative `cost_micros`). Within seconds, `status` reaches `COMPLETED` with `results[0].sources` showing `{"L1": 2}`, `write_checks` passing, and `cost_micros > 0`. Re-check `$TOOLS/counts`:

```bash
curl -s "$TOOLS/counts"
# Still {"read":1,"write":1} — zero live backend calls during replay!
```

---

## Step 4: Submit a Paired 5-Dim Pareto Canary Release

Submit a release comparing `parent_version: "stable"` against `config_version: "v2"` on `ds-demo-1` (cross-model migrations are supported natively, e.g., `primary_metric: "cost_micros"`). To also enable two-stage L3 anti-overfit holdout gating, first upload a write-only sealed dataset via `PUT $RELEASE/v2/sealed-datasets/ds-sealed-1` and include `"sealed_dataset_version": "ds-sealed-1"` in the release request:

```bash
curl -s -X POST "$RELEASE/releases" \
  -H "Content-Type: application/json" \
  -d '{
    "dataset_version": "ds-demo-1",
    "parent_version": "stable",
    "config_version": "v2",
    "primary_metric": "pass_rate",
    "options": {
      "observe_seconds": 30,
      "min_samples": 100,
      "error_tolerance": 0.01,
      "latency_tolerance": 0.10,
      "consecutive": 2
    }
  }'
# Returns: {"release_id":"<RELEASE_ID>"}
```

Inspect the release gate verdict and rollout history:

```bash
curl -s "$RELEASE/releases/<RELEASE_ID>"
```

---

## Step 5: Inspect Observability Dashboards

- **Grafana:** Open `http://localhost:3000` (`admin` / `admin`) → Dashboards → **EvoHelix** (15 pre-provisioned panels covering collector buffer/WAL, Kafka consumer lag, per-model RPM/TPM & 429s, canary error rate/P99/ratio, gateway TTFT, replay proxy tier rate/P99, scheduler fencing/lease reclaims, and sandbox states).
- **Prometheus:** Open `http://localhost:9090/targets` to verify all 9 scrape jobs (`mock-llm`, `gateways`, `inference`, `inference-proxy`, `benchmark-service`, `release`, `kafka`, `scheduler`, `replay-proxy`).
- **MinIO Console:** Open `http://localhost:9001` (`evohelix` / `evohelix-local`) to browse the single-writer prefixes in bucket `evohelix` (`traces/`, `bodies/`, `recordings/`, `datasets/visible/`, `datasets/sealed/`, `artifacts/`, `benchmark/`).

---

## Stopping & Cleaning Up

```bash
# Stop containers while preserving volumes
docker compose --profile testbed -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml down

# Stop containers and wipe local data volumes for a fresh start
docker compose --profile testbed -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml down -v
```

---

## Next Steps

- Plug in your own external Agent or RSI optimizer: [Double-SPI Integration Reference](../reference/spi.md)
- Deploy hardened Kubernetes sandboxes & KEDA autoscaling: [Kubernetes & KEDA Installation](./installation.md)
- Connect real OpenAI / vLLM endpoints and custom tool policies: [Configuration & Tuning Guide](../guides/configuration.md)
- Understand how every subsystem works under the hood: [System Architecture Overview](../architecture/overview.md)
- Run the automated `M0–M8` benchmark & chaos suite: [Benchmark & Chaos Verification](../benchmarks/overview.md)
