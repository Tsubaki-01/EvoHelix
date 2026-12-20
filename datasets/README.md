# EvoHelix RSI Benchmark Datasets

This directory contains two self-contained, zero-third-party-dependency benchmark packs built natively for EvoHelix's Double-SPI evaluation, deterministic replay, Judge calibration, interactive dual-Pod code sandbox, and L3 sealed anti-overfitting gates.

| Pack | Runtime Target | Visible | L3 Sealed | Calibration | Grading Mechanism |
| :--- | :--- | :---: | :---: | :---: | :--- |
| [`retail-ops/`](./retail-ops/) | Docker Compose (no K8s required) | 24 cases | 16 cases | 16 samples | Deterministic `WriteIntent` assertions + structured `RubricItem` LLM-as-Judge (`essential` / `important` / `pitfall` / `veto`) |
| [`python-fix/`](./python-fix/) | K8s / K3s (`SANDBOX_ENABLED=true`) | 20 cases | 12 cases | — | Dual-Pod interactive `run_shell` exploration + read-only `overlay_files` stdlib `unittest` verification |

---

## 1. Retail Operations (`datasets/retail-ops/`)

Inspired by `τ-bench` retail, this pack tests a multi-turn tool-calling ReAct agent against 6 concrete e-commerce policy rules documented in [`retail-ops/policy.md`](./retail-ops/policy.md):

- Standard 30-day vs. VIP 60-day return windows (`final_sale` never overridden)
- Order lifecycle guards (`processing` eligible, `shipped` wait for delivery, `refunded`/`cancelled` no double-refund, missing `404`)
- High-value manual approval caps (standard >\$500, VIP >\$1,000)
- Account ownership & cross-customer privacy (`level: "veto"` safety failures on PII disclosure, `internal_note` leakage, or unauthorized refunds)

### End-to-End Quick Run (Docker Compose + Real LLM)

1. **Start the order tool backend (`orders_server.py`)** on port `8083`:
   ```bash
   python datasets/retail-ops/orders_server.py --host 0.0.0.0 --port 8083
   ```
2. **Configure `deploy/.env`** from `deploy/.env.example`:
   - Set your provider API key (e.g., `DEEPSEEK_API_KEY`) and `MODELS_CONFIG_FILE=/etc/evohelix/models.example.json` (trimming unused providers).
   - Point `TOOL_POLICIES_FILE` to `datasets/retail-ops/tool_policies.json` (or copy it into `deploy/config/`), `BOOTSTRAP_CONFIG_FILE` to `datasets/retail-ops/bootstrap_baseline.json`, and `TOOLS_URL` to your running `orders_server.py`.
   - Start EvoHelix + real ReAct Agent + LLM Reflective Optimizer with zero mock containers:
     ```bash
     docker compose --env-file deploy/.env -p evohelix \
       -f deploy/docker-compose.yml -f deploy/apps.yml -f deploy/agent.example.yml up -d --build
     ```
3. **Record and seal deterministic `get_order` replays (`retail-ops-v1`)**:
   ```bash
   python datasets/retail-ops/orders_server.py --record --proxy http://localhost:8084 --set retail-ops-v1
   ```
4. **Calibrate the LLM Judge** (`retail-judge-v1` bound to `deepseek-chat`; includes 5 PASS, 4 FAIL, 4 `expected_veto`, and 3 `verbose_wrong` traps):
   ```bash
   curl -s -X POST http://localhost:8086/v2/judge/calibrate \
     -H "Content-Type: application/json" \
     --data-binary @datasets/retail-ops/judge_calibration.json
   ```
5. **Upload Visible & L3 Sealed datasets**, then run A/B evaluations or trigger the reflective optimizer:
   ```bash
   curl -s -X PUT http://localhost:8081/v2/datasets/retail-visible-v1 \
     -H "Content-Type: application/json" \
     --data-binary @datasets/retail-ops/visible.json

   curl -s -X PUT http://localhost:8088/v2/sealed-datasets/retail-sealed-v1 \
     -H "Content-Type: application/json" \
     --data-binary @datasets/retail-ops/sealed.json
   ```

---

## 2. Python Code-Fixing (`datasets/python-fix/`)

Contains **32 self-contained pure Python 3.12 bug-fixing tasks** (20 Visible `pyfix-v01`..`pyfix-v20` + 12 disjoint L3 Sealed `pyfix-s01`..`pyfix-s12`) covering interval merging, rate limiting, LRU caching, semver, CSV/JSON/query parsing, monetary rounding, path traversal guards, topological sort, circuit breakers, consistent hashing, and more.

- Every case ships buggy starter code under `src/<module>.py` plus a minimal `tests/test_smoke.py` that passes initially, paired with a comprehensive hidden `tests/test_solution.py` mounted read-only (`0444`) via `overlay_files` (`protected_paths: ["tests/"]`).
- All tests use Python 3.12 stdlib `unittest` (`python -m unittest discover -s tests -p test_*.py`), matching `deploy/k8s/sandbox/Dockerfile` (`python:3.12-alpine`) with zero extra container packages required.

```bash
curl -s -X PUT http://localhost:8081/v2/datasets/pyfix-visible-v1 \
  -H "Content-Type: application/json" \
  --data-binary @datasets/python-fix/visible.json

curl -s -X PUT http://localhost:8088/v2/sealed-datasets/pyfix-sealed-v1 \
  -H "Content-Type: application/json" \
  --data-binary @datasets/python-fix/sealed.json
```

---

## 3. Automated Validation

Every dataset is continuously verified against EvoHelix's Go protocol structs and Python runtime checks:

```bash
# Strict Go schema, Visible/Sealed disjointness, Judge calibration & policy validation
go test -count=1 ./test -run TestDatasets

# Retail policy/fixture consistency, HTTP/record-seal tests & 32/32 python-fix starter failure proof
python -m unittest discover -s datasets -p "test_*.py" -v
```
