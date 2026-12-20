# Benchmark & Chaos Verification Overview (`M0 – M8`)

EvoHelix validates every architectural claim—throughput, latency overhead, memory safety, determinism, rate-limit precision, crash recovery, container hardening, autoscaling, trace linkage, and live self-evolution safety—through an automated **9-suite infrastructure benchmark & chaos harness** (`bench/run.py`), a **real-LLM RSI benchmark suite** (`bench/rsi_retail_ops.py`), and **real PostgreSQL + Redis CI storage integration tests** (`test/storage_integration_test.go`).

All `M0–M8` figures summarized here are directly audited from full-scale (`full_scale: true`, non-`--quick`) archived runs on the current Double-SPI + Stateless Redis Replay + Interactive Dual-Pod Sandbox + Externalized Config architecture. The executable benchmark harness (`bench/`), datasets (`datasets/`), and raw artifact-linked report (`bench/results/REPORT.md`) are maintained on the dedicated `benchmark` branch; for live `deepseek-chat` multi-round RSI empirical results, see the [Real-LLM RSI Empirical Benchmark (`datasets/retail-ops`)](./rsi-real-llm.md).

---

## 1. Testbed & Methodology

| Parameter | Audited Baseline |
| :--- | :--- |
| **Host Machine** | Windows `10.0.26200` · Intel Core i7-13650HX (14 cores / 20 threads) · 31.71 GiB RAM |
| **Docker & Linux Runtime** | Docker Engine `29.8.2` (WSL2: 20 CPUs, 9.71 GiB RAM), `ulimit -n = 65536`, `evohelix_default` bridge network |
| **Compose Stack** | `docker compose --profile testbed -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml -f deploy/compose.windows.yml` |
| **Kubernetes / KEDA (`M6`)** | Single-node K3s `v1.32.4+k3s1` + KEDA `v2.16.1` |
| **Observability** | Prometheus `v3.2.1` (`1s` scrape, `7` jobs / `8` targets) + Grafana `v11.5.2` (15-panel `EvoHelix` dashboard) |
| **Load Generator** | Zero-dependency Go stdlib `bench/loadgen` cross-compiled (`CGO_ENABLED=0 GOOS=linux GOARCH=amd64`) and run inside `alpine:3.22` on `evohelix_default` to eliminate host-bridge NAT bottlenecks |
| **Paired Design** | Overhead tests (`M1`) use paired `AB/BA` counter-seeded rounds; replay speedups (`M3`) use identical frozen datasets and 3-round determinism checks |

---

## 2. Six-Dimension Audited KPI Summary (`M0 – M8`)

### 2.1 High-Concurrency & Performance (`M0`, `M1`, `M2`, `M3`)

| Suite | Benchmark Scenario | Audited Result | Guardrail / Comparison |
| :---: | :--- | :--- | :--- |
| **M0** | Core Go microbenchmarks (5-run median, `cpu=1,4,8,16`) | `FairSlotScheduler`: **`4.65–4.73 ns/op`, `0 B/op`, `0 allocs/op`**<br/>`CollectorOptimized` (16-CPU): `4,645 ns/op` (`-16.1%`), `10,120 B/op` (`-26.4%`) vs Naive<br/>`ProxyReplayRedis/NoExecution`: `1,320–1,328 B/op`, `26 allocs/op` (`0` extra allocs vs L1)<br/>`WAL`: append `68.43–76.61 MB/s`, replay `292.36–306.87 MB/s` | `10/10` PASS |
| **M1** | Gateway hot-path ceiling (Mock 0ms) & paired `AB/BA` collector overhead | **`17,433.8 QPS`** closed-loop (`c=256`, `523,168` reqs, `0` err)<br/>Paired `ΔP99` at `1,634 QPS`: **`+0.258 ms`** median (all 4 pairs `+0.139–+0.284 ms < 1.5 ms`) | **`23.4×`** recovery vs pre-fix transport leak (`745 QPS`); `gc_cpu_fraction 0.08%–0.32%` |
| **M2** | 1,000 concurrent 5s SSE streams (`3×36,000` reqs) | `108,000` streaming reqs, **`0` err**<br/>`ΔTTFT P50 = +0.32 ms`, `ΔTTFT P99 = -33.45 ms`<br/>Peak buffer: `177.70 / 256 MiB`, `28.86 / 32 MiB (90.20%)` | Goroutines returned cleanly (`2012 → 4012 → 2012`); **`1,029 / 1,029 (100.00%)`** anomaly capture |
| **M3** | Replay Proxy throughput & 2,000-case regression wall time | **`30,566 QPS`** (`c=64`) / **`35,048 QPS`** (`c=128`, `0` err); warm server L1 P50 **`0.075 ms`**, P99 `4.82 ms`<br/>2,000-case wall time: **`2.91 s`** median (16-way replay) | **`366.6×`** vs `1,065.64 s` serial baseline; **`22.46×`** replay net speedup vs 16-way direct (`65.30 s`) |

### 2.2 High-Availability, Distributed Consensus & Chaos (`M2`, `M3`, `M4`, `M5`, `M7`)

| Suite | Fault / Chaos Drill | Audited Result | Target |
| :---: | :--- | :--- | :---: |
| **M2** | Kafka 10s pause + 3×512 KiB oversized payloads | `0` gateway errors; WAL peak `5.07 MB` / `0.77 MB` → `171` / `27` records replayed to `0 B` (`0` drops); 3 MinIO refs offloaded | `100%` PASS |
| **M3** | Concurrent Record vs. Seal (Narrow PG Advisory Lock) | `16/16` accepted concurrent recordings present in sealed manifest (`0` missing) | `0` missing |
| **M4** | Redis Lua continuous dual RPM/TPM buckets | **`0 / 84,652` (`0.000%`)** HTTP 429s; steady-state RPM utilization **`100.00%`** | `0%` 429 |
| **M5** | Scheduler `kill -9` leader failover | **`6.375 s`** handover to `scheduler-peer` | `<= 10s` |
| **M5** | Worker `kill -9` reclaim (etcd 6s lease) | **`5.009 s`** to new `attempt_id` claim (`2/2` unique results) | `<= 10s` |
| **M5** | Stuck step 35s (PG 30s lease + Fencing CAS) | Lease renewed at `30.0 s`; healthy sibling finished at `+0.39 s`; expired attempt fenced (`fencing_rejected{op="renew"}=1`, `2/2` unique results) | `100%` fenced |
| **M5** | Transactional Outbox crash gap & `SIGTERM` drain | `4/4` unpublished `WAITING_LLM` judge rows recovered; `20/20` `SIGTERM` tasks drained with `0` errors | `0` lost |
| **M7** | Dual-path canary rollback & false-trip immunity | Fatal (`>20%` err): **`3.469 s` E2E** (`trip→etcd 23.6 ms`, `trip→last_gw 167.7 ms`)<br/>Slow mild/P99 convergence: **`0.199 s` / `0.133 s`**<br/>2s 30% spike: **`0` false rollbacks** over 35s window | `<= 5s` / `<= 3s` / `0%` |
| **M7** | etcd pause + cold `STABLE_SNAPSHOT` boot + `ErrCompacted` | `100/100` requests served during etcd pause; cold boot PASS; watch rebuilt cleanly (`compacted_total 0→1`, rev `106`); hot reload **`0.156 s`** | `100%` / `< 1s` |

### 2.3 AgentOps, Cloud-Native & Observability (`M3`, `M4`, `M6`, `M7`, `M8`)

| Suite | Capability | Audited Result |
| :---: | :--- | :--- |
| **M3** | Replay safety, write-intent audit, drift recovery & determinism | **`0`** live write calls; `write_intent_recorded` PASS; drift recovery `0.0% → 100.0%` (`L1=2000`, `L2_biz=2000`, `L2_sim=2000`, `L3=0`); 3-round variance **`0.0`** |
| **M4** | Cross-model isolation & 9:1 fair scheduling | `gpt4o` throttled 90% → `vllm-qwen` attenuation **`0.000%`** (`100.00 → 100.00 QPS`); equal contention `396:44` (`10.00%` eval); **`100.0%`** idle borrowing; 4 quadrants `0` timeouts |
| **M6** | K3s Warm Pod Pool, hardening & KEDA `0→N→0` | `40/40` cold & warm PASS (`startup_ms` mean `1,949 → 1,710 ms`, P50 `1,901 → 1,844 ms`; `65` CAS conflicts resolved cleanly); `UID=1000`, RO rootfs, egress blocked, `128 MiB` cgroup OOM **`exit code 137`**, orphan reaped in **`0.203 s`**; KEDA wake `4.984 s` (PG) / `4.625 s` (Kafka) |
| **M7** | Paired statistical offline gate & Token ROI accuracy | `24/24` checks PASS (`+9.9%` pass, `+10.0%` reject, statistical `p99-up` `+10.2%` reject); Agent (`8`) & Judge (`87`) tokens strictly isolated; `100%` session stickiness |
| **M8** | End-to-end W3C OTel trace linkage | Single `trace_id` (`db2dc9f6...`) verified across Gateway → ClickHouse → MinIO (`131,072 B`) → Recording → Eval Job (`L1: 1`) → Canary Release; **`7` Prom jobs / `8/8` targets `up=1`** |

### 2.4 Real-LLM RSI, Storage Integration & Go+Python Closed-Loop Verification

| Verification | Scope | Audited Result |
| :--- | :--- | :--- |
| **Live DeepSeek RSI (`bench/rsi_retail_ops.py`)** | Real `deepseek-chat` multi-turn ReAct agent + domain-agnostic reflective optimizer on `datasets/retail-ops/` (24 visible + 16 L3 sealed + 16 calibration) | Judge calibration **`16/16` ($\kappa = 1.000$, `veto_fnr=0%`, `length_bias=0%`)**; `v1-unsafe` `REJECTED_SAFETY` (`20–22` vetos); `v1-overfit` caught at L3 **`REJECTED_OVERFIT`** (`64.58 pp` gap); reflective `v3` (`100%` visible) caught at L3 for `1` unseen safety veto; `v4` **`+41.67 pp` (`p=0.000977`, `0` vetos)**; **`0`** live tool side effects. Full report: [rsi-real-llm.md](./rsi-real-llm.md) |
| **CI Storage Integration (`test/storage_integration_test.go`)** | Real `postgres:16-alpine` + `redis:7.4-alpine` (`integration-storage` CI job under `-race`) | `workflow.Store` concurrent `FOR UPDATE SKIP LOCKED` claims, `RenewLease` Fencing CAS, Outbox `Wait/PublishPending/Resume/Finish`, zombie rejection, `PGSetLocker` shared-vs-exclusive advisory lock verified via `pg_locks`, and real Redis Lua RPM/TPM token buckets (`PASS`) |
| **End-to-End Go + Python RSI Loop (`TestEndToEndRSIClosedLoop`)** | Real Python `sdk/python` agent & optimizer subprocesses + Go services under `-race` | `0.62 s`, `0` races: calibration (`κ=1.00`) → `/v1/embeddings` cross-window dedup → 4 evolution rounds (`v1-noisy`, `v2-overfit`, `v3-unsafe` rejected; `v4-generalized` promoted `p=0.0005`, `READY_FOR_CANARY`) |

---

## 3. Production Bottlenecks & Regressions Caught and Resolved

1. **Per-request `http.Transport` leak (`internal/model/client.go`):** Exposed in initial `M1` (`745 QPS`, 100% 502) and `M2` (`13,716` 502s, `505.59 MB` heap). Fixed via `sync.OnceValue` shared client (`MaxIdleConns=4096`, `MaxIdleConnsPerHost=2048`) → `17,434 QPS` (`23.4×` recovery), `0` 502s.
2. **Third-party `Workiva/RingBuffer.Offer` false-full drops (`internal/collector/ring.go`):** Exposed in `M2` (`1026/1029` capture). Replaced with typed Vyukov sequence ring buffer → `1029/1029 (100.00%)` capture and `0` `queues_full` drops.
3. **Hot L1/L2 double Redis RTT + JSON re-parse (`internal/proxy/cache.go`):** Exposed in `M3` (`13.20 ms` L1 P99). Upgraded to 4-shard bounded LRU + `singleflight` + pre-built $O(1)$ case indexes → warm server L1 P50 **`0.075 ms`** (`11.1×` faster) and `c=128` throughput **`35,048 QPS`**.
4. **Burst-drain transit-jitter HTTP 429s (`internal/inference/quota.go`):** Exposed in `M4` (`2 / 48,357` 429s). Reserved 1-second burst headroom in Redis Lua (`rpm - rpm/60`) → **`0 / 84,652 (0.000%)`** 429s at `100.00%` RPM utilization.
5. **DeepSeek JSON-mode prompt & `cost_micros` vs unweighted tokens (`internal/protocol/rubric.go`, `internal/release/gate.go`):** Exposed during live `deepseek-chat` RSI runs; added explicit `"JSON"` instruction for strict JSON-mode providers and prioritized authoritative `cost_micros` over unweighted `avg_agent_tokens` when `base.CostMicros > 0`.
6. **Uninitialized `worker` Prometheus counters & oneshot `RLIMIT_AS` masking cgroup OOM (`internal/workflow/store.go`, `deploy/k8s/sandbox/run.py`):** Exposed during `M5` and `M6` re-verification; pre-initialized bounded `workflow.StoreMetrics` zero series and scoped `RLIMIT_AS` to interactive `--mode exec` so disposable `--mode oneshot` Pods enforce physical cgroup OOM (`exit code 137`).

---

## 4. Honest Limitations & Scope Boundaries

- **Single-host WSL2 open-loop jitter (`M1`):** Co-locating Docker, loadgen, gateway, mock-llm, Kafka, and ClickHouse on one laptop introduced `1` dropped arrival tick out of `392,159` requests at `1,634 QPS` (`saturated=true`) while producing `0` HTTP errors and all 4 paired `ΔP99` values `+0.139–+0.284 ms` (`+0.258 ms` median).
- **Closed-loop Little's Law client P99 (`M3`):** At `c=64/128` (`30,566 / 35,048 QPS`, `warmup=0`), cold TCP dials sit inside client-side P99 (`48.59 / 40.77 ms`), whereas warm server-side L1 handler latency is `0.075 ms` P50 and `4.82 ms` P99.
- **Warm Pod Pool CAS contention when `SANDBOX_CAPACITY == WORKER_SLOTS` (`M6`):** With `client-go` QPS raised to `50/100` and `4` concurrent worker slots competing over `4` warm pods, `65` optimistic CAS conflicts occurred (all resolved cleanly, `40/40` PASS) and pushed warm P99 to `4,068 ms`; production deployments should size `SANDBOX_CAPACITY > WORKER_SLOTS`.

---

## 5. Reproducing the Suites

The executable benchmark harness (`bench/`), datasets (`datasets/`), and experiment overlays live on the dedicated `benchmark` branch (layered cleanly on top of `master`).

```bash
# 0. Switch to the dedicated benchmark branch
git checkout benchmark

# 1. Start the full local testbed stack (add -f deploy/compose.windows.yml on Windows)
docker compose --profile testbed -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml up -d --build
docker build -t evohelix/sandbox:local deploy/k8s/sandbox

# 2. Verify Go unit, AST architecture, Double-SPI, Go+Python RSI, and Python suites
go test -race -count=1 ./...
python -m unittest discover -s bench -p "test_*.py" -v
python -m unittest discover -s deploy/k8s/sandbox -p "test_*.py" -v
python -m unittest discover -s sdk/python/tests -p "test_*.py" -v
python -m unittest discover -s examples -p "test_*.py" -v
python -m unittest discover -s datasets -p "test_*.py" -v

# 3. Run individual full-scale suites (append --quick for fast smoke checks)
python bench/run.py --suite m0
python bench/run.py --suite m1
python bench/run.py --suite m2 --concurrency 1000
python bench/run.py --suite m3
python bench/run.py --suite m4
python bench/run.py --suite m5
python bench/run.py --suite m6   # Requires local K3s + KEDA (or pass --kubeconfig)
python bench/run.py --suite m7
python bench/run.py --suite m8

# 4. Run live DeepSeek RSI empirical benchmark (requires DEEPSEEK_API_KEY in deploy/.env)
python bench/rsi_retail_ops.py --max-rounds 3
```
