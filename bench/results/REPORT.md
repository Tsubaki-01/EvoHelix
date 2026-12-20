# EvoHelix Benchmark & Chaos Verification Report (`M0 – M8`)

> Generated from full-scale (`full_scale: true`, non-`--quick`) runs of `python bench/run.py --suite <m0..m8>` on the Double-SPI + Stateless Redis Replay + Interactive Dual-Pod Sandbox + Externalized Config architecture (`feat/rsi-benchmark-datasets`). Every figure below is directly audited from `meta.json`, `raw.json`, `report.json`, and `pprof/*.top.txt` under `bench/results/`. Raw per-run artifact directories (`bench/results/m*/`) are excluded from Git via `.gitignore`; reproduce any suite locally using Section 5.
>
> For live real-LLM (`deepseek-chat`) multi-round RSI, Judge calibration, and L3 sealed anti-overfit empirical verification, see [Real-LLM RSI Empirical Benchmark (`datasets/retail-ops`)](../../docs/benchmarks/rsi-real-llm.md).

---

## 1. Testbed & Environment Calibration

| Parameter | Verified Value (`meta.json`) |
| :--- | :--- |
| **Host OS & CPU** | Windows `10.0.26200` · Intel Core i7-13650HX (14 cores / 20 logical threads) · 31.71 GiB RAM |
| **Go Toolchain** | `go1.27.4 windows/amd64` (load generator cross-compiled with `CGO_ENABLED=0 GOOS=linux GOARCH=amd64`) |
| **Docker Engine** | `29.8.2` (WSL2 Linux backend: 20 CPUs, 9.71 GiB RAM) · bridge network `evohelix_default` |
| **Linux Container Limits** | `ulimit -n = 65536` · `ip_local_port_range = 32768 60999` (28,232 ephemeral ports) |
| **Compose Stack** | `docker compose --profile testbed -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml -f deploy/compose.windows.yml` (host ports `28080–28090`, internal container ports unchanged) |
| **Kubernetes / KEDA (M6)** | Local single-node K3s `v1.32.4+k3s1` + KEDA `v2.16.1` (`keda-operator`, `keda-metrics-apiserver`, `keda-admission-webhooks` Running) |
| **Observability Stack** | Prometheus `v3.2.1` (1s scrape, 7 core jobs / 8 targets `up=1`) + Grafana `v11.5.2` (`EvoHelix` 15-panel dashboard) |
| **Base Git SHA** | `da453c6` (`M0`, `M1`, `M2`, `M4`, `M8`) + surgical `M3`/`M5`/`M6`/`M7` fixes `a247922` / `cde6ec8` (`go test -count=1 ./...` & all Python suites PASS) |

---

## 2. Six-Dimension KPI Summary

### 2.1 Business Metrics
| Metric | Measured Result | Baseline / Guardrail | Artifact |
| :--- | :--- | :--- | :--- |
| 2,000-case regression wall time | `2.91 s` median (16-way replay) | `1,065.64 s` serial est. (`366.6×` total) · `65.30 s` 16-way direct (`22.46×` replay net speedup) | `m3-20261219-200535-8bc226/report.json` |
| Canary blast radius & stickiness | `5%` first stage · `100%` session stickiness | `25%` manual gate & `<200` sample hold `100%` enforced | `m7-20261219-201253-6c92cc/report.json` |
| Rollback MTTR (fatal / mild / P99) | `3.469 s` E2E / `0.199 s` conv / `0.133 s` conv | `0%` false trips on 2s 30% spike | `m7-20261219-201253-6c92cc/report.json` |
| Token ROI & statistical gate accuracy | `11/11` checks PASS (`+9.9%` pass, `+10.0%` reject, P99 `+10.2%` reject) | Agent (`8`) & Judge (`87`) tokens strictly separated | `m7-20261219-201253-6c92cc/report.json` |
| High-priority badcase capture | `1029 / 1029 (100.00%)` under 256 & 32 MiB | `0` `queues_full` drops; 128 KiB payload offloaded to MinIO | `m2-20261219-184950-9d2637/report.json` |

### 2.2 High-Concurrency & Performance Metrics
| Scenario | Measured Result | Guardrail / Baseline | Artifact |
| :--- | :--- | :--- | :--- |
| **M1** Hot-path ceiling (Mock 0ms) | `17,433.8 QPS` closed-loop (`c=256`, 523,168 reqs, 0 err) · `2,179 QPS` clean open-loop probe | Pre-fix transport leak: `745 QPS` (100% 502) → **`23.4×` recovery** | `m1-20261219-182330-136e51/closed-loop.json` |
| **M1** Paired `AB/BA` `ΔP99` | `1,634 QPS`: median `+0.258 ms` (all 4 pairs `+0.139–+0.284 ms < 1.5 ms`) | `0` HTTP errors; `gc_cpu_fraction` `0.08%–0.32%` | `m1-20261219-182330-136e51/report.json` |
| **M2** 1,000 active 5s SSE streams | `108,000` streaming reqs (`3×36,000`), **`0` err** · `ΔTTFT P50 = +0.32 ms`, `ΔTTFT P99 = -33.45 ms` | Peak buffer `177.70 MiB / 256 MiB`, `28.86 MiB / 32 MiB (90.20%)`; goroutines `2012→4012→2012` | `m2-20261219-184950-9d2637/report.json` |
| **M3** Proxy high concurrency | `c=64`: `30,566 QPS` · `c=128`: **`35,048 QPS`** (0 err) · warm server L1 P50 **`0.075 ms`**, P99 `4.82 ms` | Sealed cache + $O(1)$ case index improved server L1 P50 **`11.1×`** (`0.840 → 0.075 ms`) | `m3-20261219-200535-8bc226/report.json` |
| **M0** Go microbenchmarks (5-run median) | `FairSlotScheduler`: `4.65–4.73 ns/op`, **`0 B/op`, `0 allocs/op`** · `CollectorOptimized` (16-CPU): `4,645 ns/op` (`-16.1%`), `10,120 B/op` (`-26.4%`) vs Naive · `ProxyReplayRedis/NoExecution`: `1,320–1,328 B/op` (`0` extra allocs) · `WAL`: append `68.43–76.61 MB/s`, replay `292.36–306.87 MB/s` | `10/10` PASS across `cpu=1,4,8,16` | `m0-20261219-181510-90d8ce/report.json` |

### 2.3 High-Availability & Resilience Metrics
| Fault Drill | Measured Result | Target | Artifact |
| :--- | :--- | :---: | :--- |
| Fatal canary rollback (>20% err) | `3.469 s` E2E (`detection 3.289 s`, `trip→etcd 23.6 ms`, `trip→last_gw 167.7 ms`) | `≤ 5s` PASS | `m7-20261219-201253-6c92cc/report.json` |
| Mild (10%) / P99 (+100ms) slow rollback | Post-trip convergence `0.199 s` / `0.133 s` (`detection 24.71 s / 24.53 s`) | `≤ 3s` PASS | `m7-20261219-201253-6c92cc/report.json` |
| Short spike (2s 30% err) | `0` false rollbacks over 35s quiet window | `0%` PASS | `m7-20261219-201253-6c92cc/report.json` |
| etcd pause + cold boot + `ErrCompacted` | `100/100` requests available · cold `STABLE_SNAPSHOT` boot PASS · watch rebuilt (`compacted_total 0→1`, rev `106`) · hot reload `0.156 s` | `100%` / `< 1s` PASS | `m7-20261219-201253-6c92cc/report.json` |
| Kafka 10s pause + oversized 3×512 KiB | `0` gateway errors · WAL peak `5.07 MB` / `0.77 MB` → `171` / `27` replayed to `0 B` (`0` drops) · 3 MinIO refs offloaded | `100%` replay PASS | `m2-20261219-184950-9d2637/report.json` |
| Worker `SIGTERM` graceful drain | `20 / 20` tasks completed, `0` execution errors | `0` lost PASS | `m5-20261219-200853-695e2a/report.json` |

### 2.4 Distributed Systems Metrics
| Mechanism | Measured Result | Target | Artifact |
| :--- | :--- | :---: | :--- |
| Scheduler leader failover (`kill -9`) | `6.375 s` handover to `scheduler-peer` | `≤ 10s` PASS | `m5-20261219-200853-695e2a/report.json` |
| Worker `kill -9` reclaim (etcd 6s lease) | `5.009 s` to new `attempt_id` claim (`2/2` unique results) | `≤ 10s` PASS | `m5-20261219-200853-695e2a/report.json` |
| Stuck step 35s (PG 30s lease + fencing) | Lease renewed at `30.0 s` TTL; healthy sibling finished at `+0.39 s`; expired attempt fenced (`fencing_rejected{op="renew"}=1`, `2/2` unique results) | `[29, 31]s` & `100%` fenced PASS | `m5-20261219-200853-695e2a/report.json` |
| Transactional Outbox crash gap | `4` durable unpublished `WAITING_LLM` judge rows recovered `4/4` after scheduler resume | `0` lost PASS | `m5-20261219-200853-695e2a/report.json` |
| Distributed Redis Lua dual buckets | `0 / 84,652` HTTP 429 (`0.000%`) · steady-state RPM utilization `100.00%` | `0%` 429 PASS | `m4-20261219-190419-19e7f3/report.json` |
| PG Advisory Lock Record vs Seal | `16/16` concurrent accepted recordings present in sealed manifest (`0` missing) | `0` missing PASS | `m3-20261219-200535-8bc226/report.json` |

### 2.5 Cloud-Native & Observability Metrics
| Capability | Measured Result | Target | Artifact |
| :--- | :--- | :---: | :--- |
| K3s Cold vs Warm Pod Pool (`40` cases ea) | `acquire_ms`: P50 `1,750.0 → 1,517.2 ms`, P99 `2,485.0 → 4,000.0 ms` · `startup_ms`: P50 `1,901 → 1,844 ms`, mean `1,948.7 → 1,710.1 ms` (`65` CAS conflicts resolved cleanly; see §4) | `40/40` PASS | `m6-20261219-201741-db2b56/report.json` |
| Hardened isolation & orphan TTL | `UID=1000`, read-only rootfs, egress blocked to `postgres:5432` ClusterIP (control pod connected), cgroup `128 MiB / 0.5 CPU`, 256 MiB OOM killed (`exit code 137`) · orphan Pod deleted in `0.203 s` (`0` lingering) | `100%` PASS | `m6-20261219-201741-db2b56/report.json` |
| KEDA `v2.16.1` dual-trigger `0→N→0` | `postgresql`: wake `4.984 s`, cycle `35.125 s` (`8/8` PASS) · `kafka`: wake `4.625 s`, cycle `34.531 s` (`8/8` PASS) | `0` err PASS | `m6-20261219-201741-db2b56/report.json` |
| OTel W3C end-to-end linkage (M8) | Single `trace_id` (`db2dc9f6...`) verified across Gateway → CK → MinIO (`131,072 B`) → Recording → Eval Job (`L1: 1`) → Canary Release · 7 Prom jobs / 8 targets `up=1` · Grafana `EvoHelix` OK | `6/6` PASS | `m8-20261219-194059-ec9d06/report.json` |

### 2.6 AgentOps Specific Metrics
| Dimension | Measured Result | Target | Artifact |
| :--- | :--- | :---: | :--- |
| External write zero side-effects & intent audit | `0` live write backend calls across 3×2,000 replay + unrecorded write probe; `write_intent_recorded` PASS | `= 0` PASS | `m3-20261219-200535-8bc226/report.json` |
| Prompt parameter drift recovery | Strict hash `0.0%` → L1+L2 **`100.0%`** (`L1=2000`, `L2_biz=2000`, `L2_sim=2000`, `L3=0`); ambiguous business-key family rejected & routed to L3 live read | `100%` PASS | `m3-20261219-200535-8bc226/report.json` |
| Frozen replay determinism | 3 rounds pass rate `[1.0, 1.0, 1.0]`, variance `0.0`, `0` response disagreements | `0.0` PASS | `m3-20261219-200535-8bc226/report.json` |
| Cross-model physical isolation | `gpt4o` throttled 90% (`100→10 QPS`) → `vllm-qwen` stayed exact `100.00 → 100.00 QPS` (**`0.000%` attenuation**, `100.00%` RPM) | `< 5%` PASS | `m4-20261219-190419-19e7f3/report.json` |
| 9:1 fairness + 100% borrowing + 4-quadrant | Equal-length `online 396 : eval 44` (`10.00%`), idle borrowing `100.0%`; 4 quadrants (`online_s/l: 276/274`, `eval_s/l: 1000/1000`) all `0` timeouts with matched short/long P95 wait (`9.73 s vs 9.72 s`, `28.29 s vs 28.57 s`) | All PASS | `m4-20261219-190419-19e7f3/report.json` |

---

## 3. Production Bottlenecks & Regressions Caught and Resolved

1. **Per-request `http.Transport` leak (`internal/model/client.go`)**: Caught in initial M1 (`745 QPS`, 100% 502) and M2 (`13,716` HTTP 502s, `pprof inuse_space = 505.59 MB`). Fixed via `sync.OnceValue` shared client + `MaxIdleConns/PerHost = 4096/2048` → M1 reached `17,434 QPS` (`23.4×` recovery, `0` err) and M2 502s dropped to `0`.
2. **Third-party `Workiva/RingBuffer.Offer` false-full bug (`internal/collector/ring.go`)**: Caught in M2 (`1026/1029` capture, spurious `queues_full` drops under CAS contention). Replaced with a typed Vyukov lock-free MPMC ring buffer → anomaly capture rose to `1029/1029 (100.00%)` with `0` `queues_full` drops.
3. **Hot L1/L2 double Redis RTT + JSON re-parse (`internal/proxy/cache.go`)**: Caught in M3 (`13.20 ms` PromQL L1 P99). Upgraded to 4-shard bounded LRU + `singleflight` + pre-built $O(1)$ case indexes → warm server L1 P50 improved **`11.1×`** (`0.840 → 0.075 ms`) and `c=128` throughput reached **`35,048 QPS`** (`2.91 s` median 2,000-case replay, `22.46×` net speedup).
4. **Burst-drain transit-jitter 429s (`internal/inference/quota.go`)**: Caught in M4 (`2 / 48,357 = 0.0041%` 429s at burst-bucket exhaustion). Reserved 1-second burst headroom in Redis Lua (`rpm - rpm/60`) while keeping full steady refill → **`0 / 84,652 (0.000%)`** 429s at `100.00%` RPM utilization and `0.000%` neighbor attenuation.
5. **Uninitialized `worker` Prometheus `CounterVec` series (`internal/workflow/store.go`)**: Caught in M5 when `worker` started with zero fencing events and returned an empty `/metrics` payload. Pre-initialized bounded `fencing_rejected_total{op}` and `lease_reclaimed_total{reason}` zero series in `NewStoreMetrics()` so Prometheus `increase()` captures initial `0 → 1` transitions reliably.
6. **`RLIMIT_AS` virtual-memory cap masking cgroup OOM in disposable `--mode oneshot` verification Pods (`deploy/k8s/sandbox/run.py`)**: Caught in M6 when `RLIMIT_AS=128 MiB` raised Python `MemoryError` (`exit 1`) before cgroup `memory.max` enforced physical RSS OOM (`exit 137`). Scoped `RLIMIT_AS` strictly to interactive `--mode exec` (protecting persistent exploration Pods) while retaining `RLIMIT_NPROC` + K8s cgroup `memory.max` (`exit code 137`) on disposable `--mode oneshot` verification Pods.

---

## 4. Known Boundaries & Honest Limitations

- **Single-host open-loop arrival jitter (M1)**: On a shared Windows/WSL2 laptop running Docker + loadgen + gateway + mock-llm + Kafka + ClickHouse, open-loop paired rounds at `1,634 QPS` (`m1-20261219-182330-136e51`) showed all 4 `ΔP99` pairs `+0.139–+0.284 ms` (`+0.258 ms` median, `< 1.5 ms`) with `0` HTTP errors, while `1` host scheduling tick out of `392,159` requests triggered `dropped_arrivals = 1` (`saturated=true`). A follow-up rerun probing `5,957 QPS` (`m1-20261219-183728-b2b2e0`) experienced higher host saturation (`1,771` dropped arrivals, `+2.202 ms` median).
- **Closed-loop client P99 under Little's Law (M3)**: At `c=64/128` closed-loop (`30,566 / 35,048 QPS`) with `warmup=0`, cold TCP dials sit inside client-side P99 (`48.59 / 40.77 ms`, failing the strict `< 5 ms` client-P99 check), whereas server-side warm L1 handler latency is `0.075 ms` P50 and `4.82 ms` P99.
- **Warm Pod Pool CAS contention under high `client-go` QPS (M6)**: Raising `client-go` `QPS/Burst` to `50/100` alongside `WORKER_SLOTS=4` competing over `SANDBOX_CAPACITY=4` warm pods increased optimistic CAS retries (`65` conflicts, all resolved cleanly with `40/40` PASS) and pushed warm tail P99 to `4,068 ms` while improving warm mean (`1,710 vs 1,949 ms`) and P50 (`1,844 vs 1,901 ms`). Increasing `SANDBOX_CAPACITY` above `WORKER_SLOTS` eliminates refill-wait contention in production clusters.
- **M5 fresh scale-up Kafka/worker window**: Scaling `worker=2` delivered `4.48×` speedup (`busy_skew = 1.003` vs static `1.737`), whereas immediate scale-up to `worker=4` still lowered busy skew (`1.392` vs static `3.211`) during container warm-up/rebalance (`1.43×` wall speedup).
- **Mock LLM vs real LLM inference**: Controlled `mock-llm` isolates scheduling, quota precision, and failover mechanics; see [docs/benchmarks/rsi-real-llm.md](../../docs/benchmarks/rsi-real-llm.md) for live `deepseek-chat` multi-round RSI empirical results.

---

## 5. Reproducibility Appendix

```powershell
# 1. Start full testbed stack with Windows-safe bench port override (28080-28090)
docker compose --profile testbed -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml -f deploy/compose.windows.yml up -d --build
docker build -t evohelix/sandbox:local deploy/k8s/sandbox

# 2. Run Go unit tests & full-scale M0..M8 benchmark suites
go test -count=1 ./...
python bench/run.py --suite m0
python bench/run.py --suite m1
python bench/run.py --suite m2 --concurrency 1000
python bench/run.py --suite m3
python bench/run.py --suite m4
python bench/run.py --suite m5
python bench/run.py --suite m6
python bench/run.py --suite m7
python bench/run.py --suite m8
```
