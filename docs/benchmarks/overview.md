# Benchmark & Chaos Verification Overview (`M0 – M8`)

EvoHelix validates every architectural claim—throughput, latency overhead, memory safety, determinism, rate-limit precision, crash recovery, container hardening, autoscaling, and trace linkage—through an automated **9-suite benchmark & chaos harness** (`bench/run.py`).

All figures summarized here are directly audited from full-scale (`full_scale: true`, non-`--quick`) archived runs of the infrastructure baseline (`M0–M8`), supplemented by host microbenchmarks and live Go+Python closed-loop integration tests (`go test -race -count=1 ./...`, `TestDoubleSPI`, `TestEndToEndRSIClosedLoop`, `internal/arch_test.go`, `deploy/k8s/sandbox`, `sdk/python/tests`, `examples/`). For raw container artifact links, exact JSON paths, and `pprof` dumps, see the [Audited Benchmark & Chaos Report (`M0–M8`)](../../bench/results/REPORT.md).

---

## 1. Testbed & Methodology

| Parameter | Audited Baseline |
| :--- | :--- |
| **Host Machine** | Windows `10.0.26200` · Intel Core i7-13650HX (14 cores / 20 threads) · 31.71 GiB RAM |
| **Docker & Linux Runtime** | Docker Engine `29.8.2` (WSL2: 20 CPUs, 9.71 GiB RAM), `ulimit -n = 65536`, `evohelix_default` bridge network |
| **Kubernetes / KEDA (`M6`)** | Single-node K3s `v1.32.4-k3s1` + KEDA `v2.16.1` |
| **Observability** | Prometheus `v3.2.1` (`1s` scrape) + Grafana `v11.5.2` (15-panel `EvoHelix` dashboard) |
| **Load Generator** | Zero-dependency Go stdlib `bench/loadgen` cross-compiled (`CGO_ENABLED=0 GOOS=linux GOARCH=amd64`) and run inside `alpine:3.22` on `evohelix_default` to eliminate host-bridge NAT bottlenecks |
| **Paired Design** | Overhead tests (`M1`) use paired `AB/BA` counter-seeded rounds; replay speedups (`M3`) use identical frozen datasets and 3-round determinism checks |

---

## 2. Six-Dimension Audited KPI Summary

### 2.1 High-Concurrency & Performance (`M0`, `M1`, `M2`, `M3`)

| Suite | Benchmark Scenario | Audited Result | Guardrail / Comparison |
| :---: | :--- | :--- | :--- |
| **M0** | Core Go microbenchmarks (5-run median, `cpu=1,4,8,16`) | `FairSlotScheduler`: **`5.01–5.24 ns/op`, `0 B/op`, `0 allocs/op`**<br/>`CollectorOptimized` (16-CPU): `2,901 ns/op` (`-30.6%`), `10,067 B/op` (`-26.1%`) vs Naive<br/>`WAL`: append `97.3–101.5 MB/s`, replay `346.7–390.7 MB/s` | `10/10` PASS |
| **M1** | Gateway hot-path ceiling (Mock 0ms) & paired `AB/BA` collector overhead | **`17,030.6 QPS`** closed-loop (`c=256`, `511,082` reqs, `0` err)<br/>Paired `ΔP99`: **`+0.330 ms`** median at `1,235 QPS` (`+0.181 ms` at `3,020 QPS`; `+0.948 ms` at `6,386 QPS`) | `22.9×` recovery vs pre-fix transport leak (`745 QPS`); `gc_cpu_fraction 0.13%–0.64%` |
| **M2** | 1,000 concurrent 5s SSE streams (`3×36,000` reqs) | `108,000` streaming reqs, **`0` err**<br/>`ΔTTFT P50 = +0.75 ms`, `ΔTTFT P99 = -164.8 ms`<br/>Peak buffer: `176.27 / 256 MiB`, `28.86 / 32 MiB (90.20%)` | Goroutines returned cleanly (`2038 → 4038 → 2036`); **`1,029 / 1,029 (100.00%)`** anomaly capture |
| **M3** | Replay Proxy throughput & 2,000-case regression wall time | **`21,305 QPS`** at `c=128` (`0` err); warm server L1 P50 **`0.077 ms`** (`99.95% < 1 ms`)<br/>2,000-case wall time: **`4.20 s`** median (16-way replay) | **`249.4×`** vs `1,048.12 s` serial baseline; **`15.52×`** replay net speedup vs 16-way direct (`65.22 s`) |

### 2.2 High-Availability, Distributed Consensus & Chaos (`M2`, `M3`, `M4`, `M5`, `M7`)

| Suite | Fault / Chaos Drill | Audited Result | Target |
| :---: | :--- | :--- | :---: |
| **M2** | Kafka 10s pause + 3×512 KiB oversized payloads | `0` gateway errors; WAL peak `1.20 MB` / `0.54 MB` → `100%` replayed to `0 B` (`0` drops); 3 MinIO refs offloaded | `100%` PASS |
| **M3** | Concurrent Record vs. Seal (PG Advisory Lock) | `16/16` accepted concurrent recordings present in sealed manifest (`0` missing) | `0` missing |
| **M4** | Redis Lua continuous dual RPM/TPM buckets | **`0 / 83,495` (`0.000%`)** HTTP 429s; steady-state RPM utilization **`99.98%–99.99%`** | `0%` 429 |
| **M5** | Scheduler `kill -9` leader failover | **`5.140 s`** handover to `scheduler-peer` | `<= 10s` |
| **M5** | Worker `kill -9` reclaim (etcd 6s lease) | **`4.499 s`** to new `attempt_id` claim (`2/2` unique results) | `<= 10s` |
| **M5** | Stuck step 35s (PG 30s lease + Fencing CAS) | Reclaimed at **`30.734 s`**; late write fenced (`RowsAffected=0`, `fencing_rejected{op="advance"}=1`) | `100%` fenced |
| **M5** | Transactional Outbox crash gap & `SIGTERM` drain | `4/4` unpublished `WAITING_LLM` rows recovered; `20/20` `SIGTERM` tasks drained with `0` errors | `0` lost |
| **M7** | Dual-path canary rollback & false-trip immunity | Fatal (`>20%` err): **`3.735 s` E2E** (`trip→etcd 16.7 ms`, `trip→last_gw 202 ms`)<br/>Slow mild/P99 convergence: **`0.438 s` / `0.380 s`**<br/>2s 30% spike: **`0` false rollbacks** over 35s window | `<= 5s` / `<= 3s` / `0%` |
| **M7** | etcd pause + cold `STABLE_SNAPSHOT` boot + `ErrCompacted` | `100/100` requests served during etcd pause; cold boot PASS; watch rebuilt cleanly (`compacted_total 0→1`); hot reload `0.266 s` | `100%` / `< 1s` |

### 2.3 AgentOps, Cloud-Native & Observability (`M3`, `M4`, `M6`, `M7`, `M8`)

| Suite | Capability | Audited Result |
| :---: | :--- | :--- |
| **M3** | Replay safety, drift recovery & determinism | **`0`** live write calls; drift recovery `0.0% → 100.0%` (`L1=2000`, `L2_biz=2000`, `L2_sim=2000`, `L3=0`); 3-round variance **`0.0`** |
| **M4** | Cross-model isolation & 9:1 fair scheduling | `gpt4o` throttled 90% → `vllm-qwen` attenuation **`-0.011%`**; equal contention `414:46` (`10.00%` eval); **`100.0%`** idle borrowing; 4 quadrants `0` timeouts |
| **M6** | K3s Warm Pod Pool, hardening & KEDA `0→N→0` | `acquire_ms` P50 **`1,967.7 → 450.0 ms` (`4.37×`)** (uncontested mean `118.8 ms`); `UID=1000`, RO rootfs, egress blocked, 256 MiB OOM `exit 137`, orphan reaped in **`0.672 s`**; KEDA wake `4.906 s` (PG) / `3.125 s` (Kafka) |
| **M7** | Paired offline gate & Token ROI accuracy | `11/11` checks PASS (`+9.9%` pass, `+10.0%` reject); Agent (`18`) & Judge (`42`) tokens strictly isolated; `100%` session stickiness |
| **M8** | End-to-end W3C OTel trace linkage | Single `trace_id` verified end-to-end across Gateway → ClickHouse → MinIO (`131,072 B`) → Recording → Eval Job (`L1: 1`) → Canary Release |

### 2.4 Host Microbenchmarks & Go+Python Closed-Loop Verification

Measured directly on the same host (`Intel Core i7-13650HX`, `go1.27.4 windows/amd64`, 3-run median) and under Linux WSL `-race`:

| Verification | Scope | Measured Result |
| :--- | :--- | :--- |
| **Replay Proxy Redis State (`BenchmarkProxyReplay*`)** | `L1` baseline vs. `RedisStateStore` (`NoExecution`, `Miss`, `Hit`) | `L1`: `2,309 ns/op`, `1,329 B/op`, `26 allocs/op`<br/>`Redis/NoExecution`: **`1,329 B/op`, `26 allocs/op`** (`0` Redis calls, `0` extra allocs)<br/>`Redis/Miss` (`HMGET`): `10,734 ns/op`, `2,708 B/op`, `65 allocs/op` (no base clone)<br/>`Redis/Hit` (`HMGET` + merge): `13,088 ns/op`, `3,958 B/op`, `89 allocs/op` |
| **Inference & Collector Microbenchmarks** | `FairSlotSchedulerChoose`, `CollectorOptimized`, `WALReplay` | `FairSlotSchedulerChoose`: **`4.73 ns/op`, `0 B/op`, `0 allocs/op`**<br/>`CollectorOptimized`: `3,602 ns/op` (`10,468 B/op`) vs `Naive` `4,271 ns/op` (`13,814 B/op`)<br/>`WALReplay`: **`393.32 MB/s`** median |
| **End-to-End Go + Python RSI Loop (`TestEndToEndRSIClosedLoop`)** | Real Python `sdk/python` agent & optimizer subprocesses + Go `mockllm`, `inference.Proxy`, 2-replica `proxy.Service`, `benchmark.Service`, `sandbox.SessionRouter`, `eval.Engine`, statistical & sealed gates | `0.62 s` under `-race` (`0` races): Judge calibration (`κ = 1.00`, `VetoFNR = 0`, `LengthBias = 0`) → direct `/v1/embeddings` (`Bus == nil`, 64-dim) cross-window dedup (`0` train/eval leaks, 2 Greedy Centroid clusters) → 4 evolution rounds (`v1-noisy` rejected `p = 0.3813`, `v2-overfit` rejected `REJECTED_OVERFIT`, `v3-unsafe` rejected `REJECTED_SAFETY`, `v4-generalized` promoted `p = 0.0005`, `READY_FOR_CANARY`) → immutable lineage & Pareto frontier |

*(Note: Containerized `M1–M8` cluster numbers in Sections 2.1–2.3 reflect the last full-scale Docker/K3s run; re-run `python bench/run.py --suite all` whenever Docker Desktop and K3s are active to refresh containerized cluster baselines.)*

---

## 3. Production Bottlenecks Caught & Resolved by Benchmarking

Running full-scale stress suites uncovered four genuine production bottlenecks, each resolved in code and re-verified:

1. **Per-request `http.Transport` leak (`internal/model/client.go`):** Exposed in initial `M1` (`745 QPS`, 100% 502) and `M2` (`13,716` 502s, `505.59 MB` heap). Fixed via `sync.OnceValue` shared client with `MaxIdleConns=4096` / `MaxIdleConnsPerHost=2048` → `17,031 QPS` (`22.9×` recovery), `0` 502s, `6×–11×` lower `bufio` heap.
2. **Third-party `Workiva/RingBuffer.Offer` false-full drops (`internal/collector/ring.go`):** Exposed in `M2` (`1026/1029` capture with spurious `queues_full` drops under CAS contention). Replaced with a 64-line typed Vyukov sequence ring buffer → `1029/1029 (100.00%)` capture and `0` `queues_full` drops.
3. **Hot L1/L2 double Redis RTT + JSON re-parse (`internal/proxy/replay.go`):** Exposed in `M3` high-concurrency runs (`13.20 ms` L1 P99). Added immutable sealed-set `sync.Map` caching inside `cachedManifest` → warm server L1 P50 dropped **`11×`** (`0.840 → 0.077 ms`) and `c=128` throughput rose `+31.6%` to `21,305 QPS`.
4. **Burst-drain transit-jitter HTTP 429s (`internal/inference/quota.go`):** Exposed in `M4` (`2 / 48,357` 429s right as initial burst tokens drained). Added 1-second burst headroom in the Redis Lua script (`rpm - rpm/60`) while keeping full steady refill → **`0 / 83,495 (0.000%)`** 429s at `99.98%–99.99%` RPM utilization.

---

## 4. Honest Limitations & Scope Boundaries

- **Single-host WSL2 open-loop jitter (`M1`):** Co-locating Docker, loadgen, gateway, mock-llm, Kafka, and ClickHouse on one laptop occasionally introduces OS scheduling ticks (`2` dropped arrival ticks out of `296,400` requests at `1,235 QPS`) even though `0` HTTP errors occurred and all 4 paired `ΔP99` values stayed `< 0.45 ms`.
- **Closed-loop Little's Law client P99 (`M3`):** At `c=128` (`21,305 QPS`, `warmup=0`), cold TCP dials sit inside client-side P99 (`44.66 ms`), whereas warm server-side L1 handler latency is `< 0.1 ms` for `98.0%` of calls (`< 1.0 ms` for `99.95%`).
- **Mock LLM vs. real GPU engines:** Controlled `mock-llm` isolates scheduling, quota precision, and failover mechanics cleanly; real GPU backends (vLLM / SGLang) introduce KV-cache queueing variance that makes EvoHelix's per-model Kafka isolation and fair slots even more impactful in production.

---

## 5. Reproducing the Suites

```bash
# 1. Start the full local testbed stack (add -f deploy/compose.windows.yml on Windows)
docker compose --profile testbed -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml up -d --build

# 2. Verify Go unit, AST architecture, Double-SPI & Go+Python RSI tests, and Python suites
go test -race -count=1 ./...
python -m unittest discover -s deploy/k8s/sandbox -p "test_*.py" -v
python -m unittest discover -s sdk/python/tests -p "test_*.py" -v
python -m unittest discover -s examples -p "test_*.py" -v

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
```
