import concurrent.futures
import statistics
from .common import counter_diff, metric, mock_env


def run(r):
    r.configure({"mock-llm": mock_env(), "gateway": {"ROUTING_ENABLED": "0", "PPROF_ADDR": ":6060", "COLLECTOR_MODE": "off"}})
    duration, warmup = (5, 2) if r.args.quick else (30, 20)
    common = dict(concurrency=256, duration=f"{duration}s", warmup=f"{warmup}s", payload_bytes=1024, seed=19)
    ceiling = r.load("hotpath", "closed-loop", rate=0, **common)
    clean = []
    # Bracket the open-loop clean rate; do not equate closed-loop QPS with clean arrivals.
    for i, fraction in enumerate((.25, .5, .75, .9, 1.0)):
        result = r.load("hotpath", f"probe-{i}", rate=max(1, int(ceiling["achieved_qps"]*fraction)), **common)
        if result["dropped_arrivals"] == 0 and result["errors"] == 0:
            clean.append(result["target_qps"])
    probe_rate = max(1, int(ceiling["achieved_qps"]*.25))
    while not clean and probe_rate > 1:
        probe_rate = max(1, probe_rate//2)
        result = r.load("hotpath", f"probe-lower-{probe_rate}", rate=probe_rate, **common)
        if result["dropped_arrivals"] == 0 and result["errors"] == 0:
            clean.append(result["target_qps"])
    if not clean:
        raise RuntimeError("no clean open-loop rate found")
    rate = max(1, int(max(clean)*.75))
    pairs = []
    for index, order in enumerate(("AB", "BA", "AB", "BA")):
        pair = {}
        for variant in order:
            label = f"pair-{index}-{variant}"
            r.configure({"gateway": {"COLLECTOR_MODE": "off" if variant == "A" else "optimized"}})
            r.load("hotpath", label+"-warmup", rate=rate, **{**common, "warmup": "0s", "duration": f"{warmup}s", "seed": 100+index})
            before = r.metrics("gateway")
            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                load = pool.submit(r.load, "hotpath", label, rate=rate, **{**common, "seed": 100+index, "warmup": "0s"})
                profile = pool.submit(r.profile, "profile", label, min(30, duration))
                result = load.result()
                profile.result()
            r.profile("allocs", label)
            after = r.metrics("gateway")
            diffs = counter_diff(before, after)
            result["metrics_diff"] = diffs
            result["alloc_bytes_per_completed"] = (metric(after, "evohelix_gateway_alloc_bytes_total")-
                metric(before, "evohelix_gateway_alloc_bytes_total"))/result["completed"]
            result["gc_cpu_fraction"] = metric(after, "evohelix_gateway_gc_cpu_fraction")
            result["heap_bytes"] = metric(after, "evohelix_gateway_heap_bytes")
            if variant == "B":
                result["collector_peak_bytes"] = metric(after, "evohelix_collector_peak_bytes")
            pair[variant] = result
            saturated = (result["dropped_arrivals"] > 0 or result["achieved_qps"] < rate*.95 or
                         result["cpu_capacity_fraction"] >= .85)
            r.report["saturated"] |= saturated
            r.check(label+"_clean", not saturated and result["errors"] == 0)
        pairs.append({"order": order, "delta_p99_ms": pair["B"]["latency_ms"]["p99"]-pair["A"]["latency_ms"]["p99"], **pair})
    deltas = [p["delta_p99_ms"] for p in pairs]
    r.raw["pairs"] = pairs
    r.report.update(clean_probe_max_qps=max(clean), steady_target_qps=rate,
                    delta_p99_ms={"pairs": deltas, "median": statistics.median(deltas), "range": [min(deltas), max(deltas)]})
    r.check("all_pairs_under_1_5ms", all(x < 1.5 for x in deltas))
