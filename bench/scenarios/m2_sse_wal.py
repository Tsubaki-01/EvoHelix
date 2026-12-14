import concurrent.futures
import json
import time
import uuid
from .common import metric, mock_env, sql


def captured(r, ids):
    total = 0
    for offset in range(0, len(ids), 500):
        text = r.ck("SELECT uniqExact(trace_id) FROM traces WHERE trace_id IN ("+
                    ",".join(sql(x) for x in ids[offset:offset+500])+")")
        total += int(text.strip())
    return total


def run(r):
    duration, warmup = (25, 5) if r.args.quick else (180, 20)
    concurrency = min(32, r.args.concurrency) if r.args.quick else r.args.concurrency
    r.configure({"mock-llm": mock_env("1000ms", "2000ms"), "gateway": {
        "ROUTING_ENABLED": "0", "PPROF_ADDR": ":6060", "SLOW_THRESHOLD": "6s"}})
    results = {}
    for mode, budget in (("off", 256<<20), ("optimized", 256<<20), ("optimized", 32<<20)):
        label = f"{mode}-{budget}"
        r.configure({"gateway": {"COLLECTOR_MODE": mode, "COLLECTOR_BUDGET_BYTES": budget}})
        r.load("sse", label+"-warmup", concurrency=concurrency, duration=f"{warmup}s", warmup="0s", payload_bytes=65536, seed=29)
        before = r.metrics("gateway")
        counts = {"before": r.goroutines()}
        for kind in ("heap", "goroutine"):
            r.profile(kind, label+"-before")
        timeline = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(r.load, "sse", label, concurrency=concurrency, duration=f"{duration}s",
                                 warmup="0s", payload_bytes=65536, seed=29)
            time.sleep(2)
            counts["during"] = r.goroutines()
            for kind in ("heap", "goroutine"):
                r.profile(kind, label+"-during")
            if mode == "optimized":
                with r.paused("kafka"):
                    for _ in range(10):
                        timeline.append({"at": time.time(), "metrics": r.metrics("gateway")})
                        time.sleep(1)
            result = future.result()
        after = r.metrics("gateway")
        time.sleep(2)
        counts["after"] = r.goroutines()
        r.raw.setdefault("goroutines", {})[label] = counts
        r.check(label+"_goroutines_drained", counts["after"] <= counts["before"]+max(10, concurrency*.05), counts=counts)
        for kind in ("heap", "goroutine"):
            r.profile(kind, label+"-after")
        results[label] = result
        r.raw.setdefault("wal_timelines", {})[label] = timeline
        r.check(label+"_main_path", result["errors"] == 0)
        if mode == "optimized":
            ids = result["anomaly_trace_ids"]
            if not ids:
                raise RuntimeError("workload produced no anomaly traces")
            deadline = time.monotonic()+180
            count = captured(r, ids)
            while count != len(ids) and time.monotonic() < deadline:
                time.sleep(.2)
                count = captured(r, ids)
            r.check(label+"_capture", count == len(ids), expected=len(ids), captured=count)
            r.wait(lambda: metric(r.metrics("gateway"), "evohelix_collector_wal_bytes") == 0,
                   "WAL completely replayed", timeout=180)
            final = r.metrics("gateway")
            r.check(label+"_wal_buffered", max(metric(x["metrics"], "evohelix_collector_wal_bytes") for x in timeline)>0)
            r.check(label+"_wal_replayed", metric(final, "evohelix_collector_replayed_total") >
                    metric(before, "evohelix_collector_replayed_total"))
            r.check(label+"_memory_budget", metric(after, "evohelix_collector_peak_bytes") <= budget)
            r.check(label+"_high_wal_zero_drop", metric(final, "evohelix_collector_wal_dropped_total", priority="high") ==
                    metric(before, "evohelix_collector_wal_dropped_total", priority="high"))
            r.check(label+"_all_wal_replayed_without_eviction", metric(final, "evohelix_collector_wal_dropped_total") ==
                    metric(before, "evohelix_collector_wal_dropped_total"),
                    replayed_records=metric(final, "evohelix_collector_replayed_total")-metric(before, "evohelix_collector_replayed_total"),
                    remaining_wal_bytes=metric(final, "evohelix_collector_wal_bytes"))
            if budget == 32<<20:
                r.check("watermark_sampling_triggered", metric(final, "evohelix_collector_sampled_out_total") >
                        metric(before, "evohelix_collector_sampled_out_total"))
                r.report["watermark_peak_fraction"] = metric(final, "evohelix_collector_peak_bytes")/budget
                for fraction in (.6, .7, .9):
                    r.check(f"watermark_{fraction}_reached", r.report["watermark_peak_fraction"] >= fraction)
    delta = results[f"optimized-{256<<20}"]["ttft_ms"]["p99"]-results[f"off-{256<<20}"]["ttft_ms"]["p99"]
    r.report.update(delta_ttft_p99_ms=delta, active_request_workers=concurrency)
    r.check("ttft_overhead", delta < 1.5)
    check_oversized(r)


def check_oversized(r):
    # The gateway captures request inputs. Tool response bodies stay with the agent.
    inputs = {uuid.uuid4().hex: "x"*(size << 10) for size in (128, 256, 512)}
    for trace, payload in inputs.items():
        tools = [{"name": "read", "args": {"id": "failed", "fail": True}}]
        if len(payload) == 512 << 10:
            tools += [{"name": "read", "args": {"id": f"large-{i}", "size": 512 << 10}} for i in range(2)]
        r.api("gateway", "/v1/agent", {"session_id": r.id+"-oversized", "input": payload, "tools": tools},
              headers={"traceparent": f"00-{trace}-0123456789abcdef-01"})
    r.wait(lambda: captured(r, list(inputs)) == len(inputs), "oversized events ingested")
    ids = ",".join(map(sql, inputs))
    rows = json.loads(r.ck(f"SELECT trace_id,input_ref FROM traces WHERE trace_id IN ({ids}) "
                           "AND event_type='request_finished' FORMAT JSON"))["data"]
    r.raw["oversized"] = rows
    refs = {row["trace_id"]: row["input_ref"] for row in rows}
    r.check("oversized_offload", all(refs.get(trace) and r.object(refs[trace]) == payload.encode()
                                     for trace, payload in inputs.items()))
    sentinel = uuid.uuid4().hex
    r.api("gateway", "/v1/agent", {"session_id": r.id+"-after-oversized", "input": "normal request",
          "tools": [{"name": "read", "args": {"fail": True}}]},
          headers={"traceparent": f"00-{sentinel}-0123456789abcdef-01"})
    r.wait(lambda: captured(r, [sentinel]) == 1, "normal priority-high trace after oversized event")
    r.check("oversized_did_not_block_following_trace", True, trace_id=sentinel)
