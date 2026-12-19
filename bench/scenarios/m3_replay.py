import concurrent.futures
import statistics
import time
from .common import counter_diff, parallel


def arguments(case, tool, drift=0):
    args = {"id": case, "query": "find order details", "delay_ms": 200 if tool == "read" else 300}
    if drift:
        args.update(nonce=1, timestamp=12345)
    if drift == 2:
        args["query"] = "retrieve order details"
    if drift == 3:
        del args["id"]
    return args


def call(r, set_id, case, tool, mode="replay", drift=0, occurrence=0):
    args = arguments(case, tool, drift)
    headers = {"X-Replay-Mode": mode, "X-Recording-Set": set_id, "X-Case-ID": case,
               "X-Occurrence": str(occurrence)}
    return r.api("demo-tools" if mode == "direct" else "replay-proxy", "/tools/"+tool, args, headers=headers)


def check_write_intent(r, set_id, case_id):
    writes_before = r.api("demo-tools", "/counts")["write"]
    execution = r.id+"-mock-write"
    write_args = {"id": "unrecorded-write"}
    r.api("replay-proxy", "/tools/write", write_args, headers={
        "X-Replay-Mode": "replay", "X-Recording-Set": set_id, "X-Case-ID": case_id, "X-Execution-ID": execution})
    intents = r.api("replay-proxy", f"/v2/executions/{execution}/writes")
    live_writes = r.api("demo-tools", "/counts")["write"]-writes_before
    r.check("unrecorded_write_mocked", live_writes == 0, delta=live_writes)
    r.check("write_intent_recorded", len(intents) == 1 and intents[0]["tool"] == "write" and
            intents[0]["args"] == write_args and intents[0]["source"] == "mock_write" and live_writes == 0,
            intents=intents, live_writes=live_writes)


def run(r):
    count = 20 if r.args.quick else 2000
    ids = [f"case-{i:06d}" for i in range(count)]
    set_id = r.id+"-frozen"
    def case_run(case, mode, drift=0):
        return [call(r, set_id, case, tool, mode, drift if tool == "read" else 0)
                for tool in ("read", "write")]
    recorded = parallel(ids, lambda c: case_run(c, "record"))
    r.api("replay-proxy", f"/recordings/{set_id}/seal", {})
    sample = min(r.args.serial_sample, count)
    started = time.monotonic()
    for case in ids[:sample]:
        case_run(case, "direct")
    serial = time.monotonic()-started
    started = time.monotonic()
    direct = parallel(ids, lambda c: case_run(c, "direct"))
    direct_s = time.monotonic()-started
    writes = r.api("demo-tools", "/counts")["write"]
    rounds, seconds = [], []
    before = r.metrics("replay-proxy")
    for _ in range(3):
        started = time.monotonic()
        rounds.append(parallel(ids, lambda c: case_run(c, "replay")))
        seconds.append(time.monotonic()-started)
    after = r.metrics("replay-proxy")
    delta_writes = r.api("demo-tools", "/counts")["write"]-writes
    r.raw.update(replay_responses=rounds, direct_responses=direct, proxy_counter_diff=counter_diff(before, after))
    r.report["replay_tiers"] = {key: value for key, value in counter_diff(before, after).items()
                                if key.startswith("evohelix_proxy_requests_total{")}
    pass_rates = [sum(actual == expected for actual, expected in zip(round_, recorded))/count for round_ in rounds]
    r.report.update(serial={"measured_cases": sample, "total_cases": count, "measured_seconds": serial,
        "extrapolated": sample < count, "formula": "measured_seconds * total_cases / measured_cases",
        "estimated_full_seconds": serial*count/sample}, direct_concurrent_seconds=direct_s,
        replay_seconds=seconds, replay_net_speedup=direct_s/statistics.median(seconds),
        parallel_speedup=(serial*count/sample)/direct_s, repeatability_pass_rates=pass_rates,
        repeatability_pass_rate_variance=statistics.pvariance(pass_rates),
        response_disagreement_cases=sum(not (rounds[0][i] == rounds[1][i] == rounds[2][i]) for i in range(count)))
    r.check("zero_external_writes", delta_writes == 0, delta=delta_writes)
    r.check("identical_frozen_responses", rounds[0] == rounds[1] == rounds[2] == recorded)
    before = r.metrics("replay-proxy")
    for drift in (1, 2, 3):
        parallel(ids, lambda c: call(r, set_id, c, "read", drift=drift))
    diff = counter_diff(before, r.metrics("replay-proxy"))
    tiers = {tier: sum(v for k, v in diff.items() if k.startswith("evohelix_proxy_requests_total{") and f'tier="{tier}"' in k)
             for tier in ("L1", "L2_biz", "L2_sim", "L3_live_read", "L3_write_mock")}
    strict_hits = sum(arguments(case, "read") == arguments(case, "read", drift) for case in ids for drift in (1, 2, 3))
    r.report["drift"] = {"strict_hash_hit_rate": strict_hits/(count*3), "strict_hash_reason": "raw argument equality before volatile-field normalization",
                         "normalized_hit_rate": sum(tiers[x] for x in ("L1", "L2_biz", "L2_sim"))/(count*3), "tiers": tiers}
    r.check("drift_recovered", sum(tiers[x] for x in ("L1", "L2_biz", "L2_sim")) == count*3)
    check_write_intent(r, set_id, ids[0])
    # Same business identity, two distinct exact families: a third query must use live read.
    ambiguous = r.id+"-ambiguous"
    for query in ("alpha", "beta"):
        r.api("replay-proxy", "/tools/read", {"id": "same", "query": query}, headers={
            "X-Replay-Mode": "record", "X-Recording-Set": ambiguous, "X-Case-ID": "ambiguous"})
    r.api("replay-proxy", f"/recordings/{ambiguous}/seal", {})
    before = r.api("demo-tools", "/counts")["read"]
    r.api("replay-proxy", "/tools/read", {"id": "same", "query": "gamma"}, headers={
        "X-Replay-Mode": "replay", "X-Recording-Set": ambiguous, "X-Case-ID": "ambiguous"})
    r.check("ambiguous_family_live_read", r.api("demo-tools", "/counts")["read"] == before+1)
    for concurrency in (64, 128):
        result = r.load("replay", f"proxy-{concurrency}", url="http://replay-proxy:8084", concurrency=concurrency,
                        requests=count*3, case_count=count, set=set_id, mode="replay", tool="read")
        r.check(f"proxy-{concurrency}-latency", result["errors"] == 0 and result["latency_ms"]["p99"] < 5)
    r.prom('histogram_quantile(0.99, sum by (le,tier) (rate(evohelix_proxy_latency_ms_bucket[5m]))) '
           'and on (tier) (sum by (tier) (rate(evohelix_proxy_latency_ms_count[5m])) > 0)')
    # Seal competes with actual in-flight recording transactions. Accepted writes must be present.
    race_set = r.id+"-seal-race"
    accepted = []
    def record_case(i):
        case = f"race-{i}"
        try:
            call(r, race_set, case, "read", "record")
            accepted.append(case)
        except RuntimeError as error:
            if "HTTP 409" not in str(error):
                raise
    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
        futures = [pool.submit(record_case, i) for i in range(32)]
        r.wait(lambda: len(accepted) >= 4, "concurrent recordings started committing", timeout=10, interval=.02)
        r.api("replay-proxy", f"/recordings/{race_set}/seal", {})
        for future in futures:
            future.result()
    before = r.api("demo-tools", "/counts")["read"]
    for case in accepted:
        call(r, race_set, case, "read")
    r.check("concurrent_record_seal_no_missing", bool(accepted) and r.api("demo-tools", "/counts")["read"] == before,
            accepted_cases=accepted)
