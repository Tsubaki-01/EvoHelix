import base64
import concurrent.futures
import datetime
import json
import threading
import time
import zlib
from .common import cases, metric, mock_env, parallel, sql


def etcd(r, *args):
    return r.command(["docker", "exec", "evohelix-etcd-1", "etcdctl", *args])


def state(r, release_id):
    return r.api("release-controller", "/releases/"+release_id)


def create(r, label, primary="avg_agent_tokens", options=None):
    version = r.dataset(label, cases(100))
    candidate = version+"-candidate"
    route = json.loads(etcd(r, "get", "/evohelix/config/route", "-w", "json"))
    parent = json.loads(base64.b64decode(route["kvs"][0]["value"]))["stable_version"] if route.get("kvs") else "stable"
    config = json.loads(etcd(r, "get", "/evohelix/config/versions/"+parent, "-w", "json"))
    parent_model = json.loads(base64.b64decode(config["kvs"][0]["value"]))["model"]
    r.put_config(candidate, model=parent_model)
    release = r.api("release-controller", "/releases", {"dataset_version": version, "parent_version": parent,
        "config_version": candidate, "primary_metric": primary,
        "options": options or {"observe_seconds": 10, "min_samples": 200, "manual_at": 25, "consecutive": 2,
                                "error_tolerance": .01, "latency_tolerance": .1}})["release_id"]
    return release, parent, candidate


def fixture_results(r, release_id, *, base_pass=100, cand_pass=100, tokens=900, errors=0, latency=500):
    release = state(r, release_id)
    for job in (release["baseline_job_id"], release["candidate_job_id"]):
        r.wait(lambda: r.api("scheduler", "/jobs/"+job)["status"] == "RUNNING", "fixture task expansion")
    statements = ["BEGIN;"]
    for job, passed, cost, failures, ms in ((release["baseline_job_id"], base_pass, 1000, 0, 500),
                                           (release["candidate_job_id"], cand_pass, tokens, errors, latency)):
        statements.append(f"UPDATE eval_jobs SET status='COMPLETED' WHERE job_id={sql(job)};")
        statements.append(f"UPDATE eval_tasks SET status='SUCCEEDED',worker_id=NULL,lease_expire_at=NULL WHERE job_id={sql(job)};")
        statements.append(f"INSERT INTO eval_results (job_id,case_id,attempt_id,passed,tool_call_count,tool_error_count,latency_ms,token_usage) SELECT {sql(job)},'case-'||lpad(i::text,6,'0'),1,i<{passed},1,CASE WHEN i<{failures} THEN 1 ELSE 0 END,{ms},{cost} FROM generate_series(0,99) AS i;")
    statements.append("COMMIT;")
    r.pg("\n".join(statements))
    r.event("gate_fixture_inserted", release_id=release_id, base_pass=base_pass, cand_pass=cand_pass,
            tokens=tokens, errors=errors, latency=latency)


def gate_boundaries(r):
    matrix = [
        ("cost-down", "avg_agent_tokens", {}, True),
        ("quality-tie", "pass_rate", {}, False),
        ("quality-loss", "avg_agent_tokens", {"cand_pass": 99}, False),
        ("tool-error", "avg_agent_tokens", {"errors": 1}, False),
        ("p99-up", "avg_agent_tokens", {"latency": 551}, False),
        ("cost-9-9", "pass_rate", {"base_pass": 98, "cand_pass": 99, "tokens": 1099}, True),
        ("cost-10", "pass_rate", {"base_pass": 98, "cand_pass": 99, "tokens": 1100}, False)]
    r.compose("stop", "worker")
    try:
        for name, primary, values, accept in matrix:
            release, _, _ = create(r, name, primary)
            fixture_results(r, release, **values)
            def evaluated():
                current = state(r, release)
                return current if current["gate_result"].get("status") else None

            row = r.wait(evaluated, "offline gate evaluated")
            gate = row["gate_result"]
            r.raw.setdefault("gate_boundaries", []).append(row)
            r.check(name, (gate["status"] == "READY_FOR_CANARY") == accept, result=gate)
            # Retire only this fixture, so successful boundary rows cannot start a later rollout.
            r.pg(f"UPDATE config_releases SET status='BENCH_FIXTURE_COMPLETE' WHERE release_id={sql(release)};")
    finally:
        r.compose("up", "-d", "--no-deps", "worker")
    for label, threshold, expected_pass in (("default", None, False), ("explicit-zero", 0, True)):
        oracle = {"rubric": "exact expected answer", "expected": "never-returned-marker", "model": "gpt4o"}
        if threshold is not None:
            oracle["threshold"] = threshold
        dataset = [{"case_id": "judge", "input": "x", "oracle": oracle}]
        version = r.dataset("judge-"+label, dataset)
        job = r.job(r.submit(version))
        result = job["results"][0]
        r.check("judge-"+label, result["judge_score"] == 0 and result["passed"] == expected_pass, result=result)
    for threshold in (-.1, 1.1):
        r.api("scheduler", "/datasets/"+r.id+"-invalid-"+str(threshold), {"cases": [{"case_id": "invalid",
            "input": "x", "oracle": {"rubric": "test", "threshold": threshold}}]}, method="PUT", expected=400)
        r.check("judge-range-"+str(threshold), True)


class Traffic:
    def __init__(self, r, release_id):
        self.r, self.release = r, release_id
        self.stop = threading.Event()
        self.failure_rate, self.delay_ms = 0., 0
        self.ratio = 5
        self.rows = []
        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=32)
        self.futures = []

    def start(self):
        self.futures = [self.pool.submit(self.worker, i) for i in range(32)]
        return self

    def worker(self, worker):
        # Balanced cohorts deliberately provide >=50 candidate samples/s even at 5% routing.
        index = worker
        candidate = worker%2 == 0
        while not self.stop.is_set():
            session = f"bench-route-{index}"
            index += 32
            if (zlib.crc32(session.encode())%100 < self.ratio) != candidate:
                continue
            fail = candidate and (index%1000)/1000 < self.failure_rate
            body = {"session_id": session, "input": "x", "stream": False,
                    "tools": [{"name": "read", "args": {"id": "canary", "fail": fail,
                                "delay_ms": self.delay_ms if candidate else 0}}]}
            service = "gateway" if (worker//2)%2 else "gateway-b"
            _, headers = self.r.api(service, "/v1/agent", body, with_headers=True)
            self.rows.append({"at": time.time(), "service": service, "session": session,
                "stage": headers["x-stage"], "version": headers["x-config-version"],
                "revision": headers["x-route-revision"], "cohort": headers["x-cohort"], "injected_failure": fail})

    def close(self):
        self.stop.set()
        self.pool.shutdown(wait=True)
        for future in self.futures:
            future.result()
        self.r.raw.setdefault("canary_traffic", {})[self.release] = self.rows


def ready_release(r, label, options=None):
    r.compose("stop", "worker")
    try:
        release, parent, candidate = create(r, label, options=options)
        fixture_results(r, release)
        r.wait(lambda: state(r, release)["status"] == "CANARY" and state(r, release)["started_at"], "5% route converged")
        return release, parent, candidate
    finally:
        r.compose("up", "-d", "--no-deps", "worker")


def convergence(r, release_id, version):
    seen = {}
    def poll():
        release = state(r, release_id)
        revision = release["applied_revision"]
        if revision is None:
            return False
        for service in ("gateway", "gateway-b"):
            _, headers = r.api(service, "/v1/agent", {"session_id": "convergence", "input": "x"}, with_headers=True)
            if headers["x-config-version"] == version and int(headers["x-route-revision"]) == revision:
                seen.setdefault(service, r.event("gateway_converged", service=service, headers=headers))
        return len(seen) == 2
    r.wait(poll, "both gateways confirm version and route revision", timeout=15, interval=.05)
    return max(seen.values(), key=lambda x: x["monotonic"])


def rollout(r):
    release, parent, candidate = ready_release(r, "stepped")
    time.sleep(12)
    r.check("insufficient_samples_hold", state(r, release)["canary_ratio"] == 5)
    traffic = Traffic(r, release).start()
    try:
        time.sleep(12)
        r.check("manual_gate_hold", state(r, release)["canary_ratio"] == 5)
        r.api("release-controller", f"/releases/{release}/promote", {"expected_stage": 5})
        for ratio in (25, 50):
            r.wait(lambda: state(r, release)["canary_ratio"] >= ratio and state(r, release)["started_at"], f"canary {ratio}% converged", timeout=120)
            traffic.ratio = ratio
            r.event("canary_stage", ratio=ratio)
            # Same sessions, both gateways, repeated within a fixed stage.
            versions = {}
            for _ in range(2):
                for session in ("session-1", "session-2", "session-3"):
                    for service in ("gateway", "gateway-b"):
                        _, headers = r.api(service, "/v1/agent", {"session_id": session, "input": "x"}, with_headers=True)
                        versions.setdefault(session, set()).add(headers["x-config-version"])
            r.check(f"stickiness-{ratio}", all(len(x) == 1 for x in versions.values()))
        r.wait(lambda: state(r, release)["status"] == "ACTIVE", "100% rollout", timeout=120)
        convergence(r, release, candidate)
        r.check("stepped_5_25_50_100", {x["target"]["canary_ratio"] for x in state(r, release)["history"]}.issuperset({5, 25, 50}))
    finally:
        traffic.close()


def rollback(r, label, failure, delay, spike=False):
    options = {"observe_seconds": 300, "min_samples": 200, "manual_at": 25, "consecutive": 2,
               "error_tolerance": .01, "latency_tolerance": .1}
    release, parent, _ = ready_release(r, label, options)
    traffic = Traffic(r, release).start()
    try:
        time.sleep(5)
        injected = r.event("t_inject", release=release, failure_rate=failure, delay_ms=delay)
        traffic.failure_rate, traffic.delay_ms = failure, delay
        if spike:
            time.sleep(2)
            traffic.failure_rate = 0
            time.sleep(35)
            r.check("short_spike_no_trip", state(r, release)["status"] == "CANARY")
            # Complete this drill with a sustained fatal interval before the next isolated release.
            traffic.failure_rate = .4
        r.wait(lambda: state(r, release)["status"] in ("ROLLING_BACK", "ROLLED_BACK"), "rollback decision", timeout=90, interval=.05)
        last = convergence(r, release, parent)
        row = state(r, release)
        history = row["history"][-1]
        r.raw.setdefault("rollback_history", {})[label] = row
        trip = datetime.datetime.fromisoformat(history["decided_at"]).timestamp()
        applied = datetime.datetime.fromisoformat(history["applied_at"]).timestamp()
        r.event("rollback_times", release=release, t_inject=injected["timestamp"], t_trip=history["decided_at"],
                t_etcd=history["applied_at"], t_last_gateway=last["timestamp"])
        elapsed = last["monotonic"]-injected["monotonic"]
        convergence_seconds = datetime.datetime.fromisoformat(last["timestamp"]).timestamp()-trip
        r.report.setdefault("rollback", {})[label] = {"injection_to_last_gateway_s": elapsed,
            "trip_to_last_gateway_s": convergence_seconds, "decision_to_etcd_s": applied-trip,
            "detection_s": trip-datetime.datetime.fromisoformat(injected["timestamp"]).timestamp()}
        if not spike:
            r.check(label+"_recovery", elapsed <= 5 if failure > .2 else convergence_seconds <= 3)
        r.wait(lambda: state(r, release)["status"] == "ROLLED_BACK", "rollback finalized")
    finally:
        traffic.close()


def outage(r):
    before = {s: r.metrics(s) for s in ("gateway", "gateway-b")}
    with r.paused("etcd"):
        for service in ("gateway", "gateway-b"):
            parallel(range(50), lambda i: r.api(service, "/v1/agent", {"session_id": f"outage-{i}", "input": "x"}), 8)
        r.check("running_gateways_outage_available", True, completed=100)
        r.compose("restart", "gateway-b")
        r.wait(lambda: r.ready("gateway-b"), "cold gateway from STABLE_SNAPSHOT", timeout=30)
        r.api("gateway-b", "/v1/agent", {"session_id": "cold", "input": "x"})
        r.check("cold_snapshot_boot", True)
    # Disconnect watch while retaining the in-memory revision; compact beyond it before reconnect.
    container = r.compose("ps", "-q", "gateway").strip()
    r.command(["docker", "network", "disconnect", "evohelix_default", container])
    try:
        # Close the server-side watch while the gateway retains its old revision.
        r.compose("restart", "etcd")
        etcd(r, "endpoint", "health", "--command-timeout=15s")
        for i in range(3):
            etcd(r, "put", "/evohelix/bench/compaction", str(i))
        status = json.loads(etcd(r, "endpoint", "status", "-w", "json"))
        revision = status[0]["Status"]["header"]["revision"]
        etcd(r, "compact", str(revision))
        r.event("etcd_compacted", revision=revision)
    finally:
        r.command(["docker", "network", "connect", "--alias", "gateway", "evohelix_default", container])
    r.wait(lambda: r.ready("gateway"), "gateway reachable after network reconnect", timeout=30)
    r.wait(lambda: metric(r.metrics("gateway"), "evohelix_config_watch_compacted_total") >
           metric(before["gateway"], "evohelix_config_watch_compacted_total"), "compacted watch rebuilt", timeout=30)
    r.check("compacted_watch_rebuilt", True,
            before=metric(before["gateway"], "evohelix_config_watch_compacted_total"),
            after=metric(r.metrics("gateway"), "evohelix_config_watch_compacted_total"))
    route = json.loads(base64.b64decode(json.loads(etcd(r, "get", "/evohelix/config/route", "-w", "json"))["kvs"][0]["value"]))
    route["generation"] = int(r.pg("SELECT nextval('route_generations');"))
    start = time.monotonic()
    written = json.loads(etcd(r, "put", "/evohelix/config/route", json.dumps(route), "-w", "json"))
    revision = written["header"]["revision"]
    def reloaded():
        return all(int(r.api(service, "/v1/agent", {"session_id": "reload", "input": "x"}, with_headers=True)[1]["x-route-revision"]) == revision
                   for service in ("gateway", "gateway-b"))
    r.wait(reloaded, "hot reload after compaction", timeout=5, interval=.02)
    elapsed = time.monotonic()-start
    r.check("hot_reload_under_1s", elapsed < 1, elapsed_s=elapsed)


def run(r):
    r.configure({"mock-llm": mock_env(), "model-consumer": mock_env(),
                 "gateway": {"ROUTING_ENABLED": "1"},
                 "gateway-b": {"ROUTING_ENABLED": "1"}})
    r.report["offline_boundary_method"] = "100-case PG result fixtures consumed by real controller; judge cases run through scheduler/workers"
    gate_boundaries(r)
    rollout(r)
    rollback(r, "short-spike", .3, 0, spike=True)
    rollback(r, "fatal", .4, 0)
    rollback(r, "mild", .1, 0)
    rollback(r, "p99", 0, 100)
    outage(r)
