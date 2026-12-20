import datetime
import http.server
import json
import statistics
import threading
import time
import urllib.request
from .common import cases, counter_diff, mock_env, parse_metrics, sql


class DelayedReplay(http.server.ThreadingHTTPServer):
    """Fault-injection hop: real replay responses, with delay isolated to one HTTP step."""
    daemon_threads = True

    def __init__(self, r):
        self.delayed = set()
        self.lock = threading.Lock()
        owner = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                payload = self.rfile.read(int(self.headers["Content-Length"]))
                args = json.loads(payload)
                case = self.headers.get("X-Case-ID", "")
                delay = args.get("bench_delay_ms", 0)/1000
                with owner.lock:
                    if args.get("bench_once") and case in owner.delayed:
                        delay = 0
                    owner.delayed.add(case)
                started = time.monotonic()
                time.sleep(delay)
                request = urllib.request.Request(f"http://localhost:{r.ports['replay-proxy']}"+self.path, payload,
                    headers={k: v for k, v in self.headers.items() if k.lower() not in ("host", "content-length")})
                with urllib.request.urlopen(request, timeout=60) as response:
                    data = response.read()
                    try:
                        self.send_response(response.status)
                        self.send_header("X-Replay-Source", response.headers["X-Replay-Source"])
                        self.send_header("Content-Length", str(len(data)))
                        self.end_headers()
                        self.wfile.write(data)
                    except (BrokenPipeError, ConnectionResetError):
                        r.event("late_step_client_closed", case=case)
                r.event("delayed_step_returned", case=case, elapsed_s=time.monotonic()-started)

            def log_message(self, *_):
                pass
        super().__init__(("0.0.0.0", 18084), Handler)

    def entered(self, case):
        with self.lock:
            return case in self.delayed


def docker_logs(r, container):
    stdout, stderr = r.command(["docker", "logs", container], with_stderr=True)
    return stdout+"\n"+stderr


def worker_for(r, worker_id):
    for container in r.compose("ps", "-q", "worker").split():
        logs = docker_logs(r, container)
        if f"worker_id={worker_id}" in logs or f'"worker_id":"{worker_id}"' in logs:
            return container
    raise RuntimeError(f"no container for registered worker {worker_id}")


def worker_metrics(r, container):
    raw = r.command(["docker", "run", "--rm", "--network", "container:"+container,
                     "alpine:3.22", "wget", "-qO-", "http://localhost:8090/metrics"])
    return parse_metrics(raw)


def claims_for(r, task_ids):
    events = []
    for container in r.compose("ps", "-q", "worker").split():
        output = docker_logs(r, container)
        for line in output.splitlines():
            if line.startswith("{"):
                row = json.loads(line)
                if row.get("msg") == "task.claimed" and row["task_id"] in task_ids:
                    events.append(row)
    return events


def task(r, job_id, case_id=None):
    rows = r.pg_rows(f"SELECT * FROM eval_tasks WHERE job_id={sql(job_id)} AND status='RUNNING' AND current_step=0"+
                     (f" AND case_id={sql(case_id)}" if case_id else "")+" LIMIT 1")
    return rows[0] if rows else None


def fixture(r, label, delays, once=False, judge=None):
    set_id = r.id+"-"+label
    dataset = cases(len(delays), prefix=label, judge=judge)
    for case, delay in zip(dataset, delays):
        args = {"id": case["case_id"], "bench_delay_ms": delay, "bench_once": once}
        case.update(recording_set_id=set_id, tools=[{"name": "read", "args": args}])
        r.api("replay-proxy", "/tools/read", args, headers={"X-Replay-Mode": "record",
              "X-Recording-Set": set_id, "X-Case-ID": case["case_id"]})
    r.api("replay-proxy", f"/recordings/{set_id}/seal", {})
    return r.dataset(label, dataset), dataset


def run(r):
    server = DelayedReplay(r)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    r.report["fault_model"] = "HTTP replay hop on host.docker.internal:18084 delays selected steps; forwards real frozen replay responses"
    try:
        r.configure({"mock-llm": mock_env(), "model-consumer": mock_env(), "worker": {
            "REPLAY_PROXY_URL": "http://host.docker.internal:18084", "WORKER_SLOTS": "4", "WORKER_METRICS_ADDR": ":8090"}})
        n = 20 if r.args.quick else 200
        delays = [1500 if i < n//5 else 100 for i in range(n)]
        scaling = []
        for replicas in (1, 2, 4):
            r.compose("up", "-d", "--no-deps", "--scale", f"worker={replicas}", "worker")
            version, _ = fixture(r, f"scale-{replicas}", delays)
            start = time.monotonic()
            job_id = r.submit(version)
            busy = {}
            while True:
                rows = r.pg_rows(f"SELECT task_id,worker_id,attempt_id,current_step,status FROM eval_tasks WHERE job_id={sql(job_id)}")
                at = time.monotonic()
                for row in rows:
                    if row["status"] == "RUNNING":
                        busy[row["worker_id"]] = busy.get(row["worker_id"], 0)+.1
                state = r.api("scheduler", "/jobs/"+job_id)
                if state["status"] == "COMPLETED":
                    break
                if at-start > r.args.timeout:
                    raise RuntimeError("scaling job timeout")
                time.sleep(.1)
            elapsed = time.monotonic()-start
            claim_events = claims_for(r, {x["task_id"] for x in rows})
            claims = len(claim_events)
            r.raw.setdefault("claim_events", {})[job_id] = claim_events
            static = [sum(delays[i*n//replicas:(i+1)*n//replicas])/4000 for i in range(replicas)]
            row = {"workers": replicas, "seconds": elapsed, "cases_per_s": n/elapsed,
                   "skip_locked_claims_per_s": claims/elapsed, "busy_sample_interval_ms": 100,
                   "busy_seconds_sampled": busy, "busy_skew": max(busy.values())/statistics.mean(busy.values()),
                   "static_tool_only_seconds": max(static), "static_skew": max(static)/statistics.mean(static)}
            scaling.append(row)
            r.check(f"scale-{replicas}-complete", len(state["results"]) == n and all(not x["execution_error"] for x in state["results"]))
        for row in scaling:
            row["speedup"] = scaling[0]["seconds"]/row["seconds"]
        r.report["scaling"] = scaling
        chaos(r, server)
    finally:
        r.configure({"worker": {"REPLAY_PROXY_URL": "http://replay-proxy:8084"}})
        server.shutdown()
        server.server_close()


def chaos(r, server):
    r.compose("up", "-d", "--no-deps", "--scale", "worker=2", "worker", "scheduler-peer")
    version, dataset = fixture(r, "kill", [10000, 100], once=True)
    job_id = r.submit(version)
    owner = r.wait(lambda: task(r, job_id, dataset[0]["case_id"]), "RUNNING task to kill")
    r.wait(lambda: server.entered(dataset[0]["case_id"]), "tool step entered")
    container = worker_for(r, owner["worker_id"])
    r.command(["docker", "update", "--restart=no", container])
    killed = r.event("t_kill", task_id=owner["task_id"], attempt=owner["attempt_id"])
    r.command(["docker", "kill", "--signal=KILL", container])
    try:
        def reclaimed():
            rows = r.pg_rows(f"SELECT * FROM eval_tasks WHERE task_id={sql(owner['task_id'])} AND attempt_id>={owner['attempt_id']+2}")
            return rows[0] if rows else None
        new_owner = r.wait(reclaimed, "dead worker task claimed again", timeout=15, interval=.1)
        claim = min((x for x in claims_for(r, {owner["task_id"]}) if x["attempt"]>owner["attempt_id"]), key=lambda x: x["time"])
        r.event("t_reclaimed_claim", task=new_owner, timestamp=claim["time"], claim_log=claim)
        elapsed = (datetime.datetime.fromisoformat(claim["time"])-datetime.datetime.fromisoformat(killed["timestamp"])).total_seconds()
        r.check("kill_reclaim_10s", elapsed <= 10, elapsed_s=elapsed)
        job = r.job(job_id)
        r.check("kill_unique_results", len(job["results"]) == 2 and len({x["case_id"] for x in job["results"]}) == 2)
    finally:
        r.command(["docker", "start", container])
        r.command(["docker", "update", "--restart=on-failure", container])
    # One live worker must keep processing the sibling during a 35-second call.
    r.compose("up", "-d", "--no-deps", "--scale", "worker=1", "worker")
    version, dataset = fixture(r, "stuck", [35000, 100], once=True)
    job_id = r.submit(version)
    owner = r.wait(lambda: task(r, job_id, dataset[0]["case_id"]), "stuck task RUNNING")
    r.wait(lambda: server.entered(dataset[0]["case_id"]), "35s step started")
    r.event("t_stuck", task=owner)
    container = worker_for(r, owner["worker_id"])
    r.wait(lambda: r.pg_rows(f"SELECT * FROM eval_results WHERE job_id={sql(job_id)} AND case_id={sql(dataset[1]['case_id'])}"),
           "healthy sibling completes while step is asleep", timeout=20)
    r.event("healthy_sibling_completed")
    # A long invocation renews normally. Expire only this attempt after observing its heartbeat.
    task_id = sql(owner["task_id"])
    attempt = owner["attempt_id"]
    guard = f"task_id={task_id} AND attempt_id={attempt} AND status='RUNNING' AND current_step=0"
    renewed = r.wait(lambda: r.pg_rows(
        f"SELECT extract(epoch FROM lease_expire_at - heartbeat_at) AS ttl FROM eval_tasks "
        f"WHERE {guard} AND heartbeat_at>{sql(owner['heartbeat_at'])}::timestamptz"),
        "Agent invocation renewed its lease", timeout=20)
    ttl = renewed[0]["ttl"]
    r.check("pg_lease_30s", 29 <= ttl <= 31, seconds=ttl)
    before = worker_metrics(r, container)
    injected = r.event("forced_lease_expiry", task_id=owner["task_id"], attempt=attempt)
    if not r.pg(f"UPDATE eval_tasks SET lease_expire_at=now() WHERE {guard} RETURNING task_id;"):
        raise RuntimeError("target attempt ended before lease expiry injection")
    reclaimed = r.wait(lambda: r.pg_rows(
        f"SELECT * FROM eval_tasks WHERE task_id={task_id} AND attempt_id>={attempt+2}"),
        "expired attempt reclaimed", timeout=40)
    r.event("t_step_reclaimed", task=reclaimed, injected_at=injected["timestamp"])
    job = r.job(job_id)
    r.wait(lambda: any(x["event"] == "delayed_step_returned" and x.get("case") == dataset[0]["case_id"] and
                      x["elapsed_s"] >= 35 for x in r.events()), "delayed tool return", timeout=40)
    metrics = counter_diff(before, worker_metrics(r, container))
    rejected = {key: value for key, value in metrics.items()
                if key.startswith("evohelix_scheduler_fencing_rejected_total{") and
                ('op="renew"' in key or 'op="advance"' in key)}
    r.check("late_write_fenced", sum(rejected.values()) > 0, counters=rejected)
    r.check("stuck_results_unique", len(job["results"]) == 2)
    # Drain a live worker while another replica continues processing.
    r.compose("up", "-d", "--no-deps", "--scale", "worker=2", "worker")
    version, _ = fixture(r, "drain", [2000]*20)
    job_id = r.submit(version)
    owner = r.wait(lambda: task(r, job_id), "drain active task")
    container = worker_for(r, owner["worker_id"])
    r.event("t_sigterm", container=container)
    r.command(["docker", "stop", "--time", "40", container])
    try:
        job = r.job(job_id)
        r.check("graceful_drain", len(job["results"]) == 20 and all(not x["execution_error"] for x in job["results"]))
    finally:
        r.command(["docker", "start", container])
    leader_failover(r)
    # The agent needs Kafka for synchronous inference. Pause the outbox publishers instead.
    version, dataset = fixture(r, "outbox", [5000]*4, judge="gpt4o")
    job_id = r.submit(version)
    r.wait(lambda: task(r, job_id), "outbox fixture running")
    with r.paused("scheduler"), r.paused("scheduler-peer"):
        pending = r.wait(lambda: r.pg_rows(
            f"SELECT task_id,wait_id,wait_request FROM eval_tasks WHERE job_id={sql(job_id)} "
            "AND current_step=1 AND status='WAITING_LLM' AND NOT published "
            "AND wait_request->'metadata'->>'kind'='judge'"),
            "durable unpublished judge request", timeout=20)
        r.event("outbox_unpublished", rows=pending)
    job = r.job(job_id)
    r.check("pending_outbox_recovered", len(job["results"]) == len(dataset) and
            all(row["passed"] and row["judge_required"] and not row["execution_error"] for row in job["results"]))


def leader_failover(r):
    def leader():
        text = r.command(["docker", "exec", "evohelix-etcd-1", "etcdctl", "get", "/evohelix/scheduler/leader", "--prefix", "--sort-by=CREATE", "--limit=1", "-w", "json"])
        rows = json.loads(text).get("kvs", [])
        return rows[0] if rows else None
    import base64
    old = r.wait(leader, "current scheduler leader")
    node = base64.b64decode(old["value"]).decode()
    container = None
    for candidate in r.compose("ps", "-q", "scheduler", "scheduler-peer").split():
        logs = docker_logs(r, candidate)
        if node in logs:
            container = candidate
            break
    if container is None:
        raise RuntimeError("cannot identify scheduler leader container from elected node ID")
    r.command(["docker", "update", "--restart=no", container])
    event = r.event("scheduler_leader_kill", node=node)
    r.command(["docker", "kill", "--signal=KILL", container])
    try:
        def changed():
            current = leader()
            return current is not None and current["value"] != old["value"]
        r.wait(changed, "scheduler leader handover", timeout=15)
        elapsed = r.event("scheduler_leader_elected")["monotonic"]-event["monotonic"]
        r.check("scheduler_handover_10s", elapsed <= 10, elapsed_s=elapsed)
    finally:
        r.command(["docker", "start", container])
        r.command(["docker", "update", "--restart=on-failure", container])
