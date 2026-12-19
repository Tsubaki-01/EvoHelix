import contextlib
import datetime
import json
import os
from pathlib import Path
import time
from .common import ROOT, cases, histogram_percentile, metric, parse_metrics, percentiles, sql

K8S = ROOT/"deploy/k8s/base"


def run(r):
    kubeconfig = r.args.kubeconfig or os.environ.get("KUBECONFIG")
    if not kubeconfig and (Path.home()/".kube/config").exists():
        kubeconfig = str(Path.home()/".kube/config")
    if kubeconfig:
        kubectl = ["kubectl", "--kubeconfig", kubeconfig]
        r.meta["k3s_mode"] = "attached"
    else:
        name = "evohelix-bench-k3s"
        existing = r.command(["docker", "ps", "-aq", "--filter", "name=^/"+name+"$"]).strip()
        if not existing:
            r.command(["docker", "run", "-d", "--privileged", "--name", name, "--network", "evohelix_default",
                       "-p", "18081:18081", "-p", "16443:6443", "rancher/k3s:v1.32.4-k3s1", "server",
                       "--disable=traefik", "--disable=servicelb", "--tls-san=host.docker.internal"])
        else:
            r.command(["docker", "start", name])
        kubectl = ["docker", "exec", "-i", name, "kubectl"]
        r.meta["k3s_mode"] = "local-container"
        r.command(["docker", "exec", name, "sh", "-c", "until kubectl get nodes >/dev/null 2>&1; do sleep 1; done"], timeout=120)
        images = r.command(["docker", "images", "--format", "{{.Repository}}:{{.Tag}}"]).splitlines()
        images = [image for image in images if image.startswith("evohelix/") and image.endswith(":local")]+["alpine:3.22"]
        archive = r.path/"k3s-images.tar"
        r.command(["docker", "save", "-o", archive, *images])
        r.command(["docker", "cp", archive, name+":/tmp/bench-images.tar"])
        r.command(["docker", "exec", name, "ctr", "images", "import", "/tmp/bench-images.tar"])
    def k(*args, **kwargs):
        if args[:2] == ("apply", "-f") and isinstance(args[2], Path):
            kwargs["input"] = args[2].read_text(encoding="utf-8")
            args = ("apply", "-f", "-", *args[3:])
        return r.command(kubectl+list(args), **kwargs)
    r.meta["k3s_version"] = k("version", "-o", "json")
    def apply(document):
        k("apply", "-f", "-", input=json.dumps(document))
    k("apply", "-f", K8S/"namespaces.yaml")
    for name, port in {"postgres": 5432, "redis": 6379, "kafka": 9092, "etcd": 2379,
                       "minio": 9000, "replay-proxy": 8084, "mock-agent": 8082, "inference-proxy": 8089}.items():
        container = r.compose("ps", "-q", name).strip()
        address = json.loads(r.command(["docker", "inspect", container]))[0]["NetworkSettings"]["Networks"]["evohelix_default"]["IPAddress"]
        metadata = {"name": name, "namespace": "evohelix"}
        apply({"apiVersion": "v1", "kind": "Service", "metadata": metadata, "spec": {"ports": [{"port": port}]}})
        apply({"apiVersion": "v1", "kind": "Endpoints", "metadata": metadata,
               "subsets": [{"addresses": [{"ip": address}], "ports": [{"port": port}]}]})
    for file in ("access.yaml", "sandbox-policy.yaml", "config.yaml", "evaluation.yaml"):
        k("apply", "-f", K8S/file)
    r.compose("stop", "worker", "scheduler", "scheduler-peer")
    previous_port = r.ports["scheduler"]
    try:
        k("rollout", "status", "deployment/scheduler", "-n", "evohelix", "--timeout=120s")
        k("scale", "deployment/eval-worker", "-n", "evohelix", "--replicas=1")
        k("rollout", "status", "deployment/eval-worker", "-n", "evohelix", "--timeout=120s")
        with contextlib.ExitStack() as forwards:
            r.ports["scheduler"] = 18081
            def forward(mode=None):
                forwards.close()
                if mode is None:
                    return
                forwards.enter_context(r.background(kubectl+["port-forward", "-n", "evohelix", "service/scheduler", "18081:8081", "--address=0.0.0.0"], "k3s-forward-"+mode))
                r.wait(lambda: r.ready("scheduler"), "K3s scheduler forward", timeout=30)
            sandbox_trials(r, k, forward)
            keda_trials(r, k, apply)
    finally:
        r.ports["scheduler"] = previous_port
        k("scale", "deployment/eval-worker", "deployment/scheduler", "-n", "evohelix", "--replicas=0")
        r.compose("up", "-d", "--no-deps", "worker", "scheduler", "scheduler-peer")


def sandbox_trials(r, k, forward):
    results = {}
    for mode in ("cold", "warm"):
        # The previous port-forward targets a Pod that this rollout replaces.
        forward()
        k("set", "env", "deployment/scheduler", "deployment/eval-worker", "-n", "evohelix", "SANDBOX_MODE="+mode)
        for deployment in ("scheduler", "eval-worker"):
            k("rollout", "status", "deployment/"+deployment, "-n", "evohelix", "--timeout=120s")
        forward(mode)
        if mode == "warm":
            def warm_ready():
                pods = json.loads(k("get", "pods", "-n", "evohelix-sandboxes", "-l", "app=evohelix-sandbox,evohelix.io/profile=python", "-o", "json"))["items"]
                return sum(any(c["type"] == "Ready" and c["status"] == "True" for c in p["status"].get("conditions", [])) for p in pods) >= 4
            r.wait(warm_ready, "four ready warm pods", timeout=120)
        code = {"files": {}, "command": ["python", "-c", "print('ok')"], "timeout_seconds": 20}
        version = r.dataset("sandbox-"+mode, cases(8 if r.args.quick else 40, code=code))
        job = r.job(r.submit(version))
        rows = [x["code_result"] for x in job["results"]]
        if not rows:
            raise RuntimeError("sandbox produced no code results")
        results[mode] = {"startup_ms": percentiles([x["startup_ms"] for x in rows]),
                         "cas_conflicts": sum(x["cas_conflicts"] for x in rows), "results": rows}
        pods = json.loads(k("get", "pods", "-n", "evohelix", "-l", "app=eval-worker", "-o", "json"))["items"]
        combined = {}
        for pod in pods:
            if pod["metadata"].get("deletionTimestamp"):
                continue
            text = k("get", "--raw", "/api/v1/namespaces/evohelix/pods/"+pod["metadata"]["name"]+":8090/proxy/metrics")
            snapshot = parse_metrics(text)
            r.record("snapshots", {"mode": mode, "pod": pod["metadata"]["name"], "metrics": snapshot})
            for key, value in snapshot.items():
                combined[key] = combined.get(key, 0)+value
        results[mode]["acquire_histogram_ms"] = {f"p{q}": histogram_percentile(combined, "evohelix_sandbox_acquire_ms", q/100, mode=mode)
                                                  for q in (50, 99)}
        results[mode]["cas_conflicts_total"] = metric(combined, "evohelix_sandbox_cas_conflicts_total")
        r.check(mode+"_sandbox_success", all(x["passed"] and not x["execution_error"] for x in job["results"]))
        r.metrics("scheduler")
    r.report["sandbox"] = results
    r.report["cold_warm_p99_speedup"] = results["cold"]["startup_ms"]["p99"]/results["warm"]["startup_ms"]["p99"]
    r.report["cold_warm_acquire_p99_speedup"] = results["cold"]["acquire_histogram_ms"]["p99"]/results["warm"]["acquire_histogram_ms"]["p99"]
    # Probe against a reachable internal endpoint, so offline internet cannot masquerade as isolation.
    postgres = json.loads(k("get", "service/postgres", "-n", "evohelix", "-o", "json"))["spec"]["clusterIP"]
    k("run", r.id+"-network-control", "-n", "evohelix", "--image=alpine:3.22", "--restart=Never", "--attach", "--rm",
      "--command", "--", "nc", "-z", "-w", "3", postgres, "5432")
    script = f'''import os,socket,errno,pathlib,json
assert os.getuid()==1000
try:
 open('/rootfs-probe','w').write('x')
 raise AssertionError('rootfs writable')
except OSError as e:
 assert e.errno in (errno.EROFS,errno.EACCES)
s=socket.socket();s.settimeout(2)
try:
 s.connect(({postgres!r},5432));raise AssertionError('egress allowed')
except (TimeoutError,ConnectionError,OSError): pass
finally: s.close()
mem=pathlib.Path('/sys/fs/cgroup/memory.max')
cpu=pathlib.Path('/sys/fs/cgroup/cpu.max')
if mem.exists():
 memory_limit=int(mem.read_text());assert 0<memory_limit<=128*1024*1024
 quota,period=cpu.read_text().split();assert quota!='max'
 cpu_limit=int(quota)/int(period);assert 0<cpu_limit<=.5
else:
 memory_limit=int(pathlib.Path('/sys/fs/cgroup/memory/memory.limit_in_bytes').read_text());assert 0<memory_limit<=128*1024*1024
 cpu_limit=int(pathlib.Path('/sys/fs/cgroup/cpu/cpu.cfs_quota_us').read_text())/int(pathlib.Path('/sys/fs/cgroup/cpu/cpu.cfs_period_us').read_text());assert 0<cpu_limit<=.5
print(json.dumps(dict(uid=os.getuid(),rootfs='read-only',postgres_egress='blocked',memory_bytes=memory_limit,cpu_cores=cpu_limit)))
'''
    version = r.dataset("isolation", cases(1, code={"files": {"probe.py": script}, "command": ["python", "probe.py"], "timeout_seconds": 20}))
    job = r.job(r.submit(version))
    # OOM may kill the entire cgroup, including the probe that would inspect a child.
    version = r.dataset("oom", cases(1, code={"files": {}, "command": ["python", "-c", "x=bytearray(256*1024*1024)"], "timeout_seconds": 20}))
    oom = r.job(r.submit(version))["results"][0]
    r.check("sandbox_isolation", job["results"][0]["passed"] and "exit code 137" in oom["execution_error"],
            code_result=job["results"][0].get("code_result"), oom_execution_error=oom["execution_error"])
    pods = json.loads(k("get", "pods", "-n", "evohelix-sandboxes", "-l", "app=evohelix-sandbox", "-o", "json"))["items"]
    if not pods:
        raise RuntimeError("no warm pod available for expired lease fixture")
    name = pods[0]["metadata"]["name"]
    k("annotate", "pod/"+name, "-n", "evohelix-sandboxes", "evohelix.io/task=bench-orphan",
      "evohelix.io/lease-until=2000-01-01T00:00:00Z", "--overwrite")
    injected = r.event("orphan_lease_expired", pod=name)
    def gone():
        items = json.loads(k("get", "pods", "-n", "evohelix-sandboxes", "-o", "json"))["items"]
        return all(p["metadata"]["name"] != name for p in items)
    r.wait(gone, "expired orphan cleanup", timeout=60)
    r.check("orphan_cleanup", True, seconds=time.monotonic()-injected["monotonic"])


def wait_request(task_id):
    pair = {"input": "xxxx", "output": "xxxx", "expected": "x"}
    return {"lane": "eval", "request_id": task_id+"/1/1", "provider": "mock", "model_id": "gpt4o",
            "metadata": {"task_id": task_id, "attempt_id": "1", "step": "1", "kind": "judge"},
            "input": {"model": "gpt4o", "messages": [
                {"role": "system", "content": "EVOHELIX_JUDGE: contains expected text"},
                {"role": "user", "content": json.dumps(pair)}]},
            "deadline": (datetime.datetime.now(datetime.timezone.utc)+datetime.timedelta(minutes=5)).isoformat()}


def keda_trials(r, k, apply):
    crds = json.loads(k("get", "crd", "-o", "json"))["items"]
    installed = any(x["metadata"]["name"] == "scaledobjects.keda.sh" for x in crds)
    r.report["keda"] = {"installed": installed}
    if not installed:
        r.check("keda_available", False, reason="KEDA operator/CRD absent; no offline KEDA image was supplied")
        raise RuntimeError("KEDA operator/CRD absent; sandbox results saved, KEDA wake-up trials cannot run")
    pods = json.loads(k("get", "pods", "-n", "keda", "-o", "json"))["items"]
    r.raw["keda_pods"] = pods
    if not any(p["status"]["phase"] == "Running" for p in pods):
        raise RuntimeError("KEDA installed but operator pods not Running; inspect raw.json for image-pull conditions")
    apply({"apiVersion": "v1", "kind": "Service", "metadata": {"name": "kafka", "namespace": "keda"},
           "spec": {"type": "ExternalName", "externalName": "kafka.evohelix.svc.cluster.local"}})
    k("apply", "-f", K8S/"scaler.yaml")
    def replicas():
        return json.loads(k("get", "deployment/eval-worker", "-n", "evohelix", "-o", "json"))["spec"]["replicas"]
    for trigger in ("postgresql", "kafka"):
        # Keep exactly one trigger, so the other cannot explain a successful wake-up.
        scaled = json.loads(k("get", "scaledobject/eval-workers", "-n", "evohelix", "-o", "json"))
        original = scaled["spec"]["triggers"]
        selected = [x for x in original if x["type"] == trigger]
        if not selected:
            k("apply", "-f", K8S/"scaler.yaml")
            scaled = json.loads(k("get", "scaledobject/eval-workers", "-n", "evohelix", "-o", "json"))
            selected = [x for x in scaled["spec"]["triggers"] if x["type"] == trigger]
        k("patch", "scaledobject/eval-workers", "-n", "evohelix", "--type=merge", "-p", json.dumps({"spec": {"triggers": selected}}))
        r.wait(lambda: replicas() == 0, "KEDA initial scale to zero", timeout=240)
        version = r.dataset("keda-"+trigger, cases(8, tokens=1, judge="gpt4o" if trigger == "kafka" else None))
        if trigger == "postgresql":
            start = r.event("keda_inject", trigger=trigger)
        job_id = r.submit(version)
        if trigger == "kafka":
            # Seed post-invoke state together so the reply lag wakes workers only after all rows are ready.
            rows = r.wait(lambda: r.pg_rows(f"SELECT task_id FROM eval_tasks WHERE job_id={sql(job_id)}"),
                          "job expansion")
            statements = ["BEGIN;"]
            for row in rows:
                request = wait_request(row["task_id"])
                statements.append(f"""UPDATE eval_tasks SET status='WAITING_LLM', attempt_id=1, current_step=1,
                    first_started=now(), step_context_json='{{"output":"xxxx"}}'::jsonb,
                    wait_id={sql(request['request_id'])}, wait_request={sql(json.dumps(request))}::jsonb,
                    wait_deadline={sql(request['deadline'])}::timestamptz, lease_expire_at=now()+interval '30 seconds',
                    published=false WHERE task_id={sql(row['task_id'])} AND status='PENDING';""")
            start = r.event("keda_inject", trigger=trigger)
            r.pg("\n".join([*statements, "COMMIT;"]))
        r.wait(lambda: replicas()>0, "KEDA "+trigger+" wake-up", timeout=120)
        wake = r.event("keda_wake", trigger=trigger)
        job = r.job(job_id)
        r.wait(lambda: replicas() == 0, "KEDA scale down", timeout=240)
        down = r.event("keda_zero", trigger=trigger)
        r.report["keda"][trigger] = {"wake_seconds": wake["monotonic"]-start["monotonic"],
                                      "cycle_seconds": down["monotonic"]-start["monotonic"]}
        r.check("keda-"+trigger, len(job["results"]) == 8 and all(
            x["passed"] and not x["execution_error"] and (trigger != "kafka" or x["judge_required"])
            for x in job["results"]))
    k("apply", "-f", K8S/"scaler.yaml")
