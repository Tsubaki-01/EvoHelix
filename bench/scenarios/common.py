"""Standard-library orchestration and evidence collection."""
import base64
import concurrent.futures
import contextlib
import datetime
import hashlib
import hmac
import json
import math
import os
from pathlib import Path
import platform
import re
import statistics
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[2]
SERVICES = {
    "gateway": (28080, 8080), "scheduler": (28081, 8081),
    "mock-agent": (28082, 8082), "demo-tools": (28083, 8083),
    "replay-proxy": (28084, 8084), "benchmark-service": (28086, 8086),
    "model-consumer": (28087, 8087), "release-controller": (28088, 8088),
    "inference-proxy": (28089, 8089), "gateway-b": (28090, 8080),
    "mock-llm": (18080, 8080),
}


def host_ports():
    if os.name == "nt":
        return {name: host for name, (host, _) in SERVICES.items()}
    return {**{name: port for name, (_, port) in SERVICES.items()},
            "gateway-b": 8090, "mock-llm": 18080}


def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="microseconds")


def sql(value):
    return "'" + str(value).replace("'", "''") + "'"


def percentiles(values):
    ordered = sorted(values)
    if not ordered:
        raise RuntimeError("no observations for percentile calculation")
    return {**{f"p{p}": ordered[math.ceil(len(ordered)*p/100)-1] for p in (50, 95, 99)},
            "max": ordered[-1], "mean": statistics.mean(ordered)}


def parse_metrics(text):
    result = {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        match = re.fullmatch(r'(\w+(?:\{.*\})?)\s+([^\s]+)(?:\s+\S+)?', line)
        if not match:
            raise RuntimeError(f"invalid Prometheus sample: {line}")
        result[match[1]] = float(match[2])
    if not result:
        raise RuntimeError("empty metrics response")
    return result


def samples(snapshot, name, labels):
    for key, value in snapshot.items():
        metric_name, _, raw = key.partition("{")
        if metric_name != name:
            continue
        fields = {k: json.loads(v) for k, v in re.findall(r'(\w+)=("(?:\\.|[^"\\])*")', raw)}
        if all(fields.get(k) == str(v) for k, v in labels.items()):
            yield fields, value


def metric(snapshot, name, /, **labels):
    values = [value for _, value in samples(snapshot, name, labels)]
    if not values:
        raise RuntimeError(f"missing metric {name} {labels}")
    return sum(values)


def counter_diff(before, after):
    # Newly instantiated label series start at zero; preserve their first increment.
    return {k: v-before.get(k, 0) for k, v in after.items()
            if k.split("{")[0].endswith(("_total", "_count", "_sum", "_bucket"))}


def histogram_percentile(snapshot, name, /, quantile, **labels):
    buckets = [(float(fields["le"]), value)
               for fields, value in samples(snapshot, name+"_bucket", labels)]
    # Multiple matching label series share bucket boundaries and must be summed.
    totals = {}
    for upper, value in buckets:
        totals[upper] = totals.get(upper, 0)+value
    buckets = sorted(totals.items())
    if not buckets or buckets[-1][1] <= 0:
        raise RuntimeError(f"no histogram observations for {name} {labels}")
    target = buckets[-1][1]*quantile
    lower, previous = 0., 0.
    for upper, cumulative in buckets:
        if cumulative >= target:
            return lower if math.isinf(upper) else lower+(upper-lower)*(target-previous)/(cumulative-previous)
        lower, previous = upper, cumulative


class Run:
    def __init__(self, args, suite):
        self.args, self.suite = args, suite
        self.lock = threading.Lock()
        self.ports = host_ports()
        self.id = f"{suite}-{datetime.datetime.now():%Y%m%d-%H%M%S}-{uuid.uuid4().hex[:6]}"
        self.path = Path(args.results_dir).resolve()/self.id
        self.path.mkdir(parents=True)
        self.meta = {"timestamp": now(), "suite": suite, "parameters": vars(args), "commands": [],
                     "os": platform.platform(), "cpu": platform.processor(), "cpu_count": os.cpu_count()}
        self.raw = {"rounds": [], "events": [], "snapshots": [], "http": []}
        self.report = {"passed": False, "valid": False, "saturated": False, "checks": {}}
        self.override = self.path/"compose.override.json"
        self.overrides = {}
        self.built = False

    def write(self, name, value):
        (self.path/name).write_text(json.dumps(value, indent=2, ensure_ascii=False, allow_nan=False), encoding="utf-8")

    def save(self):
        with self.lock:
            self.write("meta.json", self.meta)
            self.write("raw.json", self.raw)
            self.write("report.json", self.report)

    def record(self, field, item):
        with self.lock:
            self.raw.setdefault(field, []).append(item)

    def events(self):
        with self.lock:
            return self.raw["events"].copy()

    def event(self, name, **details):
        item = {"event": name, "timestamp": now(), "monotonic": time.monotonic(), **details}
        self.record("events", item)
        return item

    def command(self, args, *, env=None, timeout=600, input=None, check=True, with_stderr=False):
        args = list(map(str, args))
        entry = {"argv": args, "cwd": str(ROOT), "started": now(), "env": env or {}}
        with self.lock:
            self.meta["commands"].append(entry)
        p = subprocess.run(args, cwd=ROOT, env={**os.environ, **(env or {})}, input=input,
                           capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)
        with self.lock:
            entry.update(ended=now(), returncode=p.returncode, stdout=p.stdout, stderr=p.stderr)
        if check and p.returncode:
            raise RuntimeError(f"command failed ({p.returncode}): {args}\n{p.stderr}\n{p.stdout}")
        return (p.stdout, p.stderr) if with_stderr else p.stdout

    def metadata(self):
        self.meta["git_sha"] = self.command(["git", "rev-parse", "HEAD"]).strip()
        self.meta["git_status"] = self.command(["git", "status", "--short"])
        self.meta["go"] = self.command(["go", "version"]).strip()
        self.meta["docker"] = json.loads(self.command(["docker", "info", "--format", "{{json .}}"] ))
        self.meta["docker_version"] = self.command(["docker", "version", "--format", "{{json .}}"])
        if os.name == "nt":
            self.meta["ram_bytes"] = int(self.command(["powershell", "-NoProfile", "-Command",
                "(Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory"]).strip())
        else:
            self.meta["ram_bytes"] = os.sysconf("SC_PAGE_SIZE")*os.sysconf("SC_PHYS_PAGES")
        self.meta["linux_limits"] = self.command(["docker", "run", "--rm",
            "--ulimit", "nofile=65536:65536", "alpine:3.22", "sh", "-c",
            "ulimit -n; cat /proc/sys/net/ipv4/ip_local_port_range"])

    def http(self, url, body=None, *, method=None, headers=None, timeout=120, expected=None, binary=False, with_headers=False):
        if isinstance(body, (dict, list)):
            body = json.dumps(body).encode()
        elif isinstance(body, str):
            body = body.encode()
        request = urllib.request.Request(url, data=body, method=method,
                    headers={"Content-Type": "application/json", **(headers or {})})
        started = time.monotonic()
        try:
            response = urllib.request.urlopen(request, timeout=timeout)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            data, status, out_headers = response.read(), response.status, {k.lower(): v for k, v in response.headers.items()}
        self.record("http", {"timestamp": now(), "url": url, "method": request.get_method(),
                             "status": status, "elapsed_ms": (time.monotonic()-started)*1000})
        if (expected is not None and status != expected) or (expected is None and status >= 400):
            raise RuntimeError(f"{request.get_method()} {url}: HTTP {status}: {data[:2000]!r}")
        if binary:
            return data
        text = data.decode()
        value = json.loads(text) if text and response.headers.get_content_type() == "application/json" else text
        return (value, out_headers) if with_headers else value

    def api(self, service, path, body=None, **kwargs):
        return self.http(f"http://localhost:{self.ports[service]}{path}", body, **kwargs)

    def metrics(self, service):
        value = parse_metrics(self.api(service, "/metrics"))
        self.record("snapshots", {"timestamp": now(), "service": service, "metrics": value})
        return value

    def prom(self, query):
        data = self.http("http://localhost:9090/api/v1/query?"+urllib.parse.urlencode({"query": query}))
        if data["status"] != "success" or not data["data"]["result"]:
            raise RuntimeError(f"empty/failed PromQL: {query}: {data}")
        if any(not math.isfinite(float(item["value"][1])) for item in data["data"]["result"]):
            raise RuntimeError(f"non-finite PromQL observation: {query}: {data}")
        self.record("snapshots", {"timestamp": now(), "promql": query, "result": data["data"]["result"]})
        return data["data"]["result"]

    def pg(self, query):
        return self.command(["docker", "exec", "-i", "evohelix-postgres-1", "psql", "-U", "evohelix",
                             "-d", "evohelix", "-X", "-qAt", "-v", "ON_ERROR_STOP=1"], input=query).strip()

    def pg_rows(self, query):
        return json.loads(self.pg(f"SELECT coalesce(json_agg(t),'[]'::json) FROM ({query}) t;"))

    def ck(self, query):
        auth = base64.b64encode(b"evohelix:evohelix-local").decode()
        return self.http("http://localhost:8123/?database=default", query,
                         headers={"Authorization": "Basic "+auth}, binary=True).decode()

    def object(self, key):
        # S3 SigV4 is required by MinIO; no SDK or external executable needed.
        stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        day = stamp[:8]
        path = "/evohelix/"+urllib.parse.quote(key, safe="/~-._")
        digest = hashlib.sha256(b"").hexdigest()
        headers = f"host:localhost:9000\nx-amz-content-sha256:{digest}\nx-amz-date:{stamp}\n"
        signed = "host;x-amz-content-sha256;x-amz-date"
        canonical = f"GET\n{path}\n\n{headers}\n{signed}\n{digest}"
        scope = day+"/us-east-1/s3/aws4_request"
        signing = ("AWS4"+"evohelix-local").encode()
        for part in (day, "us-east-1", "s3", "aws4_request"):
            signing = hmac.new(signing, part.encode(), hashlib.sha256).digest()
        signature = hmac.new(signing, (f"AWS4-HMAC-SHA256\n{stamp}\n{scope}\n"+
                             hashlib.sha256(canonical.encode()).hexdigest()).encode(), hashlib.sha256).hexdigest()
        return self.http("http://localhost:9000"+path, headers={"x-amz-date": stamp,
            "x-amz-content-sha256": digest, "Authorization": f"AWS4-HMAC-SHA256 Credential=evohelix/{scope}, SignedHeaders={signed}, Signature={signature}"}, binary=True)

    @contextlib.contextmanager
    def background(self, args, label):
        args = list(map(str, args))
        entry = {"argv": args, "cwd": str(ROOT), "started": now(), "background": True}
        with self.lock:
            self.meta["commands"].append(entry)
        with (self.path/(label+".log")).open("w", encoding="utf-8") as output:
            process = subprocess.Popen(args, cwd=ROOT, stdout=output, stderr=subprocess.STDOUT,
                                       creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
            try:
                yield process
                if process.poll() not in (None, 0):
                    raise RuntimeError(f"background process failed: {args}; see {label}.log")
            finally:
                if process.poll() is None:
                    process.terminate()
                process.wait(timeout=15)
                with self.lock:
                    entry.update(ended=now(), returncode=process.returncode)

    def compose(self, *args, override=True):
        cmd = ["docker", "compose", "--profile", "testbed", "-p", "evohelix", "-f", ROOT/"deploy/docker-compose.yml", "-f", ROOT/"deploy/apps.yml"]
        if os.name == "nt":
            cmd += ["-f", ROOT/"deploy/compose.windows.yml"]
        if override and self.overrides:
            cmd += ["-f", self.override]
        return self.command(cmd+list(args))

    def configure(self, services):
        for name, environment in services.items():
            target = self.overrides.setdefault(name, {"environment": {}})
            target["environment"].update({k: str(v) for k, v in environment.items()})
        self.write("compose.override.json", {"services": self.overrides})
        self.compose("up", "-d", "--no-deps", "--force-recreate", *services)
        for name in services:
            if name in SERVICES:
                self.wait(lambda: self.ready(name), f"{name} HTTP ready", timeout=60)

    def ready(self, service):
        try:
            self.api(service, "/readyz", timeout=2)
            return True
        except (urllib.error.URLError, ConnectionError, TimeoutError, RuntimeError):
            return False

    def wait(self, fn, description, *, timeout=180, interval=.2):
        deadline = time.monotonic()+timeout
        while time.monotonic() < deadline:
            value = fn()
            if value:
                return value
            time.sleep(interval)
        raise RuntimeError(f"timeout after {timeout}s: {description}")

    @contextlib.contextmanager
    def paused(self, service):
        container = self.compose("ps", "-q", service).strip()
        self.command(["docker", "pause", container])
        self.event("paused", service=service)
        try:
            yield
        finally:
            self.command(["docker", "unpause", container])
            self.event("unpaused", service=service)

    def profile(self, kind, label, seconds=10):
        suffix = f"?seconds={seconds}" if kind == "profile" else ""
        path = self.path/"pprof"
        path.mkdir(exist_ok=True)
        # PPROF_ADDR is reachable inside the existing network; no published port required.
        self.command(["docker", "run", "--rm", "--network", "evohelix_default", "-v", f"{path}:/out",
                      "alpine:3.22", "wget", "-qO", f"/out/{label}-{kind}.pprof",
                      f"http://gateway:6060/debug/pprof/{kind}{suffix}"], timeout=seconds+30)

    def goroutines(self):
        output = self.command(["docker", "run", "--rm", "--network", "evohelix_default", "alpine:3.22",
                               "wget", "-qO-", "http://gateway:6060/debug/pprof/goroutine?debug=1"])
        match = re.search(r"goroutine profile: total (\d+)", output)
        if not match:
            raise RuntimeError("missing goroutine count in pprof response")
        return int(match[1])

    def build(self):
        if self.built:
            return
        (ROOT/"bench/.bin").mkdir(exist_ok=True)
        env = {"CGO_ENABLED": "0"}
        name = "loadgen-local.exe" if os.name == "nt" else "loadgen-local"
        if not self.args.local:
            env.update(GOOS="linux", GOARCH="amd64")
            name = "loadgen-linux"
        self.binary = ROOT/"bench/.bin"/name
        self.command(["go", "build", "-o", self.binary, "./bench/loadgen"], env=env)
        self.built = True

    def load(self, command, label, **flags):
        self.build()
        filename = label+".json"
        url = flags.pop("url", "http://gateway:8080/v1/agent")
        if self.args.local:
            for name, (_, internal_port) in SERVICES.items():
                url = url.replace(f"{name}:{internal_port}", f"localhost:{self.ports[name]}")
            cmd = [self.binary]
            out = str(self.path/filename)
        else:
            cmd = ["docker", "run", "--rm", "--network", "evohelix_default", "--ulimit", "nofile=65536:65536",
                   "-v", f"{self.binary}:/loadgen:ro", "-v", f"{self.path}:/out", "alpine:3.22", "/loadgen"]
            out = "/out/"+filename
        cmd += [command, "-url", url, "-out", out]
        for key, value in flags.items():
            cmd.append(f"-{key.replace('_','-')}={str(value).lower() if isinstance(value,bool) else value}")

        def read_result():
            result = json.loads((self.path/filename).read_text(encoding="utf-8"))
            self.record("rounds", {"label": label, **result})
            return result

        try:
            self.command(cmd, timeout=self.args.timeout)
        except (RuntimeError, subprocess.SubprocessError, OSError):
            with contextlib.suppress(OSError, ValueError, TypeError):
                read_result()
            raise
        return read_result()

    def check(self, name, condition, **details):
        self.report["checks"][name] = {"passed": bool(condition), **details}

    def put_config(self, version, model="gpt4o", system="Answer the user.", few_shot=None):
        config = {"model": model, "payload": {"system": system}}
        if few_shot:
            config["payload"]["few_shot"] = few_shot
        return self.api("scheduler", "/configs/"+version, config, method="PUT")

    def dataset(self, label, cases, model="gpt4o", system="Answer the user."):
        version = self.id+"-"+label
        self.put_config(version, model, system)
        self.api("scheduler", "/datasets/"+version, {"cases": cases}, method="PUT")
        return version

    def submit(self, version, config=None):
        return self.api("scheduler", "/jobs", {"dataset_version": version, "config_version": config or version})["job_id"]

    def job(self, job_id):
        def finished():
            row = self.api("scheduler", "/jobs/"+job_id)
            return row if row["status"] == "COMPLETED" else None
        row = self.wait(finished, "job "+job_id, timeout=self.args.timeout)
        self.record("jobs", row)
        return row


def cases(count, *, tokens=64, prefix="case", code=None, judge=None):
    return [{"case_id": f"{prefix}-{i:06d}", "input": "x"*(tokens*4),
             "oracle": ({"rubric": "contains expected text", "expected": "x", "model": judge}
                        if judge else {"pattern": "x"}),
             **({"code": code} if code else {})} for i in range(count)]


def parallel(items, fn, concurrency=16):
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
        return list(pool.map(fn, items))


def mock_env(first="0ms", chunk="0ms", quotas=None):
    models = json.loads((ROOT / "deploy/config/models.local.json").read_text(encoding="utf-8"))
    for model in models:
        model.update(first_delay=first, chunk_delay=chunk, rpm=1_000_000, tpm=1_000_000_000)
        model.update((quotas or {}).get(model["id"], {}))
    return {"MODELS_CONFIG": json.dumps(models)}
