import json
import signal
import threading
import time
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError as WireError
from urllib.parse import quote
from urllib.request import Request, urlopen

from .sandbox import EvoHelixSandboxEnv


class BudgetExceededError(RuntimeError):
    pass


class HTTPError(RuntimeError):
    def __init__(self, status, body):
        self.status, self.body = status, body
        error = body.get("error", body) if isinstance(body, dict) else body
        self.code = error.get("code", "") if isinstance(error, dict) else ""
        super().__init__(error.get("message", str(error)) if isinstance(error, dict) else str(error))


def _request(url, data=None, *, method=None, headers=None, timeout=30):
    payload = json.dumps(data).encode() if data is not None else None
    req = Request(url, payload, {**(headers or {}), "Content-Type": "application/json"}, method=method)
    try:
        response = urlopen(req, timeout=timeout)
    except WireError as exc:
        response = exc
    with response:
        raw = response.read().decode()
        try:
            body = json.loads(raw)
        except json.JSONDecodeError:
            body = raw
        return response.status, body, response.headers.get("X-Replay-Source", "")


def _json(url, data=None, **kwargs):
    status, body, _ = _request(url, data, **kwargs)
    if not 200 <= status < 300:
        raise HTTPError(status, body)
    return body


class ToolClient:
    def __init__(self, tool_proxy_url, headers):
        self.url, self.headers = tool_proxy_url.rstrip("/"), headers
        self.occurrences, self.sources = Counter(), Counter()
        self.tool_calls = self.tool_errors = 0
        self.steps = []

    def call(self, tool_name: str, args: dict, *, timeout: float = 30.0) -> dict:
        key = tool_name, json.dumps(args, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        headers = {**self.headers, "X-Occurrence": str(self.occurrences[key])}
        self.occurrences[key] += 1
        self.tool_calls += 1
        start = time.monotonic()
        status, source, error = 0, "", ""
        try:
            status, body, source = _request(self.url + "/tools/" + quote(tool_name, safe=""),
                                            args, headers=headers, timeout=timeout)
            if source:
                self.sources[source] += 1
            if not 200 <= status < 300:
                raise HTTPError(status, body)
        except (HTTPError, OSError) as exc:
            self.tool_errors += 1
            error = str(exc)
            raise
        finally:
            duration = int((time.monotonic() - start) * 1000)
            self.steps.append(dict(kind="tool", tool=tool_name, status=status,
                                   error=error, replay_source=source, duration_ms=duration))
        return dict(status=status, body=body, replay_source=source, duration_ms=duration)


class ExecutionContext:
    def __init__(self, req):
        for key in ("execution_id", "job_id", "case_id", "mode", "input", "input_ref",
                    "config_version", "config_model"):
            setattr(self, key, req.get(key, ""))
        self.trial_idx = req.get("trial_idx", 0)
        self.prefix_history = req.get("prefix_history") or []
        self.tools = req.get("tools") or []
        for key in ("workspace", "config_payload", "endpoints", "inject_headers", "budget"):
            setattr(self, key, req.get(key) or {})
        base = self.endpoints.get("llm_base_url", "").rstrip("/")
        self.llm_base_url = base.removesuffix("/v1") + "/v1"
        self.tool_client = ToolClient(self.endpoints.get("tool_proxy_url", ""), self.inject_headers)
        url = self.endpoints.get("sandbox_exec_url")
        self.sandbox = EvoHelixSandboxEnv(url, self.inject_headers) if url else None

    def llm_client_kwargs(self) -> dict:
        return dict(base_url=self.llm_base_url, api_key="evohelix", default_headers=dict(self.inject_headers))

    def chat_completions(self, messages, *, model=None, max_tokens=None, temperature=None,
                         tools=None, tool_choice=None, timeout=None) -> dict:
        if timeout is None:
            timeout = self.budget.get("timeout_seconds") or 30
        options = dict(model=model or self.config_model, messages=messages, max_tokens=max_tokens,
                       temperature=temperature, tools=tools, tool_choice=tool_choice)
        data = {k: v for k, v in options.items() if v is not None}
        try:
            return _json(self.llm_base_url + "/chat/completions", data,
                         headers=self.inject_headers, timeout=timeout)
        except HTTPError as exc:
            if exc.status == 429 and exc.code == "budget_exceeded":
                raise BudgetExceededError(str(exc)) from exc
            raise

    def build_response(self, output="", *, status="ok", error="", messages=None,
                       patch_files=None, git_diff="", loop_detected=False) -> dict:
        client = self.tool_client
        artifacts = dict(messages=messages or [], patch_files=patch_files or {},
                         git_diff=git_diff, steps=client.steps)
        return dict(status=status, output=output, error=error, tool_calls=client.tool_calls,
                    tool_errors=client.tool_errors, sources=dict(client.sources),
                    loop_detected=loop_detected, artifacts=artifacts)


class _Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/healthz":
            return self.reply(200, {"status": "ok"})
        self.send_error(404)

    def do_POST(self):
        if self.path != self.server.route:
            return self.send_error(404)
        try:
            size = int(self.headers.get("Content-Length", 0))
            req = json.loads(self.rfile.read(max(size, 0)))
        except ValueError:
            return self.reply(400, {"error": "invalid JSON"})
        key = self.server.required
        if not isinstance(req, dict) or not isinstance(req.get(key), str) or not req[key].strip():
            return self.reply(400, {"error": "missing " + key})
        try:
            result = self.server.dispatch(req)
        except (ValueError, KeyError) as exc:
            return self.reply(400, {"error": str(exc)})
        except Exception as exc:
            return self.reply(500, {"error": str(exc)})
        self.reply(200, result)

    def log_message(self, *args):
        pass


class _Server(ThreadingHTTPServer):
    daemon_threads = False

    def __init__(self, handler, host="127.0.0.1", port=8080):
        super().__init__((host, port), _Handler)
        self.handler = handler
        self.thread = None

    def serve(self, install_signals=True):
        previous = {}
        if install_signals and threading.current_thread() is threading.main_thread():
            def stop(*_):
                threading.Thread(target=self.shutdown).start()
            for sig in (signal.SIGTERM, signal.SIGINT):
                previous[sig] = signal.signal(sig, stop)
        try:
            self.serve_forever(poll_interval=0.05)
        finally:
            self.server_close()
            for sig, handler in previous.items():
                signal.signal(sig, handler)

    def start_background(self):
        self.thread = threading.Thread(target=self.serve, daemon=True)
        self.thread.start()
        return self

    def close(self):
        if self.thread:
            self.shutdown()
            self.thread.join()
        else:
            self.server_close()


class EvoHelixAgentServer(_Server):
    route, required = "/v1/invoke", "execution_id"

    def dispatch(self, req):
        ctx = ExecutionContext(req)
        try:
            result = self.handler(ctx)
            return ctx.build_response(result) if isinstance(result, str) else result
        except BudgetExceededError as exc:
            return ctx.build_response(status="budget_exceeded", error=str(exc))
        except TimeoutError as exc:
            return ctx.build_response(status="timeout", error=str(exc))
