import base64
import json
import signal
import threading
import time
import traceback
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
    def __init__(self, req, *, api_key="evohelix"):
        self.api_key = api_key
        for key in ("session_id", "execution_id", "job_id", "case_id", "mode", "input", "input_ref",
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

    @classmethod
    def from_online(cls, body: dict, headers, *, llm_base_url: str = "", api_key: str = "",
                    tool_proxy_url: str = "") -> "ExecutionContext":
        fields = {key.lower(): value for key, value in headers.items()}

        def header(name):
            return fields.get(name.lower(), "")

        session = body.get("session_id") or header("X-Session-ID")
        if not isinstance(session, str) or not session.strip():
            raise ValueError("missing session_id")
        messages = body.get("messages") or []
        if not isinstance(messages, list) or not all(isinstance(m, dict) for m in messages):
            raise ValueError("invalid messages")
        prompt = body.get("input")
        if not prompt and messages:
            prompt = messages[-1].get("content", "")
            messages = messages[:-1]
        if not isinstance(prompt, str) or not prompt.strip():
            raise ValueError("missing input or messages")

        payload = {}
        encoded = header("X-Config-Payload")
        if encoded:
            payload = json.loads(base64.b64decode(encoded, validate=True))
            if not isinstance(payload, dict):
                raise ValueError("expected config object")
        names = ("X-Replay-Mode", "X-Recording-Set", "X-Case-ID", "X-Source-Trace",
                 "X-Execution-ID", "X-Session-ID")
        req = dict(session_id=session, input=prompt, prefix_history=list(messages),
                   config_payload=payload, config_version=header("X-Config-Version"),
                   config_model=header("X-Config-Model") or body.get("model", ""),
                   inject_headers={name: header(name) for name in names if header(name)},
                   endpoints=dict(llm_base_url=llm_base_url, tool_proxy_url=tool_proxy_url))
        return cls(req, api_key=api_key or "evohelix")

    def gateway_headers(self, *, error_type: str = "", error_tool: str = "",
                        loop_detected: bool = False) -> dict[str, str]:
        client = self.tool_client
        headers = {"X-Tool-Calls": str(client.tool_calls), "X-Tool-Errors": str(client.tool_errors)}
        if loop_detected:
            headers["X-Loop-Detected"] = "true"
        if error_type:
            headers["X-Error-Type"] = error_type
        if error_tool:
            headers["X-Error-Tool"] = error_tool
        if client.steps:
            records = [dict(name=s["tool"], status=s["status"],
                            error_type="tool_error" if s["error"] else "") for s in client.steps]
            headers["X-Tool-Records"] = base64.b64encode(json.dumps(records).encode()).decode()
        return headers

    def llm_client_kwargs(self) -> dict:
        return dict(base_url=self.llm_base_url, api_key=self.api_key, default_headers=dict(self.inject_headers))

    def chat_completions(self, messages, *, model=None, max_tokens=None, temperature=None,
                         tools=None, tool_choice=None, response_format=None, timeout=None) -> dict:
        if timeout is None:
            timeout = self.budget.get("timeout_seconds") or 30
        options = dict(model=model or self.config_model, messages=messages, max_tokens=max_tokens,
                       temperature=temperature, tools=tools, tool_choice=tool_choice,
                       response_format=response_format)
        headers = dict(self.inject_headers)
        if self.api_key and self.api_key != "evohelix":
            headers["Authorization"] = f"Bearer {self.api_key}"
        data = {k: v for k, v in options.items() if v is not None}
        try:
            return _json(self.llm_base_url + "/chat/completions", data,
                         headers=headers, timeout=timeout)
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
    def reply(self, status, body, headers=None):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/healthz":
            return self.reply(200, {"status": "ok"})
        self.send_error(404)

    def do_POST(self):
        online = self.path == "/v1/agent" and self.server.online
        if not online and self.path != self.server.route:
            return self.send_error(404)
        try:
            size = int(self.headers.get("Content-Length", 0))
            req = json.loads(self.rfile.read(max(size, 0)))
        except ValueError:
            return self.reply(400, {"error": "invalid JSON"})
        if online:
            if not isinstance(req, dict):
                return self.reply(400, {"error": "expected JSON object"})
            try:
                ctx = ExecutionContext.from_online(req, self.headers, **self.server.online)
            except ValueError as exc:
                return self.reply(400, {"error": str(exc)})
            try:
                result = self.server.invoke(ctx)
            except Exception as exc:
                traceback.print_exc()
                return self.reply(500, ctx.build_response(status="error", error=str(exc)),
                                  ctx.gateway_headers(error_type="error"))
            status = result["status"]
            code = {"ok": 200, "budget_exceeded": 429, "timeout": 504}.get(status, 502)
            headers = ctx.gateway_headers(error_type="" if code == 200 else status,
                                          loop_detected=bool(result.get("loop_detected")))
            return self.reply(code, result, headers)
        key = self.server.required
        if not isinstance(req, dict) or not isinstance(req.get(key), str) or not req[key].strip():
            return self.reply(400, {"error": "missing " + key})
        try:
            result = self.server.dispatch(req)
        except Exception as exc:
            traceback.print_exc()
            return self.reply(500, {"error": str(exc)})
        self.reply(200, result)

    def log_message(self, *args):
        pass


class _Server(ThreadingHTTPServer):
    daemon_threads = False
    online = None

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

    def __init__(self, handler, host="127.0.0.1", port=8080, *, online_llm_base_url="",
                 online_api_key="", online_tool_proxy_url=""):
        super().__init__(handler, host, port)
        if online_llm_base_url:
            self.online = dict(llm_base_url=online_llm_base_url, api_key=online_api_key,
                               tool_proxy_url=online_tool_proxy_url)

    def dispatch(self, req):
        return self.invoke(ExecutionContext(req))

    def invoke(self, ctx):
        try:
            result = self.handler(ctx)
            return ctx.build_response(result) if isinstance(result, str) else result
        except BudgetExceededError as exc:
            return ctx.build_response(status="budget_exceeded", error=str(exc))
        except TimeoutError as exc:
            return ctx.build_response(status="timeout", error=str(exc))
