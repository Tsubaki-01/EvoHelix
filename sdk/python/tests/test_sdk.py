import base64
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from urllib.error import HTTPError as WireError
from urllib.request import Request, urlopen

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from evohelix_sdk import (BudgetExceededError, EvoHelixAgentServer, EvoHelixOptimizerServer,
                          ExecutionContext, HTTPError, PlatformClient, SandboxError)


def send(server, path, data=None):
    url = "http://%s:%s" % server.server_address + path
    with urlopen(Request(url, data), timeout=3) as response:
        return json.load(response)


class SDKTests(unittest.TestCase):
    def setUp(self):
        self.requests = []
        self.reply = 200, b'{"ok":true}'
        owner = self

        class Proxy(BaseHTTPRequestHandler):
            def do_GET(self):
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                owner.requests.append((self.command, self.path, json.loads(body or b"null"), self.headers))
                status, data = owner.reply
                self.send_response(status)
                self.send_header("X-Replay-Source", "recording")
                self.end_headers()
                self.wfile.write(data)

            do_POST = do_PATCH = do_PUT = do_GET

            def log_message(self, *args):
                pass

        proxy = ThreadingHTTPServer(("127.0.0.1", 0), Proxy)
        Thread(target=proxy.serve_forever, args=(0.01,), daemon=True).start()
        self.addCleanup(proxy.server_close)
        self.addCleanup(proxy.shutdown)
        self.url = "http://%s:%s" % proxy.server_address
        self.headers = {"X-EvoHelix-Sandbox-Token": "tok", "X-Execution-ID": "exec",
                        "X-EvoHelix-Lane": "A"}
        self.req = dict(execution_id="exec", config_model="m", inject_headers=self.headers,
                        endpoints=dict(llm_base_url=self.url, tool_proxy_url=self.url))
        self.ctx = ExecutionContext(self.req)

    def start(self, cls, handler):
        server = cls(handler, host="127.0.0.1", port=0)
        server.start_background()
        self.addCleanup(server.close)
        return server

    def test_online(self):
        def handler(ctx):
            ctx.tool_client.call("read", {})
            return ctx.build_response([ctx.config_payload, ctx.config_model, ctx.input, ctx.prefix_history], loop_detected=True)

        server = EvoHelixAgentServer(handler, port=0, online_llm_base_url=self.url,
                                    online_tool_proxy_url=self.url).start_background()
        self.addCleanup(server.close)
        url = "http://%s:%s/v1/agent" % server.server_address
        headers = {"X-Config-Payload": base64.b64encode(b'{"system":"s"}').decode(),
                   "X-Config-Model": "m", "X-Replay-Mode": "record", "X-Session-ID": "sid"}
        body = b'{"messages":[{"content":"a"},{"content":"b"}]}'
        with urlopen(Request(url, body, headers)) as response:
            self.assertEqual(json.load(response)["output"], [{"system": "s"}, "m", "b", [{"content": "a"}]])
            self.assertEqual(response.headers["X-Tool-Calls"], "1")
            self.assertEqual(response.headers["X-Tool-Errors"], "0")
            self.assertEqual(response.headers["X-Loop-Detected"], "true")
            self.assertEqual(json.loads(base64.b64decode(response.headers["X-Tool-Records"])),
                             [dict(name="read", status=200, error_type="")])
        self.assertEqual(self.requests[0][3]["X-Replay-Mode"], "record")
        for data, extra in [(body, {}), (b'{}', headers), (b'[]', headers),
                            (body, {**headers, "X-Config-Payload": "!!"}),
                            (body, {**headers, "X-Config-Payload": "W10="})]:
            with self.assertRaises(WireError) as caught:
                urlopen(Request(url, data, extra))
            self.assertEqual(caught.exception.code, 400)

    def test_online_errors(self):
        def handler(ctx):
            ctx.tool_client.call("read", {})
            if ctx.input == "budget":
                raise BudgetExceededError("limit")
            if ctx.input == "timeout":
                raise TimeoutError("slow")
            if ctx.input == "exception":
                raise RuntimeError("failed")
            return ctx.build_response(status="error")

        server = EvoHelixAgentServer(handler, port=0, online_llm_base_url=self.url,
                                    online_tool_proxy_url=self.url).start_background()
        self.addCleanup(server.close)
        for prompt, code, status in [("budget", 429, "budget_exceeded"), ("timeout", 504, "timeout"),
                                     ("exception", 500, "error"), ("failure", 502, "error")]:
            with self.assertRaises(WireError) as caught:
                send(server, "/v1/agent", json.dumps(dict(session_id="s", input=prompt)).encode())
            with caught.exception as response:
                self.assertEqual((response.code, response.headers["X-Error-Type"]), (code, status))
                self.assertEqual(response.headers["X-Tool-Calls"], "1")
                self.assertEqual(json.load(response)["status"], status)

    def test_custom_chat(self):
        ctx = ExecutionContext(self.req, api_key="secret")
        ctx.chat_completions([], response_format={"type": "json_object"})
        self.assertEqual(self.requests[0][2]["response_format"], {"type": "json_object"})
        self.assertEqual(self.requests[0][3]["Authorization"], "Bearer secret")
        self.assertNotIn("Authorization", ctx.inject_headers)

    def test_polling(self):
        client = PlatformClient(self.url, self.url, self.url)
        client.update_experiment_status("a/b", "promoted", "r")
        client.get_route()
        self.assertEqual(self.requests[0][:3], ("PATCH", "/v2/experiments/a%2Fb",
                                                {"status": "promoted", "release_id": "r"}))
        self.assertEqual(self.requests[1][:2], ("GET", "/route"))
        for wait, getter, pending, end in [
            (client.wait_job, "get_job", "RUNNING", "COMPLETED"),
            (client.wait_release, "get_release", "SEALED_GATE_PENDING", "ACTIVE"),
        ]:
            with patch.object(client, getter, side_effect=[dict(status=pending), dict(status=end)]):
                self.assertEqual(wait("id", poll_interval=0)["status"], end)
            with patch.object(client, getter, return_value=dict(status=pending)):
                with self.assertRaises(TimeoutError):
                    wait("id", timeout=0)

        for terminal, expected in [(False, "READY_FOR_CANARY"), (True, "ACTIVE")]:
            statuses = ["GATE_PENDING", "READY_FOR_CANARY", "CANARY", "ACTIVE"]
            with patch.object(client, "get_release", side_effect=[dict(status=s) for s in statuses]):
                self.assertEqual(client.wait_release("id", terminal=terminal, poll_interval=0)["status"], expected)

    def test_servers(self):
        for cls, path, key, handler in [
            (EvoHelixAgentServer, "/v1/invoke", "execution_id", lambda ctx: ctx.execution_id),
            (EvoHelixOptimizerServer, "/v1/optimize", "trigger_id",
             lambda req, client: dict(accepted=True, run_id=req["trigger_id"], message="ok")),
        ]:
            server = self.start(cls, handler)
            self.assertEqual(send(server, "/healthz"), {"status": "ok"})
            for data in (b"[", b"[]", b"{}", json.dumps({key: " "}).encode()):
                with self.assertRaises(WireError) as error:
                    send(server, path, data)
                self.assertEqual(error.exception.code, 400)
            result = send(server, path, json.dumps({key: "id"}).encode())
            self.assertEqual(result.get("output", result.get("run_id")), "id")

    def test_replay(self):
        client = self.ctx.tool_client
        for name, args in [("read", {"a": 1, "b": 2}), ("read", {"b": 2, "a": 1}),
                           ("read", {"a": 2}), ("write", {"a": 2})]:
            result = client.call(name, args)
            method, path, body, headers = self.requests[-1]
            self.assertEqual((method, path, body), ("POST", "/tools/" + name, args))
            for k, v in self.headers.items():
                self.assertEqual(headers[k], v)
            self.assertEqual(headers["Content-Type"], "application/json")
            self.assertEqual(result["body"], {"ok": True})
            self.assertEqual(result["replay_source"], "recording")
        self.assertEqual([r[3]["X-Occurrence"] for r in self.requests], ["0", "1", "0", "0"])
        self.reply = 502, b"failed"
        with self.assertRaises(HTTPError) as error:
            client.call("write", {})
        self.assertEqual(error.exception.body, "failed")
        response = self.ctx.build_response()
        self.assertEqual((response["tool_calls"], response["tool_errors"]), (5, 1))
        self.assertEqual(response["sources"], {"recording": 5})
        steps = response["artifacts"]["steps"]
        self.assertEqual(len(steps), 5)
        self.assertEqual(steps[-1]["replay_source"], "recording")
        self.assertEqual([step["status"] for step in steps], [200, 200, 200, 200, 502])
        for step in steps:
            self.assertIsInstance(step["status"], int)
        with patch("evohelix_sdk.agent.urlopen", side_effect=OSError("offline")):
            with self.assertRaises(OSError):
                client.call("read", {})
        self.assertEqual(client.steps[-1]["status"], 0)
        self.assertIsInstance(steps[0]["duration_ms"], int)

    def test_chat_timeout(self):
        with patch("evohelix_sdk.agent._json") as request:
            for budget, explicit, expected in [(0, None, 30), (12, None, 12), (12, 3, 3)]:
                self.ctx.budget["timeout_seconds"] = budget
                self.ctx.chat_completions([], timeout=explicit)
                self.assertEqual(request.call_args.kwargs["timeout"], expected)

    def test_handler_errors(self):
        for exc in (KeyError("id"), ValueError("bad"), RuntimeError("fail")):
            def handler(ctx):
                raise exc
            with self.assertRaises(WireError) as caught:
                send(self.start(EvoHelixAgentServer, handler), "/v1/invoke", b'{"execution_id":"e"}')
            self.assertEqual(caught.exception.code, 500)

    def test_chat(self):
        for suffix in ("", "/", "/v1", "/v1/"):
            self.req["endpoints"]["llm_base_url"] = self.url + suffix
            ctx = ExecutionContext(self.req)
            self.assertEqual(ctx.llm_client_kwargs(), dict(base_url=self.url + "/v1",
                             api_key="evohelix", default_headers=self.headers))
            self.assertEqual(ctx.chat_completions([], temperature=0), {"ok": True})
            _, path, body, headers = self.requests[-1]
            self.assertEqual(path, "/v1/chat/completions")
            self.assertEqual(body, dict(messages=[], model="m", temperature=0))
            self.assertEqual(headers["X-EvoHelix-Lane"], "A")
        self.reply = 429, b'{"error":{"code":"rate_limit"}}'
        with self.assertRaises(HTTPError) as caught:
            ctx.chat_completions([])
        self.assertEqual((caught.exception.status, caught.exception.code), (429, "rate_limit"))

    def test_budget_and_timeout(self):
        self.reply = 429, b'{"error":{"code":"budget_exceeded","message":"limit"}}'

        def slow(ctx):
            raise TimeoutError("late")

        for handler, status, message in [(lambda c: c.chat_completions([]), "budget_exceeded", "limit"),
                                         (slow, "timeout", "late")]:
            result = send(self.start(EvoHelixAgentServer, handler), "/v1/invoke",
                          json.dumps(self.req).encode())
            self.assertEqual((result["status"], result["error"]), (status, message))

    def test_sandbox(self):
        self.assertIsNone(self.ctx.sandbox)
        self.req["endpoints"]["sandbox_exec_url"] = self.url + "/exec"
        env = ExecutionContext(self.req).sandbox
        reply = dict(exit_code=0, stdout="hi", stderr="", duration_ms=2, timed_out=False)
        self.reply = 200, json.dumps(reply).encode()
        for cmd, argv, timeout in [("ls", ["/bin/sh", "-c", "ls"], None), (["ls"], ["ls"], 7)]:
            self.assertEqual(env.execute(cmd, timeout=timeout), reply)
            method, path, body, headers = self.requests[-1]
            self.assertEqual((method, path, body), ("POST", "/exec",
                             dict(command=argv, timeout_seconds=timeout or 30)))
            for key in ("X-EvoHelix-Sandbox-Token", "X-Execution-ID"):
                self.assertEqual(headers[key], self.headers[key])
        self.reply = 503, b"down"
        with self.assertRaises(SandboxError):
            env.execute("ls")

    def test_platform(self):
        client = PlatformClient(self.url + "/s/", self.url + "/b", self.url + "/r")
        v, data = "a/b c", {"version": "v"}
        for method, path, call, args in [
            ("GET", "/b/v2/jobs/a%2Fb%20c/diagnostics", client.diagnostics, [v]),
            ("POST", "/b/v2/judge/calibrate", client.calibrate, [data]),
            ("GET", "/b/v2/judge/calibrations/a%2Fb%20c", client.get_calibration, [v]),
            ("POST", "/b/v2/benchmark/mine", client.mine, [data]),
            ("POST", "/b/v2/experiments", client.record_experiment, [data]),
            ("GET", "/b/v2/experiments?dataset_version=a%2Fb+c", client.list_experiments, [v]),
            ("GET", "/b/v2/experiments/pareto?dataset_version=a%2Fb+c", client.pareto_frontier, [v]),
            ("GET", "/b/v2/triage?status=a%2Fb+c", client.triage, [v]),
            ("PUT", "/s/v2/configs/a%2Fb%20c", client.put_config, [v, data]),
            ("GET", "/s/v2/configs/a%2Fb%20c", client.get_config, [v]),
            ("PUT", "/s/v2/datasets/a%2Fb%20c", client.put_dataset, [v, data]),
            ("GET", "/s/v2/datasets/a%2Fb%20c/summary", client.dataset_summary, [v]),
            ("POST", "/s/v2/jobs", client.create_job, [data]),
            ("GET", "/s/v2/jobs/a%2Fb%20c", client.get_job, [v]),
            ("POST", "/s/v2/jobs/ab-compare", client.ab_compare, [data]),
            ("GET", "/s/v2/jobs/compare?a=a%2Fb+c&b=x%26y", client.compare_jobs, [v, "x&y"]),
            ("PUT", "/r/v2/sealed-datasets/a%2Fb%20c", client.put_sealed_dataset, [v, data]),
            ("POST", "/r/releases", client.create_release, [data]),
            ("GET", "/r/releases/a%2Fb%20c", client.get_release, [v]),
        ]:
            self.assertEqual(call(*args), {"ok": True})
            self.assertEqual(self.requests[-1][:3], (method, path, None if method == "GET" else data))
        for call, path in [(client.list_experiments, "experiments"),
                           (client.pareto_frontier, "experiments/pareto"), (client.triage, "triage")]:
            call()
            self.assertEqual(self.requests[-1][1], "/b/v2/" + path)
        client.promote_release(v, 2)
        self.assertEqual(self.requests[-1][:3], ("POST", "/r/releases/a%2Fb%20c/promote", {"expected_stage": 2}))
        self.reply = 404, b'{"error":{"code":"missing"}}'
        with self.assertRaises(HTTPError) as caught:
            client.get_job(v)
        self.assertEqual(caught.exception.code, "missing")
