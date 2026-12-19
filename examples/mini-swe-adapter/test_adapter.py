import base64
import json
import sys
import unittest
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from urllib.request import Request, urlopen

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sdk" / "python"))

from evohelix_sdk import EvoHelixAgentServer
from .adapter import invoke


class ExampleTests(unittest.TestCase):
    def setUp(self):
        self.calls = []
        self.replies = {}
        owner = self

        class Fake(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                owner.calls.append((self.path, json.loads(body or b"null"), self.headers))
                data = owner.replies[self.path]
                if isinstance(data, list):
                    data = data.pop(0)
                self.send_response(404 if self.path == "/tools/missing" else 200)
                self.end_headers()
                self.wfile.write(json.dumps(data).encode())

            do_GET = do_PUT = do_POST

            def log_message(self, *args):
                pass

        fake = ThreadingHTTPServer(("127.0.0.1", 0), Fake)
        Thread(target=fake.serve_forever, args=(0.01,), daemon=True).start()
        self.addCleanup(fake.server_close)
        self.addCleanup(fake.shutdown)
        self.url = "http://%s:%s" % fake.server_address
        server = EvoHelixAgentServer(invoke, port=0, online_llm_base_url=self.url, online_tool_proxy_url=self.url).start_background()
        self.addCleanup(server.close)
        self.endpoint = "http://%s:%s/v1/invoke" % server.server_address

    def submit(self, req):
        with urlopen(self.endpoint, json.dumps(req).encode(), timeout=3) as response:
            return json.load(response)

    def test_invoke(self):
        self.replies = {
            "/tools/read": {"text": "source"},
            "/exec": dict(exit_code=0, stdout="passed", stderr="", timed_out=False, duration_ms=1),
            "/v1/chat/completions": {"choices": [{"message": {"role": "assistant", "content": "done"}}]},
        }
        req = dict(execution_id="e", input="fix", config_model="m",
                   tools=[dict(name="read", args={"file": "a"})],
                   config_payload=dict(system="primary", commands=["test"],
                                       replay_tools=[dict(name="read", args={"file": "a"})]),
                   endpoints=dict(llm_base_url=self.url, tool_proxy_url=self.url,
                                  sandbox_exec_url=self.url + "/exec"),
                   inject_headers={"X-EvoHelix-Sandbox-Token": "token", "X-Execution-ID": "e"})
        result = self.submit(req)
        self.assertEqual((result["status"], result["output"], result["tool_calls"]), ("ok", "done", 2))
        read, second, run, chat = self.calls
        self.assertEqual(second[2]["X-Occurrence"], "1")
        self.assertEqual(chat[1]["messages"][0], {"role": "system", "content": "primary"})
        self.assertEqual(result["artifacts"]["steps"][0]["status"], 200)
        self.assertEqual(read[2]["X-Occurrence"], "0")
        self.assertEqual(run[1]["command"], ["/bin/sh", "-c", "test"])
        self.assertEqual(run[2]["X-EvoHelix-Sandbox-Token"], "token")
        self.assertIn("passed", str(chat[1]["messages"]))
        self.assertIn("source", str(chat[1]["messages"]))
        self.assertEqual(result["artifacts"]["messages"][-1]["content"], "done")
        del req["config_payload"]["system"]
        del req["endpoints"]["sandbox_exec_url"]
        self.assertEqual(self.submit(req)["output"], "done")
        self.assertEqual(len(self.calls), 7)
        self.assertEqual(self.calls[-1][1]["messages"][0], {"role": "user", "content": "fix"})

    def test_react(self):
        calls = [dict(id=name, type="function", function=dict(name=name, arguments=json.dumps(args)))
                 for name, args in [("missing", {}), ("read", {}), ("run_shell", {"command": "pwd"})]]
        first = dict(choices=[dict(message=dict(role="assistant", tool_calls=calls))])
        done = dict(choices=[dict(message=dict(role="assistant", content="done"))])
        self.replies = {"/v1/chat/completions": [first, done, first], "/tools/missing": {"error": "missing"},
                        "/tools/read": {"text": "abc"}, "/exec": {"stdout": "/work"}}
        req = dict(execution_id="e", input="fix", endpoints=dict(llm_base_url=self.url,
                   tool_proxy_url=self.url, sandbox_exec_url=self.url + "/exec"))
        result = self.submit(req)
        self.assertEqual((result["output"], result["tool_errors"]), ("done", 1))
        self.assertEqual(self.calls[0][1]["tools"][0]["function"]["name"], "run_shell")
        observations = self.calls[-1][1]["messages"][-3:]
        self.assertEqual([m["tool_call_id"] for m in observations], ["missing", "read", "run_shell"])
        for value, obs in zip(["missing", "abc", "/work"], observations):
            self.assertIn(value, obs["content"])
        result = self.submit(dict(req, budget={"max_turns": 1}))
        self.assertEqual((result["status"], result["loop_detected"]), ("error", True))

    def test_online(self):
        self.replies = {"/tools/read": {}, "/v1/chat/completions": {
            "choices": [{"message": {"role": "assistant", "content": "done"}}]}}
        payload = base64.b64encode(b'{"replay_tools":[{"name":"read"}]}').decode()
        with urlopen(Request(self.endpoint.replace("/invoke", "/agent"),
                             b'{"session_id":"s","input":"hi"}', {"X-Config-Payload": payload})) as response:
            self.assertEqual(response.headers["X-Tool-Calls"], "1")
            self.assertEqual(json.loads(base64.b64decode(response.headers["X-Tool-Records"]))[0]["name"], "read")
