import json
import os
from unittest.mock import patch
import sys
import unittest
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
from urllib.request import urlopen

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sdk" / "python"))

from evohelix_sdk import EvoHelixOptimizerServer
from . import optimizer


class ExampleTests(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ, OPTIMIZER_ASYNC="", OPTIMIZER_LLM_URL="", OPTIMIZER_WAIT_RELEASE="", OPTIMIZER_POLL_INTERVAL="0")
        env.start()
        self.addCleanup(env.stop)
        self.calls = []
        self.replies = {}
        owner = self

        class Fake(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                owner.calls.append((self.path, json.loads(body or b"null"), self.headers))
                data = owner.replies[self.path]
                if callable(data):
                    data = data()
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps(data).encode())

            def do_PATCH(self):
                owner.patch_path = self.path
                self.do_POST()

            do_GET = do_PUT = do_POST

            def log_message(self, *args):
                pass

        fake = ThreadingHTTPServer(("127.0.0.1", 0), Fake)
        Thread(target=fake.serve_forever, args=(0.01,), daemon=True).start()
        self.addCleanup(fake.server_close)
        self.addCleanup(fake.shutdown)
        self.url = "http://%s:%s" % fake.server_address
        server = EvoHelixOptimizerServer(optimizer.handle, port=0).start_background()
        self.addCleanup(server.close)
        self.endpoint = "http://%s:%s/v1/optimize" % server.server_address

    def submit(self, req):
        with urlopen(self.endpoint, json.dumps(req).encode(), timeout=3) as response:
            return json.load(response)

    def trigger(self, **options):
        endpoints = dict.fromkeys(["scheduler_url", "benchmark_url", "release_url"], self.url)
        return self.submit(dict(trigger_id="t", parent_version="p", visible_dataset_version="d",
                                platform_endpoints=endpoints, **options))

    def prepare_comparison(self):
        cand_stats = {"pass_rate": 0.8, "pass_pow_k": 0.7, "pass_at_k": 0.9, "calls": 10, "errors": 1, "cost_micros": 10, "p99": 42, "safety_vetos": 0}
        self.want_metrics = {"pass_rate": 0.8, "pass_pow_k": 0.7, "pass_at_k": 0.9, "tool_error_rate": 0.1, "cost_micros": 10, "p99_latency_ms": 42, "safety_vetos": 0}
        self.replies = {
            "/v2/datasets/d/summary": {"uses_judge": True, "judge_version": "j"},
            "/v2/judge/calibrations/j": {"passed": True},
            "/v2/jobs/job/diagnostics": {"issue": "missing tests"},
            "/v2/configs/p": {"version": "p", "model": "m", "payload": {"system": "solve", "temperature": 0}},
            "/v2/configs/p-t": {},
            "/v2/jobs/ab-compare": {"baseline_job_id": "a", "candidate_job_id": "b"},
            "/v2/jobs/a": {"status": "COMPLETED"},
            "/v2/jobs/b": {"status": "COMPLETED"},
            "/v2/jobs/compare?a=a&b=b": {"candidate": cand_stats, "baseline": {"pass_rate": 0.6}},
            "/v2/experiments": {},
            "/v2/experiments/pareto?dataset_version=d": [{"config_version": "p-t"}],
            "/releases": {"release_id": "r"},
        }

    def test_optimize(self):
        self.prepare_comparison()
        want_metrics = self.want_metrics
        result = self.trigger(job_id="job", sealed_dataset_ref="sealed")
        self.assertTrue(result["accepted"])
        self.assertEqual(result["run_id"], "t")
        self.assertIn("release r", result["message"])
        self.assertEqual([c[0] for c in self.calls], list(self.replies))
        bodies = {path: body for path, body, _ in self.calls}
        config = bodies["/v2/configs/p-t"]
        prompt = config["payload"]["system"]
        self.assertTrue(prompt.startswith("solve"))
        self.assertIn("missing tests", prompt)
        self.assertEqual(config, {"model": "m", "payload": {"system": prompt, "temperature": 0}})
        self.assertEqual(bodies["/v2/jobs/ab-compare"], dict(dataset_version="d", baseline_config="p",
                                                          candidate_config="p-t"))
        record = bodies["/v2/experiments"]
        self.assertTrue(record.pop("hypothesis"))
        self.assertTrue(record.pop("mutation_summary"))
        self.assertEqual(record, dict(experiment_id="exp-t", parent_version="p", config_version="p-t",
                                      dataset_version="d", job_id="b", metrics=want_metrics, status="recorded"))
        self.assertEqual(bodies["/releases"], dict(dataset_version="d", parent_version="p", config_version="p-t",
                                                   baseline_job_id="a", candidate_job_id="b",
                                                   primary_metric="pass_rate", sealed_dataset_version="sealed"))
        self.calls.clear()
        self.replies["/v2/datasets/d/summary"]["uses_judge"] = False
        self.trigger(cluster_summary={"issue": "wrong path"})
        self.assertNotIn("/v2/judge/calibrations/j", [c[0] for c in self.calls])
        self.assertIn("wrong path", self.calls[2][1]["payload"]["system"])
        self.assertNotIn("sealed_dataset_version", self.calls[-1][1])

    def test_failed_calibration(self):
        self.replies["/v2/datasets/d/summary"] = {"uses_judge": True, "judge_version": "j"}
        self.replies["/v2/judge/calibrations/j"] = {"passed": False}
        self.assertEqual(self.trigger(), dict(accepted=False, run_id="t", message="Judge calibration failed"))
        self.assertEqual(len(self.calls), 2)

    def test_rejections(self):
        for veto, rate, sig, status in [(1, .9, {}, "rejected_safety"), (0, .6, {}, "rejected_gate"),
                                        (0, .8, {"significant": False}, "rejected_gate")]:
            self.prepare_comparison()
            self.calls.clear()
            comparison = self.replies["/v2/jobs/compare?a=a&b=b"]
            comparison["candidate"].update(safety_vetos=veto, pass_rate=rate)
            if sig:
                comparison["significance"] = sig
            self.assertFalse(self.trigger()["accepted"])
            self.assertEqual(self.calls[-1][0], "/v2/experiments")
            self.assertEqual(self.calls[-1][1]["status"], status)

    def test_reflect_and_wait(self):
        self.prepare_comparison()
        os.environ.update(OPTIMIZER_LLM_URL=self.url + "/v1", OPTIMIZER_WAIT_RELEASE="true", OPTIMIZER_WAIT_TERMINAL="yes",
                          OPTIMIZER_LLM_API_KEY="key", OPTIMIZER_LLM_MODEL="reflect")
        proposal = dict(system="new", hypothesis="h", mutation_summary="change")
        self.replies["/v1/chat/completions"] = {"choices": [{"message": {
            "content": "```json\n" + json.dumps(proposal) + "\n```"}}]}
        self.replies["/v2/jobs/a"] = iter([dict(status="RUNNING"), dict(status="COMPLETED")]).__next__
        self.replies["/releases/r"] = iter(dict(status=s) for s in ("READY_FOR_CANARY", "CANARY", "ACTIVE")).__next__
        self.replies["/v2/experiments/exp-t"] = {}
        criteria = {"visible_criteria": ["failed criterion"]}
        result = self.trigger(job_id="job", baseline_version="stable", cluster_summary=criteria)
        self.assertTrue(result["accepted"])
        self.assertEqual((result["release_id"], result["release_status"], result["candidate_version"],
                          result["experiment_id"]), ("r", "ACTIVE", "p-t", "exp-t"))
        self.assertEqual(result["comparison"], self.replies["/v2/jobs/compare?a=a&b=b"])
        self.assertEqual([c[0] for c in self.calls].count("/v2/jobs/a"), 2)
        calls = {path: (body, headers) for path, body, headers in self.calls}
        body, headers = calls["/v1/chat/completions"]
        reflection = json.loads(body["messages"][1]["content"])
        self.assertIn("/v2/configs/p", calls)
        self.assertEqual(reflection["parent_prompt"], "solve")
        self.assertEqual(reflection["evidence"], {"diagnostics": {"issue": "missing tests"}, "cluster_summary": criteria})
        self.assertEqual(calls["/v2/jobs/ab-compare"][0]["baseline_config"], "stable")
        self.assertEqual(calls["/releases"][0]["parent_version"], "stable")
        self.assertEqual(calls["/v2/experiments"][0]["parent_version"], "p")
        self.assertEqual((headers["X-EvoHelix-Execution-ID"], body["temperature"], body["max_tokens"]),
                         ("opt-t", 0, 1500))
        self.assertEqual((body["model"], headers["X-EvoHelix-Lane"], headers["Authorization"]),
                         ("reflect", "eval", "Bearer key"))
        self.assertEqual(calls["/v2/configs/p-t"][0]["payload"]["system"], "new")
        self.assertEqual(calls["/v2/experiments"][0]["hypothesis"], "h")
        self.assertEqual(self.patch_path, "/v2/experiments/exp-t")
        self.assertEqual(self.calls[-1][1], dict(status="promoted", release_id="r"))

    def test_async_server(self):
        os.environ["OPTIMIZER_ASYNC"] = "true"
        started, finish = Event(), Event()

        def blocked(req, client):
            started.set()
            finish.wait(5)

        with patch.object(optimizer, "optimize", blocked):
            try:
                self.assertEqual(self.trigger(), dict(accepted=True, run_id="t", message="queued"))
                self.assertTrue(started.wait(1))
            finally:
                finish.set()
