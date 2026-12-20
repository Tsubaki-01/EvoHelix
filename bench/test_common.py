import json
import os
import subprocess
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from scenarios.common import Run, cases, mock_env, histogram_percentile, host_ports, metric, parse_metrics


class TestBenchCommon(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.run_case = Run(SimpleNamespace(results_dir=temp.name, local=True, timeout=5), "common")

    def test_testbed(self):
        with patch.object(self.run_case, "command") as command:
            self.run_case.compose("ps")
        args = command.call_args.args[0]
        self.assertEqual(args[args.index("--profile")+1], "testbed")
        env = mock_env("20ms", "0ms", {"gpt4o": {"rpm": 20, "tpm": 100}})
        models = {m["id"]: m for m in json.loads(env["MODELS_CONFIG"])}
        self.assertEqual(set(models), {"gpt4o", "vllm-qwen"})
        self.assertEqual((models["gpt4o"]["rpm"], models["gpt4o"]["tpm"]), (20, 100))
        for m in models.values():
            self.assertEqual(m["provider"], "mock")
            self.assertEqual(m["base_url"], "http://mock-llm:8080/v1")
            self.assertEqual((m["first_delay"], m["chunk_delay"]), ("20ms", "0ms"))
            self.assertGreater(m["input_price_per_million_micros"], 0)

    def test_exact_labels_and_escapes(self):
        snapshot = parse_metrics('requests{x_stage="5"} 10\nrequests{stage="5",name="a,\\"b"} 3\n'
                                 'wait_bucket{x_stage="5",le="20"} 100\nwait_bucket{stage="5",le="10"} 2')
        self.assertEqual(metric(snapshot, "requests", stage=5), 3)
        self.assertEqual(metric(snapshot, "requests", name='a,"b'), 3)
        self.assertEqual(histogram_percentile(snapshot, "wait", .5, stage=5), 5)

    def test_compose_and_host_ports(self):
        run = self.run_case
        run.built, run.binary = True, "loadgen"
        with patch.object(run, "command") as command:
            run.compose("ps")
            parts = [str(p) for p in command.call_args.args[0]]
            self.assertEqual(any(p.endswith("compose.windows.yml") for p in parts), os.name == "nt")
            (run.path / "local.json").write_text('{"completed":2}')
            run.load("hotpath", "local", url="http://gateway-b:8080/v1/agent")
            port = 28090 if os.name == "nt" else 8090
            self.assertIn(f"http://localhost:{port}/v1/agent", command.call_args.args[0])

    def test_platform_port_mapping(self):
        for system, first, second in (("nt", 28080, 28090), ("posix", 8080, 8090)):
            with patch("scenarios.common.os.name", system):
                ports = host_ports()
                self.assertEqual(ports["gateway"], first)
                self.assertEqual(ports["gateway-b"], second)
                self.assertEqual(ports["inference-proxy"], first+9)
                self.assertEqual(ports["benchmark-service"], first+6)
                self.assertEqual(ports["mock-llm"], 18080)
                self.assertNotIn("evolution-worker", ports)
                with patch.object(self.run_case, "command") as command:
                    self.run_case.compose("ps")
                    args = [str(part) for part in command.call_args.args[0]]
                    self.assertEqual(any(p.endswith("compose.windows.yml") for p in args), system == "nt")

    def test_load_keeps_original_error_and_valid_evidence(self):
        run = self.run_case
        run.built, run.binary = True, "loadgen"
        with patch.object(run, "command", side_effect=subprocess.TimeoutExpired("loadgen", 5)):
            for content in (None, "{", '{"completed":1}'):
                if content:
                    (run.path / "failed.json").write_text(content)
                with self.assertRaises(subprocess.TimeoutExpired):
                    run.load("sse", "failed")
        self.assertEqual(run.raw["rounds"], [{"label": "failed", "completed": 1}])

    def test_judge_case_and_config_envelope(self):
        oracle = cases(1, judge="gpt4o")[0]["oracle"]
        self.assertEqual(oracle["model"], "gpt4o")
        self.assertTrue(oracle["rubric"])
        with patch.object(self.run_case, "api") as api:
            self.run_case.put_config("v", system="brief")
            self.assertEqual(api.call_args.args[2]["payload"]["system"], "brief")
            self.assertNotIn("system", api.call_args.args[2])
