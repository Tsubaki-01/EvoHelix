import unittest
import json
import threading
from unittest.mock import Mock

from scenarios import m3_replay, m4_inference, m5_scheduler_chaos, m6_k3s_sandbox


class TestV2Scenarios(unittest.TestCase):
    def test_m3_requires_one_matching_intent_and_no_live_writes(self):
        intent = {"tool": "write", "args": {"id": "unrecorded-write"}, "source": "mock_write"}
        for intents, count, expected in (([intent], 10, True), ([], 10, False), ([intent, intent], 10, False),
                                         ([dict(intent, args={})], 10, False), ([intent], 11, False)):
            with self.subTest(intents=intents, count=count):
                run = Mock(id="m3")
                run.api.side_effect = [{"write": 10}, {}, intents, {"write": count}]
                m3_replay.check_write_intent(run, "set", "case")
                execution = run.api.call_args_list[1].kwargs["headers"]["X-Execution-ID"]
                self.assertEqual(run.api.call_args_list[2].args, ("replay-proxy", f"/v2/executions/{execution}/writes"))
                self.assertEqual(run.check.call_args.args, ("write_intent_recorded", expected))

    def test_online_calls_inference_proxy(self):
        run = Mock(id="run")
        stop = threading.Event()
        run.api.side_effect = lambda *args, **kwargs: stop.set()
        rows = []
        m4_inference.online(run, stop, rows)
        call = run.api.call_args
        self.assertEqual(call.args[:2], ("inference-proxy", "/v1/chat/completions"))
        self.assertEqual(call.kwargs["headers"]["X-EvoHelix-Lane"], "online")
        self.assertEqual(call.args[2]["messages"][0]["role"], "user")
        self.assertEqual(len(rows), 1)

    def test_chaos_tracks_agent_step_and_own_stderr(self):
        run = Mock()
        run.pg_rows.return_value = []
        m5_scheduler_chaos.task(run, "job")
        self.assertIn("current_step=0", run.pg_rows.call_args.args[0])
        run.compose.return_value = "worker1"
        run.command.return_value = ("", '{"worker_id":"id"}')
        self.assertEqual(m5_scheduler_chaos.worker_for(run, "id"), "worker1")

    def test_m6_wait_request_uses_string_metadata(self):
        request = m6_k3s_sandbox.wait_request("job/case")
        self.assertEqual(request["request_id"], "job/case/1/1")
        self.assertEqual(request["metadata"], {"task_id": "job/case", "attempt_id": "1", "step": "1", "kind": "judge"})
        messages = request["input"]["messages"]
        self.assertTrue(messages[0]["content"].startswith("EVOHELIX_JUDGE:"))
        pair = json.loads(messages[1]["content"])
        self.assertIn(pair["expected"], pair["output"])
        self.assertFalse({"task_id", "attempt_id", "current_step", "kind"}.intersection(request))
