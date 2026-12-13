import unittest
from unittest.mock import Mock

from scenarios import m3_replay, m6_k3s_sandbox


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

    def test_m6_wait_request_uses_string_metadata(self):
        request = m6_k3s_sandbox.wait_request("job/case")
        self.assertEqual(request["request_id"], "job/case/1/0")
        self.assertEqual(request["metadata"], {"task_id": "job/case", "attempt_id": "1", "step": "0", "kind": "agent"})
        self.assertFalse({"task_id", "attempt_id", "current_step", "kind"}.intersection(request))
