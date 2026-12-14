import contextlib
import json
import types
import unittest
from unittest.mock import Mock, patch

from scenarios import m2_sse_wal


class TestCaptureFailure(unittest.TestCase):
    def test_offload_checks_each_gateway_input(self):
        run = Mock(id="m2", raw={})
        inputs = {}

        def capture(service, path, body, headers):
            if len(body["input"]) > 65536:
                trace = headers["traceparent"].split("-")[1]
                inputs[trace] = body["input"].encode()

        run.api.side_effect = capture
        run.ck.side_effect = lambda _: json.dumps({"data": [
            {"trace_id": trace, "input_ref": trace} for trace in inputs]})
        run.object.side_effect = inputs.__getitem__
        m2_sse_wal.check_oversized(run)
        self.assertEqual(sorted(map(len, inputs.values())), [128 << 10, 256 << 10, 512 << 10])
        run.check.assert_any_call("oversized_offload", True)
        self.assertEqual(run.object.call_count, 3)

    def test_records_missing_capture_and_continues_to_small_budget(self):
        class SmallBudgetStarted(Exception):
            pass

        def configure(services):
            if services.get("gateway", {}).get("COLLECTOR_BUDGET_BYTES") == 32 << 20:
                raise SmallBudgetStarted

        def wait(fn, description, **kwargs):
            if description == "all unique anomalies in ClickHouse":
                raise RuntimeError("timeout after 180s: " + description)

        run = types.SimpleNamespace(
            args=types.SimpleNamespace(quick=False, concurrency=1000),
            configure=configure, load=Mock(return_value={"errors": 0, "anomaly_trace_ids": ["missing"]}),
            metrics=Mock(return_value={}), goroutines=Mock(return_value=10),
            profile=Mock(), paused=lambda _: contextlib.nullcontext(),
            wait=wait, check=Mock(), raw={}, report={},
        )
        with patch.object(m2_sse_wal, "captured", return_value=0), \
                patch.object(m2_sse_wal, "metric", return_value=0), \
                patch.object(m2_sse_wal.time, "sleep"), \
                patch.object(m2_sse_wal.time, "monotonic", side_effect=[0, 181]):
            with self.assertRaises(SmallBudgetStarted):
                m2_sse_wal.run(run)
        run.check.assert_any_call("optimized-268435456_capture", False, expected=1, captured=0)


if __name__ == "__main__":
    unittest.main()
