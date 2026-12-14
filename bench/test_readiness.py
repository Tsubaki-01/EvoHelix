import io
import os
import tempfile
import unittest
import urllib.error
from types import SimpleNamespace
from unittest.mock import patch

from scenarios.common import Run


class TestReadiness(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.run_case = Run(SimpleNamespace(results_dir=temp.name), "readiness")
        self.base = "http://localhost:28090" if os.name == "nt" else "http://localhost:8090"

    def test_waits_for_http_ready_after_restart(self):
        run = self.run_case
        url = self.base+"/readyz"
        responses = [
            urllib.error.HTTPError(url, 502, "Bad Gateway", {}, io.BytesIO(b"")),
            urllib.error.HTTPError(url, 200, "OK", {}, io.BytesIO(b"")),
        ]
        with patch("scenarios.common.urllib.request.urlopen", side_effect=responses):
            self.assertTrue(run.wait(lambda: run.ready("gateway-b"), "cold gateway", timeout=1, interval=0))
        self.assertEqual([row["status"] for row in run.raw["http"]], [502, 200])
        self.assertEqual([row["url"] for row in run.raw["http"]], [url, url])

    def test_fake_without_readyz_is_not_ready(self):
        for service in ("mock-llm", "demo-tools"):
            with patch.object(self.run_case, "api", side_effect=RuntimeError("HTTP 404")) as api:
                self.assertFalse(self.run_case.ready(service))
                api.assert_called_once_with(service, "/readyz", timeout=2)

    def test_draining_does_not_fall_back_to_metrics(self):
        run = self.run_case
        with patch.object(run, "api", side_effect=RuntimeError("HTTP 503")) as api:
            self.assertFalse(run.ready("gateway"))
            api.assert_called_once_with("gateway", "/readyz", timeout=2)

    def test_normal_requests_still_reject_http_errors(self):
        run = self.run_case
        response = urllib.error.HTTPError(self.base+"/metrics", 502, "Bad Gateway", {}, io.BytesIO(b""))
        with patch("scenarios.common.urllib.request.urlopen", side_effect=response):
            with self.assertRaisesRegex(RuntimeError, "HTTP 502"):
                run.api("gateway-b", "/metrics")


if __name__ == "__main__":
    unittest.main()
