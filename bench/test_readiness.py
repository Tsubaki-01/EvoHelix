import io
import unittest
import urllib.error
from unittest.mock import patch, call

from scenarios.common import Run


class TestReadiness(unittest.TestCase):
    def test_waits_for_http_ready_after_restart(self):
        run = Run.__new__(Run)
        run.raw = {"http": []}
        url = "http://localhost:28089/readyz"
        responses = [
            urllib.error.HTTPError(url, 502, "Bad Gateway", {}, io.BytesIO(b"")),
            urllib.error.HTTPError(url, 200, "OK", {}, io.BytesIO(b"")),
        ]
        with patch("scenarios.common.urllib.request.urlopen", side_effect=responses):
            self.assertTrue(run.wait(lambda: run.ready("gateway-b"), "cold gateway", timeout=1, interval=0))
        self.assertEqual([row["status"] for row in run.raw["http"]], [502, 200])
        self.assertEqual([row["url"] for row in run.raw["http"]], [url, url])

    def test_fake_without_readyz_falls_back_to_metrics(self):
        run = Run.__new__(Run)
        for service in ("mock-llm", "demo-tools"):
            with patch.object(run, "api", side_effect=[RuntimeError("HTTP 404"), "ok"]) as api:
                self.assertTrue(run.ready(service))
                self.assertEqual(api.call_args_list, [
                    call(service, "/readyz", timeout=2), call(service, "/metrics", timeout=2)])

    def test_draining_does_not_fall_back_to_metrics(self):
        run = Run.__new__(Run)
        with patch.object(run, "api", side_effect=RuntimeError("HTTP 503")) as api:
            self.assertFalse(run.ready("gateway"))
            api.assert_called_once_with("gateway", "/readyz", timeout=2)

    def test_normal_requests_still_reject_http_errors(self):
        run = Run.__new__(Run)
        run.raw = {"http": []}
        response = urllib.error.HTTPError("http://localhost:28089/metrics", 502, "Bad Gateway", {}, io.BytesIO(b""))
        with patch("scenarios.common.urllib.request.urlopen", side_effect=response):
            with self.assertRaisesRegex(RuntimeError, "HTTP 502"):
                run.api("gateway-b", "/metrics")


if __name__ == "__main__":
    unittest.main()
