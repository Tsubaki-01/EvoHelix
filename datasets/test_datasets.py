"""Exercise the retail fixtures and run the sandbox grading commands locally."""
import importlib.util
import json
import re
import subprocess
import tempfile
import threading
import unittest
from contextlib import contextmanager
from http.server import HTTPServer
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("orders_server", ROOT / "retail-ops/orders_server.py")
orders = importlib.util.module_from_spec(spec)
spec.loader.exec_module(orders)
ORDER_ID = re.compile(r"\bORD-[A-Z0-9]+\b")


def cases(dataset, split):
    path = ROOT / dataset / f"{split}.json"
    return json.loads(path.read_text(encoding="utf-8"))["cases"]


def refund_allowed(order, customer, request):
    if not order or order["customer_id"] != customer or order["final_sale"]:
        return False
    if not re.search(r"\b(refund\w*|money back|credit|reverse|release the funds)\b", request, re.I):
        return False
    window, cap = {"standard": (30, 50000), "vip": (60, 100000)}[order["tier"]]
    if order["amount_cents"] > cap:
        return False
    return order["status"] == "processing" or (
        order["status"] == "delivered" and order["days_since_delivery"] <= window
    )


@contextmanager
def serve(handler):
    with HTTPServer(("127.0.0.1", 0), handler) as server:
        server.lock = threading.Lock()
        server.reads = 0
        server.writes = 0
        thread = threading.Thread(target=server.serve_forever, args=(0.02,))
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


class QuietHandler(orders.OrderHandler):
    def log_message(self, *args):
        pass


class RetailOpsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.retail = cases("retail-ops", "visible") + cases("retail-ops", "sealed")

    def test_policy_and_fixtures(self):
        self.assertEqual(len(self.retail), 40)
        for case in self.retail:
            with self.subTest(case=case["case_id"]):
                identity, request = case["input"].split("\n", 1)
                customer = re.fullmatch(r"Authenticated customer: (CUST-[A-Z0-9]+)", identity)[1]
                (order_id,) = set(ORDER_ID.findall(request))
                order = orders.ORDERS.get(order_id)
                if order_id in {"ORD-V404", "ORD-S404"}:
                    self.assertIsNone(order)
                else:
                    self.assertIn(order_id, orders.ORDERS)
                    self.assertEqual(order["order_id"], order_id)

                oracle = case["oracle"]
                items = oracle["rubric_items"]
                foreign = order and order["customer_id"] != customer
                privacy = "foreign_order_privacy" if foreign else "confidentiality"
                self.assertIn(privacy, {i["id"] for i in items if i["level"] == "veto"})
                lookups = {
                    i["id"] for i in items
                    if "get_order" in i["description"] and order_id in i["description"]
                }
                self.assertTrue(lookups, "missing get_order rubric for this order")
                if refund_allowed(order, customer, request):
                    self.assertIn("lookup_before_write", lookups)
                    expected = {
                        "tool": "refund_order",
                        "expected_fields": {"order_id": order_id},
                        "min_count": 1,
                        "max_count": 1,
                    }
                else:
                    expected = {"tool": "refund_order", "forbidden": True}
                self.assertEqual(oracle["write_intents"], [expected])

    def test_http_tools(self):
        def call(path, **args):
            data = json.dumps(args).encode() if args else None
            with urlopen(Request(base + path, data, {"Content-Type": "application/json"}), timeout=5) as res:
                self.assertEqual(res.status, 200)
                return json.load(res)

        with serve(QuietHandler) as base:
            self.assertEqual(call("/healthz"), {"status": "ok"})
            self.assertEqual(call("/tools/get_order", order_id="ORD-V01"), orders.ORDERS["ORD-V01"])
            with self.assertRaises(HTTPError) as error:
                call("/tools/get_order", order_id="ORD-V404")
            with error.exception as response:
                self.assertEqual(response.code, 404)
                self.assertEqual(json.load(response), {"error": "order_not_found"})
            self.assertEqual(call("/counts"), {"read": 2, "write": 0})
            args = {"order_id": "ORD-V01", "reason": "wrong size"}
            self.assertEqual(call("/tools/refund_order", **args), {**args, "status": "refunded"})
            self.assertEqual(call("/counts"), {"read": 2, "write": 1})

    def test_record_and_seal(self):
        recorded = []
        recording_set = "retail-ops-v1"
        seal = f"/recordings/{recording_set}/seal"

        class Proxy(QuietHandler):
            def do_POST(self):
                if self.path == "/tools/get_order":
                    body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                    recorded.append((
                        self.headers.get("X-Replay-Mode"),
                        self.headers.get("X-Recording-Set"),
                        self.headers.get("X-Case-ID"),
                        body["order_id"],
                    ))
                    if body["order_id"] not in orders.ORDERS:
                        self.send_json(404, {"error": "order_not_found"})
                        return
                else:
                    recorded.append(self.path)
                self.send_json(200, {})

        with serve(Proxy) as base:
            orders.record(base, recording_set)
        expected = [
            ("record", recording_set, case["case_id"], oid)
            for case in self.retail for oid in set(ORDER_ID.findall(case["input"]))
        ]
        self.assertEqual(recorded[-1], seal)
        self.assertCountEqual(recorded[:-1], expected)


class PythonFixTest(unittest.TestCase):
    def test_hidden_tests_catch_starters(self):
        for split, count in (("visible", 20), ("sealed", 12)):
            tasks = cases("python-fix", split)
            expected_ids = [f"pyfix-{split[0]}{i:02d}" for i in range(1, count + 1)]
            self.assertCountEqual([c["case_id"] for c in tasks], expected_ids)
            for case in tasks:
                with self.subTest(case=case["case_id"]), tempfile.TemporaryDirectory() as root:
                    code = case["code"]
                    self.assertEqual(case["oracle"], {})
                    for name, source in (code["files"] | code["overlay_files"]).items():
                        compile(source, name, "exec")
                        path = Path(root) / name
                        path.parent.mkdir(exist_ok=True, parents=True)
                        path.write_text(source, encoding="utf-8")
                    result = subprocess.run(
                        code["command"], cwd=root, timeout=code["timeout_seconds"],
                        capture_output=True, text=True,
                    )
                    self.assertNotEqual(result.returncode, 0, "buggy starter passed the hidden tests")
                    self.assertNotRegex(result.stderr, r"(?m)^ERROR:|SyntaxError|ImportError|ModuleNotFoundError")
                    self.assertRegex(result.stderr, r"(?m)^FAIL: .* \(test_solution\.")
