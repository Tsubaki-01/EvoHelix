import types
import unittest
from unittest.mock import Mock

from scenarios import m1_hotpath


class TestCleanRateSearch(unittest.TestCase):
    def test_searches_below_initial_probe_range(self):
        class SteadyLoadStarted(Exception):
            pass

        rates = []

        def load(command, label, **flags):
            if label == "closed-loop":
                return {"achieved_qps": 100}
            if label.endswith("-warmup"):
                self.assertEqual(flags["rate"], 9)
                raise SteadyLoadStarted
            rate = flags["rate"]
            rates.append(rate)
            return {"target_qps": rate, "errors": 0, "dropped_arrivals": int(rate > 12)}

        run = types.SimpleNamespace(args=types.SimpleNamespace(quick=False),
                                    configure=Mock(), load=load)
        with self.assertRaises(SteadyLoadStarted):
            m1_hotpath.run(run)
        self.assertEqual(rates, [25, 50, 75, 90, 100, 12])


if __name__ == "__main__":
    unittest.main()
