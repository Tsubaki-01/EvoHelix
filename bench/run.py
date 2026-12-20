#!/usr/bin/env python3
"""Run one benchmark suite and archive its raw evidence and computed report."""
import argparse
import importlib
import sys
import traceback
from scenarios.common import Run

MODULES = ["microbench", "hotpath", "sse_wal", "replay", "inference", "scheduler_chaos",
           "k3s_sandbox", "canary_gate", "otel_trace"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", choices=[f"m{i}" for i in range(9)]+["all"], required=True)
    parser.add_argument("--quick", action="store_true", help="smaller exploratory workloads; not full-scale acceptance")
    parser.add_argument("--results-dir", default="bench/results")
    parser.add_argument("--local", action="store_true", help="explicitly run loadgen on host instead of Docker network")
    parser.add_argument("--concurrency", type=int, default=1000, help="M2 active SSE request workers")
    parser.add_argument("--serial-sample", type=int, default=50, help="M3 serial cases; 2000 measures the full baseline")
    parser.add_argument("--timeout", type=int, default=3600, help="job/load command timeout seconds")
    parser.add_argument("--kubeconfig", help="attach to this existing K3s kubeconfig")
    args = parser.parse_args()
    if min(args.concurrency, args.serial_sample, args.timeout) < 1:
        parser.error("concurrency, serial-sample and timeout must be positive")
    for suite in ([f"m{i}" for i in range(9)] if args.suite == "all" else [args.suite]):
        run = Run(args, suite)
        print(f"{suite}: {run.path}", flush=True)
        try:
            run.metadata()
            importlib.import_module(f"scenarios.{suite}_{MODULES[int(suite[1:])]}").run(run)
            run.report["valid"] = not run.report["saturated"]
            run.report["full_scale"] = not args.quick
            run.report["passed"] = run.report["valid"] and bool(run.report["checks"]) and all(
                item["passed"] for item in run.report["checks"].values())
        except Exception as error:
            run.report.update(error=str(error), traceback=traceback.format_exc(), passed=False, valid=False)
            print(f"{suite} FAILED: {error}", file=sys.stderr)
        finally:
            run.save()
        if not run.report["passed"]:
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
