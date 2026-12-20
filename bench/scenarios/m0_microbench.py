import re
import statistics


def run(r):
    output = r.command(["go", "test", "-run=^$", "-bench=.", "-benchmem", "-count=5",
                        "-cpu=1,4,8,16", "./internal/collector", "./internal/inference", "./internal/proxy"],
                       timeout=r.args.timeout)
    (r.path/"benchmarks.txt").write_text(output, encoding="utf-8")
    rows = []
    for line in output.splitlines():
        if re.match(r"^Benchmark\S+\s+\d+\s", line):
            fields = line.split()
            rows.append({"name": fields[0], "iterations": int(fields[1]),
                         **{fields[i+1]: float(fields[i]) for i in range(2, len(fields)-1, 2)}})
    if not rows:
        raise RuntimeError("go test produced no benchmark rows")
    r.raw["rounds"] = rows
    summary = {}
    for name in sorted({row["name"] for row in rows}):
        group = [row for row in rows if row["name"] == name]
        summary[name] = {key: {"median": statistics.median(x[key] for x in group),
                               "min": min(x[key] for x in group), "max": max(x[key] for x in group)}
                         for key in group[0] if key not in ("name", "iterations")}
    r.report["benchmarks"] = summary
    comparisons = {}
    for name, optimized in summary.items():
        if "CollectorOptimized" in name:
            naive = summary[name.replace("CollectorOptimized", "CollectorNaive")]
            comparisons[name] = {unit: {"optimized": optimized[unit]["median"], "naive": naive[unit]["median"]}
                                 for unit in ("ns/op", "B/op", "allocs/op")}
            r.check(name+"_allocation_reduction", optimized["B/op"]["median"] < naive["B/op"]["median"])
    r.report["collector_comparison"] = comparisons
    for family in ("CollectorOptimized", "CollectorNaive", "WAL", "FairSlotScheduler", "Proxy"):
        r.check(family+"_present", any(family in row["name"] for row in rows))
    fair = [row for row in rows if "FairSlotScheduler" in row["name"]]
    r.check("fair_slots_zero_alloc", bool(fair) and all(row["allocs/op"] == 0 for row in fair))
