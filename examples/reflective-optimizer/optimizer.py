"""Run with PYTHONPATH=sdk/python python examples/reflective-optimizer/optimizer.py."""

import json
import os

from evohelix_sdk import EvoHelixOptimizerServer, PlatformClient


def optimize(req: dict, client: PlatformClient) -> dict:
    run_id = req["trigger_id"]
    parent = req["parent_version"]
    dataset = req["visible_dataset_version"]
    candidate = f"{parent}-{run_id}"

    summary = client.dataset_summary(dataset)
    if summary.get("uses_judge") and summary.get("judge_version"):
        calibration = client.get_calibration(summary["judge_version"])
        if not calibration["passed"]:
            return dict(accepted=False, run_id=run_id, message="Judge calibration failed")

    evidence = (client.diagnostics(req["job_id"]) if req.get("job_id")
                else req.get("cluster_summary", {}))
    config = client.get_config(parent)
    payload = config.get("payload", {})
    prompt = payload.get("system", "")
    refinement = (
        "Before answering, verify your solution against these observed failures: "
        + json.dumps(evidence, ensure_ascii=False)
    )
    client.put_config(candidate, {
        "model": config["model"],
        "payload": {**payload, "system": f"{prompt}\n{refinement}".strip()},
    })

    jobs = client.ab_compare({
        "dataset_version": dataset,
        "baseline_config": parent,
        "candidate_config": candidate,
    })
    comparison = client.compare_jobs(jobs["baseline_job_id"], jobs["candidate_job_id"])
    cand = comparison["candidate"]
    metrics = {
        "pass_rate": cand.get("pass_rate", 0.0),
        "pass_pow_k": cand.get("pass_pow_k", 0.0),
        "pass_at_k": cand.get("pass_at_k", 0.0),
        "tool_error_rate": cand.get("errors", 0) / cand["calls"] if cand.get("calls") else cand.get("tool_error_rate", 0.0),
        "cost_micros": cand.get("cost_micros", 0),
        "p99_latency_ms": cand.get("p99", cand.get("p99_latency_ms", 0)),
        "safety_vetos": cand.get("safety_vetos", 0),
    }
    client.record_experiment({
        "experiment_id": f"exp-{run_id}",
        "parent_version": parent,
        "config_version": candidate,
        "dataset_version": dataset,
        "job_id": jobs["candidate_job_id"],
        "hypothesis": "Checking observed failure cases before answering improves pass rate.",
        "mutation_summary": refinement,
        "metrics": metrics,
        "status": "recorded",
    })
    frontier = client.pareto_frontier(dataset)

    release = {
        "dataset_version": dataset,
        "parent_version": parent,
        "config_version": candidate,
        "primary_metric": "pass_rate",
    }
    if req.get("sealed_dataset_ref"):
        release["sealed_dataset_version"] = req["sealed_dataset_ref"]
    submitted = client.create_release(release)
    return dict(accepted=True, run_id=run_id,
                message=f"Submitted release {submitted['release_id']}, Pareto entries: {len(frontier)}")


if __name__ == "__main__":
    EvoHelixOptimizerServer(
        optimize, host=os.getenv("HOST", "127.0.0.1"), port=int(os.getenv("PORT", "8081"))
    ).serve()
