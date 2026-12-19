"""Run with PYTHONPATH=sdk/python python examples/reflective-optimizer/optimizer.py."""

import json
import os
from urllib.request import Request, urlopen

from evohelix_sdk import EvoHelixOptimizerServer, PlatformClient


def _extract_json_object(raw: str) -> str:
    text = raw.strip()
    start, end = text.find("{"), text.rfind("}")
    return text[start:end + 1] if 0 <= start < end else text


def _propose_refinement(parent_prompt, evidence, model):
    url = os.environ["OPTIMIZER_LLM_URL"].rstrip("/") + "/chat/completions"
    headers = {"Content-Type": "application/json", "X-EvoHelix-Lane": "eval"}
    key = os.getenv("OPTIMIZER_LLM_API_KEY") or os.getenv(os.getenv("OPTIMIZER_LLM_API_KEY_ENV", ""), "")
    if key:
        headers["Authorization"] = f"Bearer {key}"
    data = {
        "model": os.getenv("OPTIMIZER_LLM_MODEL") or model,
        "response_format": {"type": "json_object"},
        "messages": [
            {"role": "system", "content": "Improve the parent prompt using the failure evidence. "
             "Return JSON with hypothesis, mutation_summary and the full replacement system prompt under system."},
            {"role": "user", "content": json.dumps(dict(parent_prompt=parent_prompt, evidence=evidence),
                                                  ensure_ascii=False)},
        ],
    }
    with urlopen(Request(url, json.dumps(data).encode(), headers), timeout=30) as response:
        raw = json.load(response)["choices"][0]["message"]["content"]
    proposal = json.loads(_extract_json_object(raw))
    if not proposal.get("system", "").strip():
        raise ValueError("Missing refined system prompt")
    return proposal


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
    if os.getenv("OPTIMIZER_LLM_URL"):
        proposal = _propose_refinement(prompt, evidence, config["model"])
        prompt = proposal["system"]
        hypothesis = proposal["hypothesis"]
        refinement = proposal["mutation_summary"]
    else:
        hypothesis = "Checking observed failure cases before answering improves pass rate."
        refinement = (
            "Before answering, verify your solution against these observed failures: "
            + json.dumps(evidence, ensure_ascii=False)
        )
        prompt = f"{prompt}\n{refinement}".strip()
    client.put_config(candidate, {
        "model": config["model"],
        "payload": {**payload, "system": prompt},
    })

    jobs = client.ab_compare({
        "dataset_version": dataset,
        "baseline_config": parent,
        "candidate_config": candidate,
    })
    polling = dict(timeout=float(os.getenv("OPTIMIZER_JOB_TIMEOUT", "300")),
                   poll_interval=float(os.getenv("OPTIMIZER_POLL_INTERVAL", "0.5")))
    client.wait_job(jobs["baseline_job_id"], **polling)
    client.wait_job(jobs["candidate_job_id"], **polling)
    comparison = client.compare_jobs(jobs["baseline_job_id"], jobs["candidate_job_id"])
    cand = comparison["candidate"]
    metrics = {
        "pass_rate": cand.get("pass_rate", 0.0),
        "pass_pow_k": cand.get("pass_pow_k", 0.0),
        "pass_at_k": cand.get("pass_at_k", 0.0),
        "tool_error_rate": cand["errors"] / cand["calls"] if cand.get("calls") else 0.0,
        "cost_micros": cand.get("cost_micros", 0),
        "p99_latency_ms": cand.get("p99", 0),
        "safety_vetos": cand.get("safety_vetos", 0),
    }
    base = comparison.get("baseline", {})
    sig = comparison.get("significance")
    improved = metrics["pass_rate"] > base.get("pass_rate", 0.0)
    if sig is not None and not sig.get("low_power"):
        improved = improved and bool(sig.get("significant"))
    status, rejection = "recorded", ""
    if metrics["safety_vetos"] > 0:
        status, rejection = "rejected_safety", "Candidate triggered safety veto"
    elif not improved:
        status, rejection = "rejected_gate", "Candidate did not improve over baseline"

    exp_id = f"exp-{run_id}"
    client.record_experiment({
        "experiment_id": exp_id,
        "parent_version": parent,
        "config_version": candidate,
        "dataset_version": dataset,
        "job_id": jobs["candidate_job_id"],
        "hypothesis": hypothesis,
        "mutation_summary": refinement,
        "metrics": metrics,
        "status": status,
    })
    if rejection:
        return dict(accepted=False, run_id=run_id, message=rejection)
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
    if os.getenv("OPTIMIZER_WAIT_RELEASE", "").lower() in ("1", "true", "yes"):
        release_id = submitted["release_id"]
        settled = client.wait_release(release_id, **polling)
        mapped = {
            "PROMOTED": "promoted",
            "REJECTED_OVERFIT": "rejected_overfit",
            "REJECTED_SAFETY": "rejected_safety",
            "GATE_REJECTED": "rejected_gate",
            "ROLLED_BACK": "rejected_gate",
        }.get(settled["status"])
        if mapped:
            client.update_experiment_status(exp_id, mapped, release_id)
    return dict(accepted=True, run_id=run_id,
                message=f"Submitted release {submitted['release_id']}, Pareto entries: {len(frontier)}")


if __name__ == "__main__":
    EvoHelixOptimizerServer(
        optimize, host=os.getenv("HOST", "0.0.0.0"), port=int(os.getenv("PORT", "8091"))
    ).serve()
