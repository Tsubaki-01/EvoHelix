import base64
import json
import uuid
from .common import mock_env, sql


def run(r):
    r.configure({"mock-llm": mock_env(), "model-consumer": mock_env(),
                 "gateway": {"COLLECTOR_MODE": "optimized", "ROUTING_ENABLED": "0"}})
    trace = uuid.uuid4().hex
    set_id, case_id = r.id+"-recording", "trace-case"
    args = {"id": "trace-link", "fail": True, "size": 131072}
    _, headers = r.api("gateway", "/v1/agent", {"session_id": r.id, "input": "x"*131072,
        "tools": [{"name": "read", "args": args}], "stream": False}, with_headers=True,
        headers={"traceparent": f"00-{trace}-0123456789abcdef-01", "X-Replay-Mode": "record",
                 "X-Recording-Set": set_id, "X-Case-ID": case_id})
    r.check("w3c_trace_preserved", headers["x-trace-id"] == trace)
    r.api("replay-proxy", f"/recordings/{set_id}/seal", {})
    def trace_row():
        rows = json.loads(r.ck(f"SELECT * FROM traces WHERE trace_id={sql(trace)} AND event_type='request_finished' FORMAT JSON"))["data"]
        return rows[0] if rows else None
    row = r.wait(trace_row, "traced anomaly ingested", timeout=180)
    if not row["input_ref"]:
        raise RuntimeError("traced oversized input was not offloaded")
    blob = r.object(row["input_ref"])
    manifest_key = "recordings/"+base64.urlsafe_b64encode(set_id.encode()).decode().rstrip("=")+"/index"
    manifest = json.loads(r.object(manifest_key))
    entries = json.loads(r.object(manifest[case_id]))
    r.raw["trace_chain"] = {"trace": row, "input_object": row["input_ref"], "object_bytes": len(blob),
                            "recording_manifest": manifest, "recording_entries": entries}
    r.check("recording_source_link", any(entry["source"] == trace for entry in entries))
    dataset = [{"case_id": case_id, "source_trace_id": trace, "input_ref": row["input_ref"],
                "recording_set_id": set_id, "tools": [{"name": "read", "args": args}], "oracle": {"pattern": "."}}]
    version = r.dataset("linked", dataset)
    job_id = r.submit(version)
    job = r.job(job_id)
    tasks = r.pg_rows(f"SELECT case_json,step_context_json FROM eval_tasks WHERE job_id={sql(job_id)}")
    r.check("eval_source_link", len(tasks) == 1 and tasks[0]["case_json"]["source_trace_id"] == trace)
    candidate = version+"-candidate"
    r.put_config(candidate, system="Answer briefly.")
    release_id = r.api("release-controller", "/releases", {"dataset_version": version,
        "parent_version": version, "config_version": candidate, "primary_metric": "avg_agent_tokens"})["release_id"]
    release = r.api("release-controller", "/releases/"+release_id)
    baseline_job = r.job(release["baseline_job_id"])
    candidate_job = r.job(release["candidate_job_id"])
    r.wait(lambda: r.api("release-controller", "/releases/"+release_id)["gate_result"].get("status"), "linked release gate")
    link = r.pg_rows(f"SELECT c.release_id,j.dataset_version,t.case_json->>'source_trace_id' AS source_trace_id FROM config_releases c JOIN eval_jobs j ON j.job_id=c.candidate_job_id JOIN eval_tasks t ON t.job_id=j.job_id WHERE c.release_id={sql(release_id)}")
    r.check("release_source_link", len(link) == 1 and link[0]["source_trace_id"] == trace)
    r.raw["trace_chain"].update(job=job, tasks=tasks, release=release, release_link=link,
                               baseline_job=baseline_job, candidate_job=candidate_job)
    for service in ("gateway", "replay-proxy", "scheduler", "model-consumer", "release-controller",
                    "inference-proxy", "benchmark-service"):
        r.raw.setdefault("metrics_endpoints", {})[service] = r.api(service, "/metrics")
    jobs = {"gateways", "scheduler", "replay-proxy", "inference", "release", "inference-proxy", "benchmark-service"}
    targets = r.prom('up{job=~"'+"|".join(sorted(jobs))+'"}')
    r.check("prometheus_core_services_up",
            {x["metric"]["job"] for x in targets} == jobs and
            all(float(x["value"][1]) == 1 for x in targets), targets=targets)
    health = r.http("http://localhost:3000/api/health")
    dashboards = r.http("http://localhost:3000/api/search?type=dash-db", headers={
        "Authorization": "Basic "+base64.b64encode(b"admin:admin").decode()})
    r.raw["grafana"] = {"health": health, "dashboards": dashboards}
    r.check("grafana_dashboard_available", health["database"] == "ok" and any("evohelix" in x["title"].lower() for x in dashboards))
    r.report["source_trace_id"] = trace
