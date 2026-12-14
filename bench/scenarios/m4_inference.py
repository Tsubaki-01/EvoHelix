import concurrent.futures
import threading
import time
from .common import cases, counter_diff, histogram_percentile, metric, mock_env, sql


def online(r, stop, rows, tokens=64, model="gpt4o", outstanding=None):
    index = 0
    while not stop.is_set():
        start = time.monotonic()
        key = f"{threading.get_ident()}-{index}"
        if outstanding is not None:
            with outstanding[0]:
                outstanding[1][key] = (start, "long" if tokens >= 512 else "short")
        result = r.api("inference-proxy", "/v1/chat/completions", {
            "messages": [{"role": "user", "content": "x"*(tokens*4)}],
            "model": model, "max_tokens": tokens, "stream": False},
            headers={"X-EvoHelix-Lane": "online", "X-EvoHelix-Session-ID": f"{r.id}-{key}"})
        rows.append({"model": model, "tokens": tokens, "completed_at": time.time(),
                     "duration_ms": (time.monotonic()-start)*1000, "response": result})
        if outstanding is not None:
            with outstanding[0]:
                del outstanding[1][key]
        index += 1


def run(r):
    count = 100 if r.args.quick else 10000
    seconds = 10 if r.args.quick else 90
    r.configure({"worker": {"MODEL_STEP_TIMEOUT": "1h", "WORKER_SLOTS": "64"}})
    windows = {}
    for label, factor in (("balanced", 1), ("gpt4o-throttled", .1)):
        quotas = mock_env("100ms", "0ms")
        for model in ("GPT4O", "VLLM_QWEN"):
            quotas[f"MOCK_{model}_RPM"] = str(int(6000*(factor if model == "GPT4O" else 1)))
            quotas[f"MOCK_{model}_TPM"] = str(int(6000000*(factor if model == "GPT4O" else 1)))
        r.configure({"mock-llm": quotas, "model-consumer": quotas})
        full_before = r.metrics("mock-llm")
        jobs = [r.submit(r.dataset(label+model, cases(count//2, judge=model), model=model)) for model in ("gpt4o", "vllm-qwen")]
        stop, rows = threading.Event(), []
        with concurrent.futures.ThreadPoolExecutor(max_workers=32) as pool:
            futures = [pool.submit(online, r, stop, rows, 64, "gpt4o" if i%2 else "vllm-qwen") for i in range(32)]
            try:
                # Full runs exclude the initial one-minute token bucket burst.
                time.sleep(2 if r.args.quick else 60)
                before = r.metrics("mock-llm")
                begin = time.monotonic()
                time.sleep(seconds)
                after = r.metrics("mock-llm")
                elapsed = time.monotonic()-begin
            finally:
                stop.set()
            for future in futures:
                future.result()
        values = {}
        for model in ("gpt4o", "vllm-qwen"):
            requests = metric(after, "evohelix_mock_requests_total", model=model)-metric(before, "evohelix_mock_requests_total", model=model)
            rejected = metric(after, "evohelix_mock_429_total", model=model)-metric(before, "evohelix_mock_429_total", model=model)
            completed = metric(after, "evohelix_mock_completed_total", model=model)-metric(before, "evohelix_mock_completed_total", model=model)
            if requests == 0:
                raise RuntimeError(f"no {model} requests in steady observation window")
            rpm = int(quotas[f"MOCK_{'GPT4O' if model == 'gpt4o' else 'VLLM_QWEN'}_RPM"])
            tpm = int(quotas[f"MOCK_{'GPT4O' if model == 'gpt4o' else 'VLLM_QWEN'}_TPM"])
            used_tokens = metric(after, "evohelix_mock_actual_tokens_total", model=model)-metric(before, "evohelix_mock_actual_tokens_total", model=model)
            values[model] = {"requests": requests, "rejected": rejected, "429_rate": rejected/requests,
                             "completed_qps": completed/elapsed, "rpm_utilization_percent": requests/(rpm*elapsed/60)*100,
                             "actual_tpm_utilization_percent": used_tokens/(tpm*elapsed/60)*100}
            r.check(f"{label}-{model}-zero429", rejected == 0)
        windows[label] = values
        r.raw.setdefault("online", {})[label] = rows
        r.raw.setdefault("inference_counter_diffs", {})[label] = counter_diff(before, after)
        r.prom('histogram_quantile(0.95, sum by (le,model,lane,size_bucket) (rate(inference_queue_wait_ms_bucket[5m])))')
        for job_id in jobs:
            job = r.job(job_id)
            r.check(label+job_id+"_complete", len(job["results"]) == count//2 and
                    all(not row["execution_error"] for row in job["results"]))
        full_after = r.metrics("mock-llm")
        r.raw.setdefault("burst_counter_diffs", {})[label] = counter_diff(full_before, full_after)
        r.check(label+"_entire_burst_zero429", metric(full_after, "evohelix_mock_429_total") == metric(full_before, "evohelix_mock_429_total"))
    attenuation = (1-windows["gpt4o-throttled"]["vllm-qwen"]["completed_qps"]/
                   windows["balanced"]["vllm-qwen"]["completed_qps"])*100
    r.report.update(quota_windows=windows, healthy_model_attenuation_percent=attenuation)
    r.check("cross_model_isolation", attenuation < 5)
    fair_slots(r)


def fair_slots(r):
    quotas = mock_env("500ms", "0ms")
    r.configure({"mock-llm": quotas, "model-consumer": {**quotas, "MODEL_TOTAL_SLOTS": "10", "MODEL_ONLINE_MAX_SLOTS": "9"}})
    n = 100 if r.args.quick else 2000
    for mixed in (False, True):
        label = "quadrants" if mixed else "equal-length"
        dataset = cases(n, judge="gpt4o")
        if mixed:
            for i, case in enumerate(dataset):
                if i%2:
                    case["input"] = "x"*(768*4)
        job_id = r.submit(r.dataset(label, dataset))
        stop, rows = threading.Event(), []
        outstanding = (threading.Lock(), {})
        with concurrent.futures.ThreadPoolExecutor(max_workers=100) as pool:
            futures = [pool.submit(online, r, stop, rows, 768 if mixed and i%2 else 64, "gpt4o", outstanding) for i in range(100)]
            try:
                time.sleep(3)
                before = r.metrics("model-consumer")
                start = time.monotonic()
                age_rows = []
                for _ in range(5 if r.args.quick else 20):
                    measured = r.pg_rows(f"SELECT CASE WHEN length(case_json->>'input')>=2048 THEN 'long' ELSE 'short' END AS size, max(extract(epoch FROM (clock_timestamp()-wait_deadline+interval '1 hour'))) AS max_age_s, count(*) AS pending FROM eval_tasks WHERE job_id={sql(job_id)} AND status='WAITING_LLM' AND current_step=1 AND wait_request->'metadata'->>'kind'='judge' GROUP BY 1")
                    age_rows.extend({**x, "lane": "eval", "timestamp": time.time()} for x in measured)
                    with outstanding[0]:
                        for size in ("short", "long") if mixed else ("short",):
                            starts = [x[0] for x in outstanding[1].values() if x[1] == size]
                            if starts:
                                age_rows.append({"lane": "online", "size": size, "max_age_s": time.monotonic()-min(starts),
                                                 "pending": len(starts), "timestamp": time.time()})
                    time.sleep(1)
                after = r.metrics("model-consumer")
            finally:
                stop.set()
            for future in futures:
                future.result()
        online_starts = metric(after, "inference_starts_total", model="gpt4o", lane="online")-metric(before, "inference_starts_total", model="gpt4o", lane="online")
        eval_starts = metric(after, "inference_starts_total", model="gpt4o", lane="eval")-metric(before, "inference_starts_total", model="gpt4o", lane="eval")
        if online_starts+eval_starts == 0:
            raise RuntimeError("fairness window had no admissions")
        share = eval_starts/(online_starts+eval_starts)
        borrowing = []
        for _ in range(10):
            borrowing.append(metric(r.metrics("model-consumer"), "inference_inflight", model="gpt4o", lane="eval"))
            time.sleep(.2)
        job = r.job(job_id)
        r.raw.setdefault("fairness", {})[label] = {"before": before, "after": after, "online": rows,
            "oldest_task_age": age_rows, "borrowed_slots": borrowing, "elapsed_s": time.monotonic()-start}
        r.report.setdefault("fairness", {})[label] = {"online_admitted": online_starts, "eval_admitted": eval_starts,
            "eval_share": share, "max_idle_borrowing_percent": max(borrowing)/10*100,
            "max_outstanding_age_s": max(x["max_age_s"] for x in age_rows),
            "age_definition": "online HTTP ingress / eval persisted outbox enqueue to reply; sampled once per second"}
        r.check(label+"_backlogged", all(x["pending"]>0 for x in age_rows))
        if not mixed:
            r.check("nine_to_one", .09 <= share <= .12)
            r.check("idle_full_borrowing", max(borrowing) == 10)
        else:
            for lane in ("online", "eval"):
                for size in ("short", "long"):
                    if lane == "online":
                        subset = [x for x in rows if (x["tokens"] == 768) == (size == "long")]
                        completed, timedout = len(subset), 0
                    else:
                        subset = [x for x in job["results"] if (int(x["case_id"].split("-")[-1])%2 == 1) == (size == "long")]
                        timedout = sum("timeout" in x["execution_error"] or "deadline" in x["execution_error"] for x in subset)
                        completed = sum(not x["execution_error"] for x in subset)
                    query = f'histogram_quantile(0.95, sum by (le) (increase(inference_queue_wait_ms_bucket{{model="gpt4o",lane="{lane}",size_bucket="{size}"}}[5m])))'
                    r.prom(query)
                    p95 = histogram_percentile(counter_diff(before, after), "inference_queue_wait_ms", .95,
                                               model="gpt4o", lane=lane, size_bucket=size)
                    ages = [x["max_age_s"] for x in age_rows if x["lane"] == lane and x["size"] == size]
                    if not ages:
                        raise RuntimeError(f"no outstanding age samples for {lane}/{size}")
                    r.report["fairness"][label][lane+"_"+size] = {"completed": completed, "timeouts": timedout,
                        "p95_wait_ms": p95, "max_wait_age_s": max(ages)}
                    r.check(lane+"_"+size+"_progress", completed>0 and timedout==0)
