from urllib.parse import quote, urlencode

from .agent import _Server, _json


def _segment(value):
    return quote(value, safe="")


class PlatformClient:
    def __init__(self, scheduler_url, benchmark_url, release_url, timeout=30.0):
        self.scheduler = scheduler_url.rstrip("/")
        self.benchmark = benchmark_url.rstrip("/")
        self.release = release_url.rstrip("/")
        self.timeout = timeout

    @classmethod
    def from_endpoints(cls, endpoints: dict, timeout=30.0):
        return cls(endpoints.get("scheduler_url", ""), endpoints.get("benchmark_url", ""),
                   endpoints.get("release_url", ""), timeout)

    def _request(self, url, data=None, *, method=None, **query):
        query = {k: v for k, v in query.items() if v != ""}
        if query:
            url += "?" + urlencode(query)
        return _json(url, data, method=method, timeout=self.timeout)

    def diagnostics(self, job_id):
        return self._request(f"{self.benchmark}/v2/jobs/{_segment(job_id)}/diagnostics")

    def calibrate(self, data):
        return self._request(self.benchmark + "/v2/judge/calibrate", data)

    def get_calibration(self, version):
        return self._request(self.benchmark + "/v2/judge/calibrations/" + _segment(version))

    def mine(self, data):
        return self._request(self.benchmark + "/v2/benchmark/mine", data)

    def record_experiment(self, data):
        return self._request(self.benchmark + "/v2/experiments", data)

    def list_experiments(self, dataset_version=""):
        return self._request(self.benchmark + "/v2/experiments", dataset_version=dataset_version)

    def pareto_frontier(self, dataset_version=""):
        return self._request(self.benchmark + "/v2/experiments/pareto", dataset_version=dataset_version)

    def triage(self, status=""):
        return self._request(self.benchmark + "/v2/triage", status=status)

    def put_config(self, version, data):
        return self._request(self.scheduler + "/v2/configs/" + _segment(version), data, method="PUT")

    def get_config(self, version):
        return self._request(self.scheduler + "/v2/configs/" + _segment(version))

    def put_dataset(self, version, data):
        return self._request(self.scheduler + "/v2/datasets/" + _segment(version), data, method="PUT")

    def dataset_summary(self, version):
        return self._request(f"{self.scheduler}/v2/datasets/{_segment(version)}/summary")

    def create_job(self, data):
        return self._request(self.scheduler + "/v2/jobs", data)

    def get_job(self, job_id):
        return self._request(self.scheduler + "/v2/jobs/" + _segment(job_id))

    def ab_compare(self, data):
        return self._request(self.scheduler + "/v2/jobs/ab-compare", data)

    def compare_jobs(self, a, b):
        return self._request(self.scheduler + "/v2/jobs/compare", a=a, b=b)

    def put_sealed_dataset(self, version, data):
        return self._request(self.release + "/v2/sealed-datasets/" + _segment(version), data, method="PUT")

    def create_release(self, data):
        return self._request(self.release + "/releases", data)

    def get_release(self, release_id):
        return self._request(self.release + "/releases/" + _segment(release_id))

    def promote_release(self, release_id, expected_stage: int | dict):
        data = expected_stage if isinstance(expected_stage, dict) else {"expected_stage": expected_stage}
        return self._request(f"{self.release}/releases/{_segment(release_id)}/promote", data, method="POST")


class EvoHelixOptimizerServer(_Server):
    route, required = "/v1/optimize", "trigger_id"

    def dispatch(self, req):
        return self.handler(req, PlatformClient.from_endpoints(req.get("platform_endpoints", {})))
