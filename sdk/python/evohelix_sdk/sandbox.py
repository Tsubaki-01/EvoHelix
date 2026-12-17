import json
from urllib.error import URLError
from urllib.request import Request, urlopen


class SandboxError(RuntimeError):
    pass


class EvoHelixSandboxEnv:
    def __init__(self, exec_url: str, headers: dict[str, str], default_timeout: int = 30):
        self.exec_url = exec_url
        self.default_timeout = default_timeout
        self.headers = {k: headers[k] for k in ("X-EvoHelix-Sandbox-Token", "X-Execution-ID")
                        if k in headers}

    def execute(self, cmd: str | list[str], *, timeout: int | None = None) -> dict:
        argv = ["/bin/sh", "-c", cmd] if isinstance(cmd, str) else cmd
        seconds = self.default_timeout if timeout is None else timeout
        data = json.dumps(dict(command=argv, timeout_seconds=seconds)).encode()
        request = Request(self.exec_url, data, {**self.headers, "Content-Type": "application/json"})
        try:
            with urlopen(request, timeout=seconds + 5) as response:
                return json.load(response)
        except URLError as exc:
            raise SandboxError(str(exc)) from exc
