"""Execute one code case passed on stdin inside a resource-bounded work directory."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time

OUTPUT_LIMIT = 256 * 1024
TRUNCATED = b"\n[truncated]"


def _apply_child_limits():
    """Guard against fork bombs and runaway memory growth inside the sandbox."""
    import resource

    try:
        resource.setrlimit(resource.RLIMIT_NPROC, (32, 32))
    except (ValueError, OSError):
        pass
    try:
        limit_bytes = 128 * 1024 * 1024
        resource.setrlimit(resource.RLIMIT_AS, (limit_bytes, limit_bytes))
    except (ValueError, OSError):
        pass


def _write_file(root, name, content):
    path = Path(name)
    if path.anchor or ".." in path.parts:
        raise ValueError(f"expected a work-directory relative path: {name}")
    destination = root / path
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(content, encoding="utf-8")
    return destination


def _capture(stream, output):
    with stream:
        while chunk := stream.read1(64 * 1024):
            output.extend(chunk[:OUTPUT_LIMIT + 1 - len(output)])


def main():
    case = json.load(sys.stdin)
    with tempfile.TemporaryDirectory(dir="/tmp" if os.name == "posix" else None) as directory:
        root = Path(directory)
        for name, content in (case.get("files") or {}).items():
            _write_file(root, name, content)
        overlays = [
            _write_file(root, name, content)
            for name, content in (case.get("overlay_files") or {}).items()
        ]
        try:
            for path in overlays:
                path.chmod(0o444)
            started = time.time_ns() // 1_000_000
            begin = time.monotonic_ns()
            output = bytearray()
            proc = subprocess.Popen(
                case["command"],
                cwd=root,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                preexec_fn=_apply_child_limits if os.name == "posix" else None,
            )
            reader = threading.Thread(target=_capture, args=(proc.stdout, output), daemon=True)
            reader.start()
            try:
                code = proc.wait(timeout=case["seconds"])
                timed_out = False
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                code, timed_out = -1, True
            reader.join(timeout=1.0)
        finally:
            for path in overlays:
                try:
                    path.chmod(0o644)
                except OSError:
                    pass
        output = output.decode(errors="replace").encode()
        if len(output) > OUTPUT_LIMIT:
            output = output[:OUTPUT_LIMIT - len(TRUNCATED)] + TRUNCATED
        print(json.dumps({
            "exit_code": code,
            "output": output.decode(errors="ignore"),
            "timed_out": timed_out,
            "started_unix_ms": started,
            "duration_ms": (time.monotonic_ns() - begin) // 1_000_000,
        }))


if __name__ == "__main__":
    main()
