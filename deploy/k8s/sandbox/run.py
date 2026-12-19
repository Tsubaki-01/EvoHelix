"""Execute one code case passed on stdin inside a resource-bounded work directory."""
import argparse
import codecs
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time

MAX_EXPORT_FILES = 500
MAX_EXPORT_BYTES = 8 * 1024 * 1024
OUTPUT_LIMIT = 256 * 1024
TRUNCATED = b"\n[truncated]"


def _positive_env(name, default):
    raw = os.environ.get(name)
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        value = 0
    if value > 0:
        return value
    raise ValueError(f"{name} must be a positive integer")


def _apply_child_limits(include_as=True):
    """Guard against fork bombs and runaway memory growth inside the sandbox."""
    import resource

    n = _positive_env("SANDBOX_RLIMIT_NPROC", 32)
    limits = [(resource.RLIMIT_NPROC, n)]
    if include_as:
        limits.append((resource.RLIMIT_AS, _positive_env("SANDBOX_RLIMIT_AS_MB", 128) * 1024 * 1024))
    for kind, limit in limits:
        try:
            resource.setrlimit(kind, (limit, limit))
        except (ValueError, OSError):
            pass


def _apply_oneshot_limits():
    _apply_child_limits(include_as=False)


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


def _oneshot(case):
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
            return _execute(root, case, separate=False)
        finally:
            for path in overlays:
                try:
                    path.chmod(0o644)
                except OSError:
                    pass


def _output(output):
    output = output.decode(errors="replace").encode()
    if len(output) > OUTPUT_LIMIT:
        output = output[:OUTPUT_LIMIT - len(TRUNCATED)] + TRUNCATED
    return output.decode(errors="ignore")


def _execute(root, case, separate=True):
    started = time.time_ns() // 1_000_000
    begin = time.monotonic_ns()
    group = os.name == "posix"
    proc = subprocess.Popen(
        case["command"], cwd=root, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE if separate else subprocess.STDOUT,
        preexec_fn=(_apply_child_limits if separate else _apply_oneshot_limits) if os.name == "posix" else None,
        start_new_session=group,
    )
    streams = {"stdout": proc.stdout, "stderr": proc.stderr} if separate else {"output": proc.stdout}
    buffers = {name: bytearray() for name in streams}
    readers = []
    for name, stream in streams.items():
        reader = threading.Thread(target=_capture, args=(stream, buffers[name]), daemon=True)
        reader.start()
        readers.append(reader)
    try:
        code = proc.wait(timeout=case["seconds"])
        timed_out = False
    except subprocess.TimeoutExpired:
        if group:
            os.killpg(proc.pid, signal.SIGKILL)
        else:
            proc.kill()
        proc.wait()
        code, timed_out = -1, True
    for reader in readers:
        reader.join(timeout=1.0)
    result = {name: _output(data) for name, data in buffers.items()}
    if not separate:
        result["started_unix_ms"] = started
    result.update(exit_code=code, timed_out=timed_out,
                  duration_ms=(time.monotonic_ns() - begin) // 1_000_000)
    return result


def _export(root):
    if root.is_symlink():
        raise ValueError("workspace must not be a symlink")
    root = root.resolve(strict=True)
    files = {}
    skipped = total = 0
    for directory, dirs, names in os.walk(root, followlinks=False):
        for name in dirs[:] + names:
            path = Path(directory) / name
            if path.is_symlink():
                skipped += 1
                if name in dirs:
                    dirs.remove(name)
                continue
            if not path.resolve().is_relative_to(root):
                raise ValueError("path outside workspace")
            if name in dirs:
                if name in ("__pycache__", ".pytest_cache"):
                    dirs.remove(name)
                continue
            if not path.is_file():
                continue
            with path.open("rb") as stream:
                data = stream.read(MAX_EXPORT_BYTES + 1)
            try:
                content, _ = codecs.utf_8_decode(data, "strict", len(data) <= MAX_EXPORT_BYTES)
            except UnicodeDecodeError:
                continue
            total += len(data)
            if total > MAX_EXPORT_BYTES or len(files) >= MAX_EXPORT_FILES:
                raise ValueError("export limit exceeded")
            files[path.relative_to(root).as_posix()] = content
    return {"files": files, "skipped_symlinks": skipped}


def main(argv=()):
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=("oneshot", "init", "exec", "export"), default="oneshot")
    base = "/tmp" if os.name == "posix" else tempfile.gettempdir()
    parser.add_argument("--workspace-dir", type=Path, default=Path(base) / "workspace")
    args = parser.parse_args(argv)
    root = args.workspace_dir
    if args.mode == "export":
        result = _export(root)
    else:
        case = json.load(sys.stdin)
        if args.mode == "init":
            if case.get("overlay_files"):
                raise ValueError("overlay_files forbidden in exploration")
            if root.exists():
                shutil.rmtree(root)
            root.mkdir(parents=True)
            files = case.get("files") or {}
            for name, content in files.items():
                _write_file(root, name, content)
            result = {"ok": True, "files": len(files)}
        elif args.mode == "exec":
            result = _execute(root, case)
        else:
            result = _oneshot(case)
    print(json.dumps(result))


if __name__ == "__main__":
    main(sys.argv[1:])
