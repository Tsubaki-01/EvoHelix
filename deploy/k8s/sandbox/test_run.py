import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

import run


class SandboxRunTests(unittest.TestCase):
    def execute(self, script, **files):
        case = {"command": [sys.executable, "-c", script], "seconds": 5, **files}
        output = io.StringIO()
        with patch("sys.stdin", io.StringIO(json.dumps(case))), redirect_stdout(output):
            run.main()
        result = json.loads(output.getvalue())
        self.assertEqual(result["exit_code"], 0, result["output"])
        return result["output"].strip()

    def test_oneshot_timeout_kills_process_group(self):
        proc = Mock(pid=123, stdout=io.BytesIO())
        proc.wait.side_effect = [run.subprocess.TimeoutExpired("cmd", 1), -9]
        with patch.object(run, "os") as system, patch.object(
            run.subprocess, "Popen", return_value=proc
        ) as spawn, patch.object(run.signal, "SIGKILL", 9, create=True):
            system.name = "posix"
            result = run._execute(".", {"command": ["cmd"], "seconds": 1}, separate=False)
        self.assertTrue(result["timed_out"])
        self.assertTrue(spawn.call_args.kwargs["start_new_session"])
        system.killpg.assert_called_once_with(123, 9)

    def test_normal_files(self):
        output = self.execute(
            "print(open('src/input.txt').read())", files={"src/input.txt": "original"}
        )
        self.assertEqual(output, "original")

    def test_deleted_overlay(self):
        output = self.execute(
            "import os; os.chmod('check.py', 0o644); os.unlink('check.py'); print('done')",
            files={},
            overlay_files={"check.py": "fixture"},
        )
        self.assertEqual(output, "done")

    def test_large_output(self):
        output = self.execute(
            "import sys; print('begin', flush=True); sys.stderr.write('x' * 1000000)",
            files={},
        )
        self.assertTrue(output.startswith("begin"))
        self.assertLessEqual(len(output.encode()), 256 * 1024)
        self.assertTrue(output.endswith("[truncated]"))

    def test_truncated_utf8_output(self):
        output = self.execute("import sys; sys.stdout.buffer.write('中'.encode() * 100000)")
        self.assertLessEqual(len(output.encode()), 256 * 1024)
        self.assertTrue(output.endswith("[truncated]"))

    def test_optional_files(self):
        self.assertEqual(self.execute("print(1)"), "1")
        self.assertEqual(self.execute("print(2)", files=None), "2")

    def test_overlay_replaces_tampered_file(self):
        output = self.execute(
            "print(open('tests/check.py').read(), open('data/input').read())",
            files={"tests/check.py": "tampered"},
            overlay_files={"tests/check.py": "trusted", "data/input": "fixture"},
        )
        self.assertEqual(output, "trusted fixture")

    def test_overlay_is_read_only(self):
        output = self.execute(
            "import os, stat; print(os.stat('check.py').st_mode & stat.S_IWRITE)",
            files={},
            overlay_files={"check.py": "trusted"},
        )
        self.assertEqual(output, "0")

    @unittest.skipIf(os.name == "posix" and os.geteuid() == 0, "root can write read-only files")
    def test_overlay_write_fails(self):
        output = self.execute(
            "try:\n    open('check.py', 'w')\nexcept PermissionError:\n    print('read-only')",
            files={},
            overlay_files={"check.py": "trusted"},
        )
        self.assertEqual(output, "read-only")

    def test_rejects_paths_outside_work_directory(self):
        for field in ("files", "overlay_files"):
            for name in ("dir/../outside", os.path.abspath("outside")):
                with self.subTest(field=field, name=name):
                    case = {"files": {}, field: {name: "invalid"}}
                    with self.assertRaisesRegex(ValueError, "relative path"):
                        self.execute("pass", **case)


class SessionTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "workspace"

    def mode(self, mode, **data):
        output = io.StringIO()
        with patch("sys.stdin", io.StringIO(json.dumps(data))), redirect_stdout(output):
            run.main(["--mode", mode, "--workspace-dir", str(self.root)])
        return json.loads(output.getvalue())

    def execute(self, script, seconds=5):
        return self.mode("exec", command=[sys.executable, "-c", script], seconds=seconds)

    def test_limits(self):
        mb, n = "SANDBOX_RLIMIT_AS_MB", "SANDBOX_RLIMIT_NPROC"
        for env, expected in [({mb: "256", n: "48"}, (256, 48)), ({}, (128, 32)), ({mb: "", n: ""}, (128, 32))]:
            resource = Mock()
            with patch.dict(sys.modules, resource=resource), patch.dict(os.environ, env, clear=True):
                run._apply_child_limits()
            size = expected[0] << 20
            resource.setrlimit.assert_any_call(resource.RLIMIT_AS, (size, size))
            resource.setrlimit.assert_any_call(resource.RLIMIT_NPROC, (expected[1], expected[1]))

        for name in (mb, n):
            for value in ("bad", "0", "-5"):
                with patch.dict(sys.modules, resource=Mock()), patch.dict(os.environ, {name: value}, clear=True):
                    with self.assertRaisesRegex(ValueError, f"{name} must be a positive integer"):
                        run._apply_child_limits()

    def test_oneshot_limits(self):
        resource = Mock()
        with patch.dict(sys.modules, resource=resource), patch.dict(os.environ, {}, clear=True):
            run._apply_child_limits(include_as=False)
        resource.setrlimit.assert_called_once_with(resource.RLIMIT_NPROC, (32, 32))

    def test_persistence(self):
        self.assertEqual(self.mode("init", files={"src/a": "a"}), {"ok": True, "files": 1})
        self.assertEqual(self.execute("open('src/a','a').write('b')")["exit_code"], 0)
        res = self.execute("import sys; print(open('src/a').read()); print('err', file=sys.stderr)")
        self.assertEqual((res["stdout"].strip(), res["stderr"].strip()), ("ab", "err"))
        for cache in ("__pycache__", ".pytest_cache"):
            run._write_file(self.root, cache + "/file", "skip")
        (self.root / "binary").write_bytes(b"\xff")
        self.assertEqual(self.mode("export")["files"], {"src/a": "ab"})
        self.mode("init")
        self.assertEqual(self.mode("export")["files"], {})

    def test_timeout_and_capture(self):
        self.mode("init")
        self.assertTrue(self.execute("import time; time.sleep(10)", 0.1)["timed_out"])
        res = self.execute("import sys; [s.buffer.write('中'.encode()*100000) for s in (sys.stdout, sys.stderr)]")
        for key in ("stdout", "stderr"):
            self.assertTrue(res[key].endswith("[truncated]"))
            self.assertLessEqual(len(res[key].encode()), run.OUTPUT_LIMIT)

    def test_reject_overlay(self):
        with self.assertRaises(ValueError):
            self.mode("init", overlay_files={"hidden": "secret"})

    def test_symlinks(self):
        self.mode("init")
        outside = self.root.parent / "outside"
        outside.write_text("secret")
        try:
            (self.root / "link").symlink_to(outside)
            (self.root / "dir").symlink_to(outside.parent, target_is_directory=True)
        except OSError:
            self.skipTest("symlink creation unavailable")
        self.assertEqual(self.mode("export"), {"files": {}, "skipped_symlinks": 2})

    def test_export_limits(self):
        self.mode("init", files={"a": "中", "b": "1"})
        for name, limit in (("MAX_EXPORT_FILES", 1), ("MAX_EXPORT_BYTES", 3)):
            with patch.object(run, name, limit), self.assertRaises(ValueError):
                self.mode("export")


if __name__ == "__main__":
    unittest.main()
