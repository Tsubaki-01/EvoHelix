import io
import json
import os
import sys
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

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


if __name__ == "__main__":
    unittest.main()
