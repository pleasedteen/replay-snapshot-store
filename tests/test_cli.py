"""End-to-end tests for the ``snapsnap`` command line entry point."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
from tests.fixtures import make_tree, walk_files  # noqa: E402


class CliTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.work = Path(self._tmp.name)
        self.repo_dir = self.work / "repo"
        self.src = self.work / "src"
        make_tree(self.src, {"a.txt": b"cli payload", "d/b": b"second"})

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _run(self, *args: str, expect: int = 0) -> subprocess.CompletedProcess:
        proc = subprocess.run(
            [sys.executable, "-I", str(REPO_ROOT / "snapsnap_cli.py"), *args],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            env={"PATH": os.environ.get("PATH", "")},
        )
        self.assertEqual(
            proc.returncode,
            expect,
            f"cmd={args}\nstdout={proc.stdout}\nstderr={proc.stderr}",
        )
        return proc

    def test_full_cli_lifecycle_text_and_json(self) -> None:
        self._run("init", str(self.repo_dir))
        out = self._run("save", str(self.repo_dir), str(self.src), "--name", "r1")
        self.assertIn("v0000000001", out.stdout)
        self._run("save", str(self.repo_dir), str(self.src), "--json")

        listed = self._run("list", str(self.repo_dir), "--json")
        versions = json.loads(listed.stdout)
        self.assertEqual(len(versions), 2)
        self.assertEqual(versions[0]["name"], "r1")

        shown = self._run("show", str(self.repo_dir), "r1", "--json")
        files = json.loads(shown.stdout)
        self.assertEqual({f["path"] for f in files}, {"a.txt", "d/b"})

        verify = self._run("verify", str(self.repo_dir), "--json")
        report = json.loads(verify.stdout)
        self.assertTrue(report["ok"])

        target = self.work / "out"
        self._run("restore", str(self.repo_dir), "r1", str(target))
        self.assertEqual(walk_files(target), walk_files(self.src))

        self._run("delete", str(self.repo_dir), "v0000000002")
        gc = self._run("gc", str(self.repo_dir), "--json")
        self.assertGreaterEqual(json.loads(gc.stdout)["removed_objects"], 0)

        rebuilt = self._run("rebuild", str(self.repo_dir), "--json")
        self.assertGreaterEqual(json.loads(rebuilt.stdout)["generation"], 2)

        self._run("list", str(self.repo_dir))  # text output works too

    def test_verify_exit_code_one_on_corruption(self) -> None:
        self._run("init", str(self.repo_dir))
        self._run("save", str(self.repo_dir), str(self.src), "--name", "r1")
        obj = next(
            p for p in self.repo_dir.glob("objects/*/*") if p.is_file()
        )
        obj.write_bytes(b"corrupted")
        proc = self._run("verify", str(self.repo_dir), expect=1)
        self.assertIn("problem", proc.stdout)

    def test_unknown_repo_returns_two(self) -> None:
        proc = self._run("list", str(self.work / "missing"), expect=2)
        self.assertIn("error", proc.stderr)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
