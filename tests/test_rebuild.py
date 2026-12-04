"""Event-log integrity and online index rebuild / crash-recovery tests."""

from __future__ import annotations

import os
import sqlite3
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
from pathlib import Path

from snapsnap import Repository
from snapsnap.index import current_db_path
from snapsnap.log import scan_log
from snapsnap.paths import RepoPaths
from tests.fixtures import make_tree, walk_files


REPO_ROOT = Path(__file__).resolve().parents[1]


class RebuildTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.work = Path(self._tmp.name)
        self.repo_dir = self.work / "repo"
        self.repo = Repository.init(self.repo_dir)
        src = self.work / "src"
        make_tree(src, {"f1": b"one", "d/f2": b"two", "f3": b"one"})
        self.v1 = self.repo.save(src, name="first").version_id
        self.v2 = self.repo.save(src).version_id
        self.repo.delete(self.v2)
        self.v3 = self.repo.save(src, name="third").version_id

    def tearDown(self) -> None:
        self.repo.close()
        self._tmp.cleanup()

    def _snapshot_index(self) -> list[tuple]:
        conn = sqlite3.connect(current_db_path(self.repo.paths))
        try:
            versions = conn.execute(
                "SELECT version_id, name FROM versions ORDER BY version_id"
            ).fetchall()
            files = conn.execute(
                "SELECT version_id, relpath, object_hash, size FROM files "
                "ORDER BY version_id, relpath"
            ).fetchall()
            refs = conn.execute(
                "SELECT object_hash, refs FROM refcounts ORDER BY object_hash"
            ).fetchall()
            return [tuple(versions), tuple(files), tuple(refs)]
        finally:
            conn.close()

    def test_rebuild_reproduces_index_and_keeps_versions_usable(self) -> None:
        before = self._snapshot_index()
        generation = self.repo.rebuild_index()
        self.assertGreaterEqual(generation, 2)
        self.assertEqual(self._snapshot_index(), before)
        # Same versions visible; restored content still byte-identical.
        ids = sorted(v.version_id for v in self.repo.list_versions())
        self.assertEqual(ids, sorted([self.v1, self.v3]))
        target = self.work / "out"
        report = self.repo.restore("third", target)
        self.assertTrue(report.ok)
        self.assertEqual(
            walk_files(target),
            {"f1": b"one", "d/f2": b"two", "f3": b"one"},
        )

    def test_lost_index_rebuilt_automatically_on_open(self) -> None:
        # Remove pointer and every index database, keep metadata log only.
        for p in self.repo.paths.index_dir.glob("*"):
            p.unlink()
        self.repo.close()
        reopened = Repository(self.repo_dir)
        try:
            self.assertEqual(
                sorted(v.version_id for v in reopened.list_versions()),
                sorted([self.v1, self.v3]),
            )
            self.assertTrue(reopened.verify().ok)
        finally:
            reopened.close()

    def test_corrupt_index_rebuilt_automatically(self) -> None:
        db = current_db_path(self.repo.paths)
        db.write_bytes(b"not a sqlite database" * 8)
        self.repo.close()
        reopened = Repository(self.repo_dir)
        try:
            self.assertTrue(reopened.verify().ok)
            self.assertEqual(len(reopened.list_versions()), 2)
        finally:
            reopened.close()

    def test_torn_log_tail_is_truncated_without_losing_commits(self) -> None:
        log = self.repo.paths.log_file
        good_size = log.stat().st_size
        with open(log, "ab") as fh:
            fh.write(b"SNAP\x00\x00\x10\x00garbage-partial-frame")
        scan = scan_log(log)
        self.assertFalse(scan.clean)
        self.assertEqual(scan.good_end, good_size)
        committed = scan.last_seq
        # Every normal operation first reconciles the torn tail.
        self.assertEqual(len(self.repo.list_versions()), 2)
        self.assertTrue(scan_log(log).clean)
        self.assertEqual(log.stat().st_size, good_size)
        # New events continue from the exact next sequence number.
        src = self.work / "post-crash-src"
        make_tree(src, {"f": b"after crash"})
        info = self.repo.save(src, name="post-crash")
        scan2 = scan_log(log)
        self.assertTrue(scan2.clean)
        self.assertEqual(scan2.last_seq, committed + 1)
        self.assertEqual(info.version_id, f"v{committed + 1:010d}")
        self.assertTrue(self.repo.verify("post-crash").ok)

    def test_killed_rebuild_leaves_working_repository_and_rebuilds_again(self) -> None:
        env = dict(os.environ)
        env["SNAPSNAP_REBUILD_DELAY"] = "after_build:30"
        wrapper = REPO_ROOT / "snapsnap_cli.py"
        script = textwrap.dedent(
            f"""
            import sys
            sys.path.insert(0, {str(REPO_ROOT)!r})
            from snapsnap import Repository
            repo = Repository({str(self.repo_dir)!r})
            repo.rebuild_index()
            """
        )
        proc = subprocess.Popen(
            [sys.executable, "-I", "-c", script],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        # Wait until the rebuild has built the candidate database.
        deadline = time.time() + 20
        killed = False
        while time.time() < deadline:
            if proc.poll() is not None:
                break
            candidates = list(self.repo.paths.index_dir.glob("index-*.sqlite"))
            if len(candidates) >= 2:
                proc.kill()
                proc.wait(timeout=10)
                killed = True
                break
            time.sleep(0.05)
        self.assertTrue(killed, "rebuild subprocess did not reach build phase")
        out, err = proc.communicate(timeout=5)
        self.assertEqual(proc.returncode, -9)

        # The repository remains fully usable with the previously committed
        # index; no partial candidate is promoted into CURRENT.
        survivor = Repository(self.repo_dir)
        try:
            self.assertEqual(
                sorted(v.version_id for v in survivor.list_versions()),
                sorted([self.v1, self.v3]),
            )
            self.assertTrue(survivor.verify().ok)
            # And a fresh rebuild completes normally.
            gen = survivor.rebuild_index()
            self.assertIsInstance(gen, int)
            self.assertTrue(survivor.verify().ok)
        finally:
            survivor.close()


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
