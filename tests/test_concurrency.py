"""Multi-process concurrency tests on a shared repository.

Every child process receives an explicit environment dictionary through the
fork-safe bootstrap, so tests never depend on the timing of parent-process
``os.environ`` mutations.
"""

from __future__ import annotations

import multiprocessing as mp
import os
import sqlite3
import tempfile
import time
import traceback
import unittest
from pathlib import Path

from snapsnap import Repository
from snapsnap.index import current_db_path
from snapsnap.log import scan_log
from tests.fixtures import walk_files

SAVE_ITERS = 12
SAVE_WORKERS = 4
TIMEOUT = 120.0


def _bootstrap(target: str, env: dict[str, str]) -> None:  # pragma: no cover
    os.environ.clear()
    os.environ.update(env)
    try:
        module_name, func_name = target.split(":", 1)
        module = __import__(module_name, fromlist=[func_name])
        getattr(module, func_name)()
    except BaseException:
        traceback.print_exc()
        raise


class ConcurrencyTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.work = Path(self._tmp.name)
        self.repo_dir = self.work / "repo"
        self.work_dir = self.work / "work"
        self.work_dir.mkdir()
        Repository.init(self.repo_dir).close()
        self.base_env = {
            "SNAP_REPO": str(self.repo_dir),
            "SNAP_WORK": str(self.work_dir),
            "SNAP_ITERS": str(SAVE_ITERS),
            "PATH": os.environ.get("PATH", ""),
        }

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _spawn(
        self, target: str, name: str, env: dict[str, str]
    ) -> mp.process.BaseProcess:
        ctx = mp.get_context("fork")
        proc = ctx.Process(target=_bootstrap, args=(target, env), name=name)
        proc.start()
        return proc

    def _save_env(self, tag: str, **extra: str) -> dict[str, str]:
        env = dict(self.base_env)
        env["SNAP_TAG"] = tag
        env.update(extra)
        return env

    @staticmethod
    def _assert_clean_exit(proc: mp.process.BaseProcess) -> None:
        unittest.TestCase().assertIsNotNone(proc.exitcode, f"{proc.name} hung")
        unittest.TestCase().assertEqual(
            proc.exitcode, 0, f"{proc.name} failed with {proc.exitcode}"
        )

    def test_concurrent_saves_commit_all_versions_with_exact_bytes(self) -> None:
        tags = [f"w{i}" for i in range(SAVE_WORKERS)]
        procs = [
            self._spawn(
                "tests.workers:save_worker",
                f"save-{tag}",
                self._save_env(tag),
            )
            for tag in tags
        ]
        for proc in procs:
            proc.join(TIMEOUT)
            self._assert_clean_exit(proc)

        repo = Repository(self.repo_dir)
        try:
            versions = repo.list_versions()
            self.assertEqual(len(versions), SAVE_WORKERS * SAVE_ITERS)
            self.assertEqual(len({v.version_id for v in versions}), len(versions))
            scan = scan_log(repo.paths.log_file)
            self.assertTrue(scan.clean)
            conn = sqlite3.connect(current_db_path(repo.paths))
            try:
                self.assertEqual(
                    conn.execute("SELECT last_seq FROM meta").fetchone()[0],
                    scan.last_seq,
                )
            finally:
                conn.close()
            self.assertTrue(repo.verify().ok)

            for tag in tags:
                for j in range(SAVE_ITERS):
                    out = self.work / f"restore-{tag}-{j}"
                    report = repo.restore(f"{tag}-v{j}", out)
                    self.assertTrue(
                        report.ok,
                        [f"{e.version_id}:{e.relpath}:{e.reason}"
                         for e in report.errors],
                    )
                    expected = {
                        f"file-{j % 5}.bin": f"{tag}-{j % 7}".encode() * 64,
                        "common.log": b"shared payload across all saves",
                        "nested/meta.txt": f"{tag}:{j}".encode(),
                    }
                    self.assertEqual(walk_files(out), expected)
        finally:
            repo.close()

    def test_saves_deletes_and_gc_interleave_without_losing_live_data(self) -> None:
        duration = 8.0
        deadline = str(duration + 5.0)
        procs = [
            self._spawn(
                "tests.workers:save_worker",
                "save-alpha",
                self._save_env("alpha", SNAP_DEADLINE_S=deadline),
            ),
            self._spawn(
                "tests.workers:save_worker",
                "save-bravo",
                self._save_env("bravo", SNAP_DEADLINE_S=deadline),
            ),
            self._spawn(
                "tests.workers:delete_worker",
                "delete",
                self._save_env(
                    "deleter",
                    SNAP_DEADLINE_S=deadline,
                    SNAP_EXPECT=str(SAVE_ITERS),
                ),
            ),
            self._spawn(
                "tests.workers:gc_worker",
                "gc",
                self._save_env("gc", SNAP_DEADLINE_S=deadline),
            ),
        ]
        for proc in procs:
            proc.join(TIMEOUT)
            self._assert_clean_exit(proc)

        repo = Repository(self.repo_dir)
        try:
            self.assertTrue(scan_log(repo.paths.log_file).clean)
            names = {v.name for v in repo.list_versions()}
            self.assertTrue(
                not any(n and n.startswith("deleter") for n in names), names
            )
            self.assertEqual(
                sorted(names),
                sorted(
                    f"{tag}-v{i}"
                    for tag in ("alpha", "bravo")
                    for i in range(SAVE_ITERS)
                ),
            )
            report = repo.verify()
            self.assertTrue(report.ok, report.affected_paths())
            before = sum(1 for _ in repo.paths.objects.rglob("*") if _.is_file())
            for name in sorted(names):
                repo.delete(name)
            result = repo.gc()
            self.assertGreater(result.removed_objects, 0)
            after = [p for p in repo.paths.objects.rglob("*") if p.is_file()]
            self.assertEqual(after, [])
            self.assertEqual(before, result.kept_objects + result.removed_objects)
        finally:
            repo.close()

    def test_gc_cannot_remove_payloads_of_an_in_progress_backup(self) -> None:
        saver = self._spawn(
            "tests.workers:long_save_worker",
            "long-save",
            self._save_env("long", SNAP_HOLD_S="4.0"),
        )
        time.sleep(1.0)
        repo = Repository(self.repo_dir)
        try:
            repo.gc()  # must preserve the pinned, not-yet-committed payload
        finally:
            repo.close()
        saver.join(TIMEOUT)
        self._assert_clean_exit(saver)

        repo = Repository(self.repo_dir)
        try:
            self.assertTrue(repo.verify().ok)
            self.assertEqual([v.name for v in repo.list_versions()], ["long-save"])
            out = self.work / "long-restore"
            self.assertTrue(repo.restore("long-save", out).ok)
            self.assertEqual(
                (out / "held.bin").read_bytes(),
                b"payload protected by pin" * 128,
            )
        finally:
            repo.close()

    def test_rebuild_runs_alongside_writes_and_reflects_them(self) -> None:
        duration = 8.0
        deadline = str(duration + 5.0)
        procs = [
            self._spawn(
                "tests.workers:save_worker",
                f"save-{tag}",
                self._save_env(tag, SNAP_DEADLINE_S=deadline),
            )
            for tag in ("c1", "c2", "c3")
        ]
        procs.append(
            self._spawn(
                "tests.workers:rebuild_worker",
                "rebuild",
                self._save_env("rebuild", SNAP_DEADLINE_S=deadline),
            )
        )
        procs.append(
            self._spawn(
                "tests.workers:verify_worker",
                "verify",
                self._save_env("verify", SNAP_DEADLINE_S=deadline),
            )
        )
        for proc in procs:
            proc.join(TIMEOUT)
            self._assert_clean_exit(proc)

        repo = Repository(self.repo_dir)
        try:
            expected = {
                f"{tag}-v{i}"
                for tag in ("c1", "c2", "c3")
                for i in range(SAVE_ITERS)
            }
            self.assertEqual({v.name for v in repo.list_versions()}, expected)
            self._assert_index_matches_log(repo)
            self.assertTrue(repo.verify().ok)
        finally:
            repo.close()

    def _assert_index_matches_log(self, repo: Repository) -> None:
        from snapsnap.repo import Repository as _R

        scan = scan_log(repo.paths.log_file)
        live = _R._live_hashes_from_events(scan.events)
        conn = sqlite3.connect(current_db_path(repo.paths))
        try:
            self.assertEqual(
                conn.execute("SELECT last_seq FROM meta").fetchone()[0],
                scan.last_seq,
            )
            indexed = {
                row[0]
                for row in conn.execute(
                    "SELECT object_hash FROM refcounts WHERE refs > 0"
                )
            }
        finally:
            conn.close()
        self.assertEqual(indexed, live)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
