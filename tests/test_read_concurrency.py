"""Multi-process read-view concurrency tests.

These tests cover the read-side guarantees of the unified repository read
view:

* an in-flight restore finishes against its fixed manifest while deletes,
  garbage collection and index rebuilds run concurrently;
* a fresh read observes a committed delete immediately;
* a killed reader releases its flock-backed read lease so the next GC
  reclaims payloads that only that reader was keeping;
* continuous readers interleaved with save/delete/gc/rebuild workers never
  observe a missing or corrupt payload.
"""

from __future__ import annotations

import multiprocessing as mp
import os
import tempfile
import time
import traceback
import unittest
from pathlib import Path

from snapsnap import Repository
from snapsnap.reads import read_active_read_leases
from tests.fixtures import make_tree, walk_files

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


class ReadConcurrencyTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.work = Path(self._tmp.name)
        self.repo_dir = self.work / "repo"
        self.work_dir = self.work / "work"
        self.work_dir.mkdir()
        Repository.init(self.repo_dir).close()
        self.src = self.work_dir / "src"
        make_tree(
            self.src,
            {
                "a.txt": b"alpha payload" * 256,
                "d/b.bin": b"bravo payload" * 256,
                "shared.log": b"common bytes" * 256,
            },
        )
        repo = Repository(self.repo_dir)
        try:
            self.version = repo.save(self.src, name="held").version_id
            self.expected = walk_files(self.src)
        finally:
            repo.close()
        self.base_env = {
            "SNAP_REPO": str(self.repo_dir),
            "SNAP_WORK": str(self.work_dir),
            "SNAP_VERSION": "held",
            "PATH": os.environ.get("PATH", ""),
        }

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _spawn(
        self, target: str, name: str, env: dict[str, str] | None = None
    ) -> mp.process.BaseProcess:
        ctx = mp.get_context("fork")
        proc = ctx.Process(
            target=_bootstrap,
            args=(target, dict(self.base_env if env is None else env)),
            name=name,
        )
        proc.start()
        return proc

    def _wait_barrier(self, name: str) -> None:
        path = self.work_dir / name
        deadline = time.time() + 30.0
        while not path.exists():
            self.assertLess(time.time(), deadline, f"barrier {name} never appeared")
            time.sleep(0.02)

    # ---------------------------------------------------------- in-flight GC

    def test_inflight_restore_survives_delete_and_repeated_gc(self) -> None:
        reader = self._spawn("tests.workers:restore_reader_worker", "reader")
        self._wait_barrier("barrier-ready")

        repo = Repository(self.repo_dir)
        try:
            # The reader's lease must be visible to other processes.
            self.assertEqual(
                read_active_read_leases(repo.paths.reads),
                {f.hash for f in repo.list_files(self.version)},
            )
            repo.delete(self.version)
            for _ in range(3):
                report = repo.gc()
                self.assertEqual(report.removed_objects, 0)
        finally:
            repo.close()

        (self.work_dir / "barrier-proceed").write_text("go")
        reader.join(TIMEOUT)
        self._assert_clean(reader)
        self._wait_barrier("barrier-done")

        # The restore completed with the exact captured bytes.
        self.assertEqual(
            walk_files(self.work_dir / "reader-restore"), self.expected
        )

        # After the reader exits, the next GC reclaims everything.
        repo = Repository(self.repo_dir)
        try:
            self.assertEqual(read_active_read_leases(repo.paths.reads), set())
            result = repo.gc()
            self.assertGreater(result.removed_objects, 0)
            objects = [p for p in repo.paths.objects.rglob("*") if p.is_file()]
            self.assertEqual(objects, [])
        finally:
            repo.close()

    def test_inflight_restore_survives_index_rebuild_swap(self) -> None:
        reader = self._spawn("tests.workers:restore_reader_worker", "reader")
        self._wait_barrier("barrier-ready")

        repo = Repository(self.repo_dir)
        try:
            generation = repo.rebuild_index()
            self.assertGreaterEqual(generation, 2)
            # Save + rebuild again so the generation the view was built on
            # gets pruned while the reader is still mid-flight.
            other = self.work_dir / "other-src"
            make_tree(other, {"extra": b"another version"})
            repo.save(other, name="other")
            repo.rebuild_index()
            repo.delete(self.version)
            repo.gc()  # lease keeps the held version's payloads in place
        finally:
            repo.close()

        (self.work_dir / "barrier-proceed").write_text("go")
        reader.join(TIMEOUT)
        self._assert_clean(reader)
        self.assertEqual(
            walk_files(self.work_dir / "reader-restore"), self.expected
        )

    # ---------------------------------------------------- delete visibility

    def test_new_read_observes_delete_immediately_while_old_read_continues(self) -> None:
        holder = self._spawn("tests.workers:held_reader_worker", "holder")
        self._wait_barrier("barrier-ready")

        repo = Repository(self.repo_dir)
        try:
            repo.delete(self.version)
            repo.gc()  # holder's lease still protects the payloads
            # A brand-new view cannot resolve the deleted version.
            from snapsnap.errors import VersionNotFoundError

            with self.assertRaises(VersionNotFoundError):
                with repo.read_view("held"):
                    pass
        finally:
            repo.close()

        (self.work_dir / "barrier-stop").write_text("stop")
        holder.join(TIMEOUT)
        self._assert_clean(holder)

        repo = Repository(self.repo_dir)
        try:
            result = repo.gc()
            self.assertGreater(result.removed_objects, 0)
            self.assertEqual(
                [p for p in repo.paths.objects.rglob("*") if p.is_file()], []
            )
        finally:
            repo.close()

    # ------------------------------------------------------- killed readers

    def test_killed_reader_releases_lease_and_next_gc_reclaims_payloads(self) -> None:
        victim = self._spawn("tests.workers:held_reader_worker", "victim")
        self._wait_barrier("barrier-ready")

        repo = Repository(self.repo_dir)
        try:
            leases = list(repo.paths.reads.glob("*.read"))
            self.assertEqual(len(leases), 1)
            self.assertNotEqual(
                read_active_read_leases(repo.paths.reads), set()
            )
            repo.delete(self.version)
            first = repo.gc()
            self.assertEqual(first.removed_objects, 0)
        finally:
            repo.close()

        victim.kill()
        victim.join(TIMEOUT)
        self.assertEqual(victim.exitcode, -9)

        # The kernel has released the flock; the stale lease is reaped and
        # the payloads kept only for that reader are reclaimed by next GC.
        repo = Repository(self.repo_dir)
        try:
            report = repo.gc()
            self.assertGreater(report.removed_objects, 0)
            self.assertEqual(
                list(repo.paths.reads.glob("*.read")), []
            )
            self.assertEqual(
                [p for p in repo.paths.objects.rglob("*") if p.is_file()], []
            )
            # The repository stays healthy and can be written/read again.
            again = self.work_dir / "again-src"
            make_tree(again, {"fresh": b"new life"})
            repo.save(again, name="again")
            self.assertTrue(repo.verify().ok)
        finally:
            repo.close()

    # ----------------------------------------------------------- mixed load

    def test_continuous_readers_under_save_delete_gc_rebuild_load(self) -> None:
        duration = 6.0
        deadline = str(duration + 5.0)
        env = dict(self.base_env)
        env["SNAP_DEADLINE_S"] = deadline
        procs = [
            self._spawn(
                "tests.workers:save_worker",
                "save-alpha",
                {**env, "SNAP_TAG": "alpha", "SNAP_ITERS": "20"},
            ),
            self._spawn(
                "tests.workers:delete_worker",
                "delete",
                {
                    **env,
                    "SNAP_TAG": "deleter",
                    "SNAP_EXPECT": "12",
                },
            ),
            self._spawn("tests.workers:gc_worker", "gc", env),
            self._spawn("tests.workers:rebuild_worker", "rebuild", env),
            self._spawn(
                "tests.workers:cyclic_reader_worker",
                "reader-1",
                {**env, "SNAP_TAG": "r1"},
            ),
            self._spawn(
                "tests.workers:cyclic_reader_worker",
                "reader-2",
                {**env, "SNAP_TAG": "r2"},
            ),
        ]
        for proc in procs:
            proc.join(TIMEOUT)
            self._assert_clean(proc)

        repo = Repository(self.repo_dir)
        try:
            self.assertTrue(repo.verify().ok)
            for info in repo.list_versions():
                out = self.work_dir / f"final-{info.version_id}"
                report = repo.restore(info.version_id, out)
                self.assertTrue(
                    report.ok,
                    [f"{e.relpath}:{e.reason}" for e in report.errors],
                )
        finally:
            repo.close()

    # ------------------------------------------------------------- helpers

    @staticmethod
    def _assert_clean(proc: mp.process.BaseProcess) -> None:
        unittest.TestCase().assertIsNotNone(proc.exitcode, f"{proc.name} hung")
        unittest.TestCase().assertEqual(
            proc.exitcode, 0, f"{proc.name} failed with {proc.exitcode}"
        )


if __name__ == "__main__":
    unittest.main()
