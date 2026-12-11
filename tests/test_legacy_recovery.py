"""Regression tests for the legacy stale-index / seq-collision defect.

An old writer allocated delete sequence numbers from the derived SQLite
index instead of the authoritative log.  When that index lagged behind the
log (a rebuilt generation, a crash between the log fsync and the index
write, ...), the delete reused a seq already owned by a durable commit.
Replaying with the old ``seq > last_seq`` filter then silently dropped the
earlier version, and every subsequently opened repository inherited the
broken list while a log-only rebuild disagreed.

These tests build that exact on-disk state and assert that an ordinary
``Repository(root)`` open recovers the full list with original version ids
and file contents, that further saves/deletes keep working with fresh
sequence numbers, and that the live index and a fresh rebuild always agree.
"""

from __future__ import annotations

import multiprocessing as mp
import os
import sqlite3
import tempfile
import traceback
import unittest
from pathlib import Path

from snapsnap import Repository
from snapsnap.index import current_db_path, get_last_seq
from snapsnap.log import append_event, scan_log, summarize_log
from tests.fixtures import make_tree, walk_files


def _rewrite_collided_log(repo_dir: Path, frames: list[dict]) -> None:
    """Replace the log with a legacy seq-collision layout.

    Frames arrive as the healthy sequence [seed(commit), run-a(commit),
    run-b(commit)].  We insert a stale-index delete of seed reusing run-a's
    seq, reproducing the historical corruption while keeping run-b's frame.
    """
    log = Repository(repo_dir).paths.log_file
    seed, run_a, run_b = frames
    delete_seed = {
        "seq": run_a["seq"],  # collides with run-a's durable commit seq
        "type": "delete",
        "version_id": seed["version_id"],
        "deleted_at": 999.0,
    }
    log.unlink()
    for event in (seed, run_a, delete_seed, run_b):
        append_event(log, event)


def _long_lived_writer(repo_dir: str, work_dir: str, q: "mp.Queue") -> None:
    """Open first, wait, then delete+save while another process rebuilt.

    Mirrors the issue: this handle is opened before the index generation is
    swapped and before a crash-window orphan lands in the log.  Its delete
    must allocate a seq from the authoritative log, never from the index.
    """
    try:
        work = Path(work_dir)
        repo = Repository(repo_dir)
        try:
            q.put(("ready", None))
            q.get()  # wait until the parent has rebuilt + appended an orphan
            repo.delete("seed")
            src = work / "writer-b"
            make_tree(src, {"b.txt": b"written by the long-lived handle"})
            info = repo.save(src, name="writer-b")
            q.put(("done", info.version_id))
            names = sorted(v.name for v in repo.list_versions())
            q.put(("list", names))
        finally:
            repo.close()
    except BaseException:  # pragma: no cover - surfaced by the parent
        q.put(("error", traceback.format_exc()))


class LegacyRecoveryTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.work = Path(self._tmp.name)
        self.repo_dir = self.work / "repo"
        self.repo = Repository.init(self.repo_dir)

        seed_src = self.work / "seed"
        make_tree(seed_src, {"seed.txt": b"seed bytes payload"})
        self.seed_id = self.repo.save(seed_src, name="seed").version_id

        a_src = self.work / "a"
        make_tree(a_src, {"a.txt": b"alpha", "d/note": b"alpha nested"})
        self.a_id = self.repo.save(a_src, name="run-a").version_id

        b_src = self.work / "b"
        make_tree(b_src, {"b.txt": b"bravo payload"})
        self.b_id = self.repo.save(b_src, name="run-b").version_id
        self.healthy_frames = scan_log(self.repo.paths.log_file).events
        self.repo.close()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_normal_open_recovers_durable_versions(self) -> None:
        _rewrite_collided_log(self.repo_dir, self.healthy_frames)
        # The legacy log is intentionally non-monotonic.
        self.assertFalse(summarize_log(
            Repository(self.repo_dir).paths.log_file).monotonic)

        healed = Repository(self.repo_dir)  # plain open, no special flags
        try:
            versions = healed.list_versions()
            names = sorted(v.name for v in versions)
            ids = sorted(v.version_id for v in versions)
            self.assertEqual(names, ["run-a", "run-b"])
            # Original version ids are preserved, not re-minted.
            self.assertEqual(ids, sorted([self.a_id, self.b_id]))
            self.assertNotIn(self.seed_id, ids)  # the delete still applied

            # Original file contents restore byte-for-byte.
            out = self.work / "restore-a"
            report = healed.restore("run-a", out)
            self.assertTrue(report.ok, report.errors)
            self.assertEqual(
                walk_files(out),
                {"a.txt": b"alpha", "d/note": b"alpha nested"},
            )
            self.assertTrue(healed.verify().ok)
        finally:
            healed.close()

    def test_live_index_and_rebuild_agree_before_and_after_mutations(self) -> None:
        _rewrite_collided_log(self.repo_dir, self.healthy_frames)
        repo = Repository(self.repo_dir)
        try:
            def snapshot() -> list[tuple]:
                return sorted(
                    (v.version_id, v.name, v.file_count, v.total_size)
                    for v in repo.list_versions()
                )

            before = snapshot()
            repo.rebuild_index()
            self.assertEqual(snapshot(), before)

            # Further saves allocate fresh, non-reused sequence numbers.
            c_src = self.work / "c"
            make_tree(c_src, {"c.txt": b"charlie"})
            info_c = repo.save(c_src, name="run-c")
            self.assertNotIn(info_c.version_id, {self.a_id, self.b_id})
            self.assertEqual(info_c.version_id, "v0000000004")

            repo.delete("run-b")
            mid = snapshot()
            repo.rebuild_index()
            self.assertEqual(snapshot(), mid)
            self.assertEqual(
                sorted(v.name for v in repo.list_versions()),
                ["run-a", "run-c"],
            )

            # The recovered index's high-water mark covers every historical seq.
            conn = sqlite3.connect(current_db_path(repo.paths))
            try:
                self.assertGreaterEqual(
                    get_last_seq(conn),
                    summarize_log(repo.paths.log_file).last_seq,
                )
            finally:
                conn.close()
            self.assertTrue(repo.verify().ok)
        finally:
            repo.close()

    def test_long_lived_handle_after_concurrent_rebuild_and_orphan(self) -> None:
        """The exact issue, across real processes.

        Process W opens the repo and stays alive.  The parent rebuilds the
        index (swapping generations) then appends a durable orphan event that
        the committed index does not yet know about (the crash window).  W is
        released, deletes a version and saves again.  Its sequence numbers
        must come from the log so the orphan is never shadowed, and every
        later open plus a fresh rebuild must report the same complete list.
        """
        ctx = mp.get_context("fork")
        q: "mp.Queue" = ctx.Queue()
        writer = ctx.Process(
            target=_long_lived_writer,
            args=(str(self.repo_dir), str(self.work), q),
            name="long-lived-writer",
        )
        writer.start()
        self.assertEqual(q.get(timeout=30)[0], "ready")
        try:
            # Swap the index generation out from under the live handle.
            rebuilder = Repository(self.repo_dir)
            rebuilder.rebuild_index()
            rebuilder.close()

            # Append a fully durable commit straight to the log, leaving the
            # index behind (simulating a crash between log fsync and index).
            paths = Repository(self.repo_dir).paths
            orphan_seq = scan_log(paths.log_file).last_seq + 1
            orphan_src = self.work / "orphan"
            make_tree(orphan_src, {"orphan.txt": b"durable orphan bytes"})
            # Materialize the payload so the recovered version verifies.
            from snapsnap import objects as objects_mod

            digest = objects_mod.hash_file(orphan_src / "orphan.txt")
            objects_mod.materialize(
                paths.tmp, paths.objects, digest, orphan_src / "orphan.txt"
            )
            append_event(paths.log_file, {
                "seq": orphan_seq,
                "type": "commit",
                "version_id": f"v{orphan_seq:010d}",
                "name": "orphan",
                "created_at": 1234.0,
                "files": [{
                    "path": "orphan.txt", "hash": digest,
                    "size": (orphan_src / "orphan.txt").stat().st_size,
                }],
            })

            q.put(("go", None))
            results = {}
            for _ in range(2):
                key, value = q.get(timeout=60)
                results[key] = value
            self.assertNotIn("error", results)
            self.assertIn("orphan", results["list"])
            self.assertIn("writer-b", results["list"])
            self.assertNotIn("seed", results["list"])
        finally:
            writer.join(30)
            self.assertEqual(writer.exitcode, 0)

        # A brand-new process sees the same complete, consistent list.
        fresh = Repository(self.repo_dir)
        try:
            names = sorted(v.name for v in fresh.list_versions())
            self.assertEqual(names, results["list"])
            self.assertTrue(fresh.verify().ok)
            snap = sorted((v.version_id, v.name) for v in fresh.list_versions())
            fresh.rebuild_index()
            self.assertEqual(
                sorted((v.version_id, v.name) for v in fresh.list_versions()),
                snap,
            )
            # No seq reuse: the writer's save followed the log high-water mark.
            self.assertEqual(
                summarize_log(fresh.paths.log_file).last_seq,
                get_last_seq(sqlite3.connect(current_db_path(fresh.paths))),
            )
        finally:
            fresh.close()

    def test_rebuild_tolerates_legacy_log_with_concurrent_tail_writes(self) -> None:
        """Tolerant rebuild must fold frames appended after the bulk build."""
        _rewrite_collided_log(self.repo_dir, self.healthy_frames)

        # Open heals the index, but the on-disk log stays non-monotonic.
        repo = Repository(self.repo_dir)
        try:
            self.assertFalse(summarize_log(repo.paths.log_file).monotonic)
            base = sorted((v.version_id, v.name) for v in repo.list_versions())

            # A tail writer commits while the rebuild's long phase would run.
            # We force the tail path directly by rebuilding after a new save:
            # the candidate's bulk prefix plus the appended tail event.
            tail_src = self.work / "tail"
            make_tree(tail_src, {"tail.txt": b"tail bytes"})
            tail_info = repo.save(tail_src, name="tail-version")

            generation = repo.rebuild_index()
            self.assertIsInstance(generation, int)
            merged = sorted((v.version_id, v.name) for v in repo.list_versions())
            self.assertIn((tail_info.version_id, "tail-version"), merged)
            for row in base:
                self.assertIn(row, merged)
            # A second rebuild is idempotent and still byte-verifiable.
            repo.rebuild_index()
            self.assertEqual(
                sorted((v.version_id, v.name) for v in repo.list_versions()),
                merged,
            )
            self.assertTrue(repo.verify().ok)
        finally:
            repo.close()

    def test_new_writes_always_use_log_sequence_numbers(self) -> None:
        """Seq comes from the authoritative log, not the derived index."""
        repo = Repository(self.repo_dir)
        log_last = summarize_log(repo.paths.log_file).last_seq
        for p in repo.paths.index_dir.glob("*"):
            p.unlink()
        repo.close()

        reopened = Repository(self.repo_dir)  # auto-rebuilds from the log
        try:
            d_src = self.work / "d"
            make_tree(d_src, {"d.txt": b"delta"})
            info = reopened.save(d_src, name="run-d")
            self.assertEqual(info.version_id, f"v{log_last + 1:010d}")
            conn = sqlite3.connect(current_db_path(reopened.paths))
            try:
                self.assertEqual(get_last_seq(conn), log_last + 1)
            finally:
                conn.close()
        finally:
            reopened.close()


class StreamingMemoryTest(unittest.TestCase):
    def test_replay_paths_never_buffer_whole_history(self) -> None:
        """A long deleted history must not inflate the live working set.

        The streaming entry points return lazy generators rather than
        materialized event lists, and the GC live set retains only the
        hashes of surviving versions regardless of deleted history length.
        """
        import inspect
        from types import GeneratorType

        from snapsnap import repo as repo_mod
        from snapsnap.log import iter_events, reconcile_and_iter

        self.assertTrue(inspect.isgeneratorfunction(iter_events))
        self.assertTrue(inspect.isgeneratorfunction(reconcile_and_iter))

        # Functional check on a deleted-heavy repo: the streamed GC live set
        # equals the surviving version's hashes only.
        work = Path(tempfile.mkdtemp(prefix="snapsnap-stream-"))
        try:
            repo = Repository.init(work / "repo")
            self.assertIsInstance(
                reconcile_and_iter(repo.paths.log_file), GeneratorType
            )
            keep_src = work / "keep"
            make_tree(keep_src, {"k": b"keep me"})
            repo.save(keep_src, name="keep")
            for i in range(5):
                gone = work / f"gone-{i}"
                make_tree(gone, {f"g{i}": f"gone-{i}".encode()})
                info = repo.save(gone, name=f"gone-{i}")
                repo.delete(info.version_id)
            live = repo_mod.Repository._live_hashes_from_events(
                reconcile_and_iter(repo.paths.log_file)
            )
            self.assertEqual(live, {e.hash for e in repo.list_files("keep")})
            repo.close()
        finally:
            import shutil

            shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
