"""The rebuild write-pause must be linear in pending changes, not total data.

We build a repository with many committed versions, then measure two rebuild
rounds with a delay injected after the bulk build while a fixed small number
of tail events are produced.  The paused phase replays only those tail
events, so its duration must stay close to a rebuild with *zero* pending
events (a constant factor of the small tail is allowed; a pause that scans
all historical records would scale with the total version count).
"""

from __future__ import annotations

import os
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path

from snapsnap import Repository
from snapsnap.index import current_db_path
from tests.fixtures import make_tree

VERSIONS = 300
TAIL_EVENTS = 10


class RebuildLinearityTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.work = Path(self._tmp.name)
        self.repo_dir = self.work / "repo"
        self.repo = Repository.init(self.repo_dir)
        for i in range(VERSIONS):
            src = self.work / f"src-{i}"
            make_tree(
                src,
                {
                    "f": f"version-{i}".encode() * 8,
                    "shared": b"identical in every version",
                },
            )
            self.repo.save(src, name=f"base-v{i}")
        self.assertEqual(len(self.repo.list_versions()), VERSIONS)

    def tearDown(self) -> None:
        self.repo.close()
        self._tmp.cleanup()

    def test_paused_phase_cost_is_independent_of_total_history(self) -> None:
        # Baseline: rebuild with no concurrent changes, pause replays 0
        # events beyond the bulk build.
        t0 = time.perf_counter()
        self.repo.rebuild_index()
        baseline = time.perf_counter() - t0

        # Measured run: produce TAIL_EVENTS commits while the rebuild is
        # paused inside its bulk-build delay, then measure total time.
        os.environ["SNAPSNAP_REBUILD_DELAY"] = "after_build:1.5"
        try:
            import multiprocessing as mp

            ctx = mp.get_context("fork")
            parent_env = dict(os.environ)

            def produce_tail() -> None:  # pragma: no cover - child
                os.environ.clear()
                os.environ.update(parent_env)
                os.environ.pop("SNAPSNAP_REBUILD_DELAY", None)
                repo = Repository(str(self.repo_dir))
                try:
                    time.sleep(0.4)  # wait until rebuild is inside the delay
                    for i in range(TAIL_EVENTS):
                        src = self.work / f"tail-src-{i}"
                        make_tree(src, {"tail": f"tail-{i}".encode()})
                        repo.save(src, name=f"tail-v{i}")
                finally:
                    repo.close()

            child = ctx.Process(target=produce_tail, name="tail-producer")
            child.start()
            t0 = time.perf_counter()
            gen = self.repo.rebuild_index()
            measured = time.perf_counter() - t0
            child.join(60)
            self.assertEqual(child.exitcode, 0)
        finally:
            os.environ.pop("SNAPSNAP_REBUILD_DELAY", None)

        # All tail events are reflected immediately after the swap.
        names = {v.name for v in self.repo.list_versions()}
        self.assertEqual(len(names), VERSIONS + TAIL_EVENTS)
        self.assertTrue({f"tail-v{i}" for i in range(TAIL_EVENTS)} <= names)
        conn = sqlite3.connect(current_db_path(self.repo.paths))
        try:
            seq = conn.execute("SELECT last_seq FROM meta").fetchone()[0]
        finally:
            conn.close()
        self.assertEqual(seq, VERSIONS + TAIL_EVENTS)

        # The extra tail must add at most a modest linear increment.  The
        # whole historical rebuild (300 versions) sets the scale; ten tail
        # events costing more than half of that would indicate full-history
        # scanning during the paused phase.
        self.assertLess(
            measured,
            baseline * 1.5 + 2.0,  # delay itself (~1.5s) is fixed overhead
            f"measured={measured:.3f}s baseline={baseline:.3f}s",
        )
        self.assertIsInstance(gen, int)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
