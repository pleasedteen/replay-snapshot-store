"""Garbage collection edge cases: stale pins, tmp sweep, empty repository."""

from __future__ import annotations

import os
import tempfile
import time
import unittest
from pathlib import Path

from snapsnap import Repository
from snapsnap.pins import Pin, read_active_pins
from tests.fixtures import make_tree


class GCEdgeCaseTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.work = Path(self._tmp.name)
        self.repo = Repository.init(self.work / "repo")

    def tearDown(self) -> None:
        self.repo.close()
        self._tmp.cleanup()

    def test_gc_on_empty_repository_is_a_noop(self) -> None:
        report = self.repo.gc()
        self.assertEqual(report.removed_objects, 0)
        self.assertEqual(report.freed_bytes, 0)
        self.assertEqual(self.repo.list_versions(), [])
        self.assertTrue(self.repo.verify().ok)

    def test_stale_pin_is_reaped_while_live_pin_protects_hashes(self) -> None:
        digest = "a" * 64
        # A pin whose owner is gone: simply write the file without locking.
        stale = self.repo.paths.pins / "dead-pin.pin"
        stale.write_text(digest + "\n")
        self.assertEqual(read_active_pins(self.repo.paths.pins), set())
        self.assertFalse(stale.exists())

        # A live shared-locked pin is honored.
        with Pin(self.repo.paths.pins, "live-pin") as pin:
            pin.add(digest)
            self.assertEqual(read_active_pins(self.repo.paths.pins), {digest})
            self.repo.gc()  # must not complain while a live pin exists
        self.assertEqual(read_active_pins(self.repo.paths.pins), set())

    def test_gc_sweeps_orphan_tmp_files_after_grace_period(self) -> None:
        orphan = self.repo.paths.tmp / "obj-deadbeef-1-1-ab"
        orphan.write_bytes(b"leftover from a crashed backup")
        old = time.time() - 10
        os.utime(orphan, (old, old))
        os.environ["SNAPSNAP_TMP_GRACE_SECONDS"] = "5"
        try:
            report = self.repo.gc()
        finally:
            os.environ.pop("SNAPSNAP_TMP_GRACE_SECONDS")
        self.assertEqual(report.swept_tmp_files, 1)
        self.assertFalse(orphan.exists())

        # Fresh tmp files are left alone.
        fresh = self.repo.paths.tmp / "obj-fresh"
        fresh.write_bytes(b"recent")
        os.environ["SNAPSNAP_TMP_GRACE_SECONDS"] = "3600"
        try:
            self.assertEqual(self.repo.gc().swept_tmp_files, 0)
        finally:
            os.environ.pop("SNAPSNAP_TMP_GRACE_SECONDS")
        self.assertTrue(fresh.exists())

    def test_repeated_gc_is_stable_and_keeps_live_payloads(self) -> None:
        src = self.work / "src"
        make_tree(src, {"a": b"aaa", "d/b": b"bbb", "c": b"aaa"})  # dedup a/c
        info = self.repo.save(src).version_id
        objects = {p for p in self.repo.paths.objects.rglob("*") if p.is_file()}
        self.assertEqual(len(objects), 2)
        first = self.repo.gc()
        second = self.repo.gc()
        self.assertEqual(first.removed_objects, 0)
        self.assertEqual(second.removed_objects, 0)
        self.assertTrue(self.repo.verify(info).ok)
        self.repo.delete(info)
        third = self.repo.gc()
        self.assertEqual(third.removed_objects, 2)
        # Bucket directories are pruned once empty.
        buckets = [p for p in self.repo.paths.objects.iterdir()] if \
            self.repo.paths.objects.exists() else []
        self.assertEqual(buckets, [])
        self.assertEqual(self.repo.gc().removed_objects, 0)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
