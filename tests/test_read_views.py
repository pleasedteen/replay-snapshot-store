"""Read-view semantics: frozen manifests, delete visibility, GC protection.

These tests exercise the single-repository read view that funnels verify
and restore: the version set and file manifests are fixed together at open
time, the view is immune to later saves, deletes and index rebuilds, and a
read lease keeps every payload the view needs alive until it closes.
"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from snapsnap import Repository, VersionNotFoundError
from snapsnap.reads import read_active_read_leases
from tests.fixtures import make_tree, walk_files


class ReadViewTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.work = Path(self._tmp.name)
        self.repo_dir = self.work / "repo"
        self.repo = Repository.init(self.repo_dir)
        src1 = self.work / "s1"
        make_tree(src1, {"a.txt": b"alpha", "d/b": b"bravo", "shared": b"common"})
        self.v1 = self.repo.save(src1, name="r1").version_id
        src2 = self.work / "s2"
        make_tree(src2, {"c.txt": b"charlie", "shared": b"common"})
        self.v2 = self.repo.save(src2, name="r2").version_id

    def tearDown(self) -> None:
        self.repo.close()
        self._tmp.cleanup()

    def test_view_freezes_versions_and_manifests_at_open_time(self) -> None:
        with self.repo.read_view() as view:
            self.assertEqual(
                [v.version_id for v in view.list_versions()],
                [self.v1, self.v2],
            )
            manifest_before = view.list_files("r1")

            # Mutations after the view opened must not change the view.
            src3 = self.work / "s3"
            make_tree(src3, {"new.txt": b"later"})
            self.repo.save(src3, name="r3")
            self.repo.delete(self.v2)

            self.assertEqual(
                [v.version_id for v in view.list_versions()],
                [self.v1, self.v2],
            )
            self.assertEqual(view.list_files("r1"), manifest_before)
            # r2 was deleted after the snapshot; the view still reads it.
            self.assertTrue(view.verify().ok)
            self.assertEqual(
                [f.path for f in view.list_files("r2")],
                ["c.txt", "shared"],
            )

        # A freshly opened view reflects everything that happened meanwhile.
        with self.repo.read_view() as fresh:
            self.assertEqual(
                [v.version_id for v in fresh.list_versions()],
                [self.v1, "v0000000003"],
            )
            with self.assertRaises(VersionNotFoundError):
                fresh.list_files("r2")

    def test_deleted_version_remains_restorable_through_open_view(self) -> None:
        with self.repo.read_view("r1") as view:
            self.repo.delete(self.v1)
            # New reads see the deletion immediately...
            with self.assertRaises(VersionNotFoundError):
                self.repo.get_version("r1")
            with self.assertRaises(VersionNotFoundError):
                with self.repo.read_view("r1"):
                    pass
            # ...while the in-flight view restores the original bytes.
            target = self.work / "out-old"
            report = view.restore(target)
            self.assertTrue(
                report.ok, [f"{e.relpath}:{e.reason}" for e in report.errors]
            )
            self.assertEqual(
                walk_files(target),
                {"a.txt": b"alpha", "d/b": b"bravo", "shared": b"common"},
            )

        # GC with no live reader is now allowed to reclaim r1's payloads.
        gc = self.repo.gc()
        self.assertGreater(gc.removed_objects, 0)

    def test_open_view_protects_payloads_from_gc(self) -> None:
        with self.repo.read_view("r1") as view:
            # The lease lists exactly the hashes the view may read.
            lease_hashes = read_active_read_leases(self.repo.paths.reads)
            self.assertEqual(
                lease_hashes, {entry.hash for entry in view.list_files("r1")}
            )
            self.repo.delete(self.v1)
            gc = self.repo.gc()
            # Nothing r1 needs may be removed while the view is open.
            self.assertEqual(gc.removed_objects, 0)
            report = view.verify()
            self.assertTrue(report.ok, report.affected_paths())
            target = self.work / "out-protected"
            restore = view.restore(target)
            self.assertTrue(restore.ok)
            self.assertEqual(
                walk_files(target),
                {"a.txt": b"alpha", "d/b": b"bravo", "shared": b"common"},
            )

        # Once the view closes, the same GC reclaims the now-orphan payloads
        # (the shared payload stays because r2 still references it).
        after = self.repo.gc()
        self.assertEqual(after.removed_objects, 2)
        with self.repo.read_view("r2") as view:
            self.assertTrue(view.verify().ok)

    def test_leases_are_released_when_the_view_closes(self) -> None:
        self.assertEqual(read_active_read_leases(self.repo.paths.reads), set())
        view = self.repo.read_view()
        try:
            self.assertEqual(
                len(list(self.repo.paths.reads.glob("*.read"))), 1
            )
        finally:
            view.close()
        self.assertEqual(read_active_read_leases(self.repo.paths.reads), set())
        self.assertEqual(list(self.repo.paths.reads.glob("*.read")), [])
        # Closing twice is harmless.
        view.close()

    def test_verify_and_restore_use_one_fixed_view_with_path_reports(self) -> None:
        files = {f.path: f for f in self.repo.list_files(self.v1)}
        bad = self.repo.paths.object_path(files["d/b"].hash)
        bad.write_bytes(b"tampered")
        missing = self.repo.paths.object_path(files["a.txt"].hash)
        missing.unlink()

        report = self.repo.verify(self.v1)
        self.assertFalse(report.ok)
        reasons = {e.relpath: e.reason for e in report.errors}
        self.assertEqual(reasons["d/b"], "corrupt")
        self.assertEqual(reasons["a.txt"], "missing")
        affected = set(report.affected_paths())
        self.assertIn(f"{self.v1}:d/b", affected)
        self.assertIn(f"{self.v1}:a.txt", affected)

        target = self.work / "partial"
        restore = self.repo.restore(self.v1, target)
        self.assertFalse(restore.ok)
        self.assertEqual(restore.restored_files, 1)
        self.assertEqual((target / "shared").read_bytes(), b"common")
        self.assertFalse((target / "a.txt").exists())
        self.assertFalse((target / "d" / "b").exists())

    def test_empty_repository_opens_an_empty_view(self) -> None:
        empty = Repository.init(self.work / "empty-repo")
        try:
            with empty.read_view() as view:
                self.assertEqual(view.list_versions(), [])
                self.assertTrue(view.verify().ok)
            self.assertEqual(empty.verify().checked_versions, 0)
        finally:
            empty.close()


if __name__ == "__main__":
    unittest.main()
