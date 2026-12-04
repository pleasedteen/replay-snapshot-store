"""Core lifecycle tests: save, list, show, delete, verify, restore, dedup."""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path

from snapsnap import (
    Repository,
    RestoreTargetError,
    SnapshotError,
    VersionExistsError,
    VersionNotFoundError,
)
from tests.fixtures import make_tree, walk_files


class CoreLifecycleTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.work = Path(self._tmp.name)
        self.repo_dir = self.work / "repo"
        self.repo = Repository.init(self.repo_dir)

    def tearDown(self) -> None:
        self.repo.close()
        self._tmp.cleanup()

    def test_save_list_show_restore_roundtrip(self) -> None:
        src = self.work / "src"
        spec = {
            "a.txt": b"alpha",
            "nested/deep/b.txt": b"bravo-bytes",
            "empty.dat": b"",
            "nested/c.bin": b"\x00\x01\x02\xff binary",
        }
        original = make_tree(src, spec)
        info = self.repo.save(src, name="run-1")
        self.assertEqual(info.name, "run-1")
        self.assertEqual(info.file_count, 4)
        self.assertEqual(info.total_size, sum(map(len, original.values())))

        listed = self.repo.list_versions()
        self.assertEqual([v.version_id for v in listed], [info.version_id])
        paths = [f.path for f in self.repo.list_files("run-1")]
        self.assertEqual(paths, sorted(spec))

        target = self.work / "restored"
        report = self.repo.restore(info.version_id, target)
        self.assertTrue(report.ok)
        self.assertEqual(report.restored_files, 4)
        self.assertEqual(walk_files(target), original)

    def test_reopen_persists_versions(self) -> None:
        src = self.work / "src"
        make_tree(src, {"f": b"persist me"})
        vid = self.repo.save(src).version_id
        self.repo.close()

        reopened = Repository(self.repo_dir)
        try:
            self.assertEqual([v.version_id for v in reopened.list_versions()], [vid])
            report = reopened.verify()
            self.assertTrue(report.ok)
        finally:
            reopened.close()

    def test_duplicate_content_stored_once_across_versions(self) -> None:
        src1 = self.work / "s1"
        make_tree(src1, {"shared.txt": b"same bytes", "only1.txt": b"one"})
        src2 = self.work / "s2"
        make_tree(src2, {"shared.txt": b"same bytes", "only2.txt": b"two"})
        v1 = self.repo.save(src1, name="v1")
        v2 = self.repo.save(src2, name="v2")

        objects = [p for p in self.repo.paths.objects.rglob("*") if p.is_file()]
        # shared.txt appears in both versions but occupies one payload.
        self.assertEqual(len(objects), 3)

        self.repo.delete(v1.version_id)
        report = self.repo.gc()
        # only1.txt becomes unreferenced; shared.txt stays for v2.
        self.assertEqual(report.removed_objects, 1)
        self.assertTrue(self.repo.verify(v2.version_id).ok)

        target = self.work / "out"
        restore = self.repo.restore(v2.version_id, target)
        self.assertTrue(restore.ok)
        self.assertEqual(
            walk_files(target),
            {"shared.txt": b"same bytes", "only2.txt": b"two"},
        )

    def test_named_versions_and_duplicate_name_rejected(self) -> None:
        src = self.work / "src"
        make_tree(src, {"f": b"x"})
        self.repo.save(src, name="stable-name")
        with self.assertRaises(VersionExistsError):
            self.repo.save(src, name="stable-name")
        with self.assertRaises(SnapshotError):
            self.repo.save(src, name="../escape")

    def test_delete_unknown_and_restore_bad_target(self) -> None:
        with self.assertRaises(VersionNotFoundError):
            self.repo.delete("ghost")
        src = self.work / "src"
        make_tree(src, {"f": b"x"})
        vid = self.repo.save(src).version_id
        target_file = self.work / "afile"
        target_file.write_bytes(b"")
        with self.assertRaises(RestoreTargetError):
            self.repo.restore(vid, target_file)
        occupied = self.work / "occupied"
        occupied.mkdir()
        (occupied / "x").write_bytes(b"")
        with self.assertRaises(RestoreTargetError):
            self.repo.restore(vid, occupied)

    def test_symlinks_and_special_files_rejected(self) -> None:
        src = self.work / "src"
        src.mkdir()
        (src / "real").write_bytes(b"ok")
        os.symlink("real", src / "link")
        with self.assertRaises(SnapshotError):
            self.repo.save(src)

    def test_verify_reports_missing_and_corrupt_payloads_with_paths(self) -> None:
        src = self.work / "src"
        make_tree(src, {"good.txt": b"good", "bad.txt": b"corrupt-me", "x/lost": b"gone"})
        info = self.repo.save(src)
        files = {f.path: f for f in self.repo.list_files(info.version_id)}

        # Corrupt one payload in place, remove another entirely.
        bad = self.repo.paths.object_path(files["bad.txt"].hash)
        bad.write_bytes(b"tampered bytes do not hash")
        missing = self.repo.paths.object_path(files["x/lost"].hash)
        missing.unlink()

        report = self.repo.verify(info.version_id)
        self.assertFalse(report.ok)
        affected = set(report.affected_paths())
        self.assertIn(f"{info.version_id}:bad.txt", affected)
        self.assertIn(f"{info.version_id}:x/lost", affected)
        reasons = {e.relpath: e.reason for e in report.errors}
        self.assertEqual(reasons["bad.txt"], "corrupt")
        self.assertEqual(reasons["x/lost"], "missing")

        # Restore recovers every intact file and reports the broken ones.
        target = self.work / "partial"
        restore = self.repo.restore(info.version_id, target)
        self.assertFalse(restore.ok)
        self.assertEqual(restore.restored_files, 1)
        self.assertTrue((target / "good.txt").read_bytes() == b"good")
        self.assertFalse((target / "bad.txt").exists())
        self.assertFalse((target / "x" / "lost").exists())

    def test_corrupt_shared_payload_reports_every_affected_version(self) -> None:
        s1 = self.work / "s1"
        s2 = self.work / "s2"
        make_tree(s1, {"shared": b"common", "a": b"1"})
        make_tree(s2, {"shared": b"common", "b": b"2"})
        v1 = self.repo.save(s1).version_id
        v2 = self.repo.save(s2).version_id
        shared_hash = next(
            f.hash for f in self.repo.list_files(v1) if f.path == "shared"
        )
        self.repo.paths.object_path(shared_hash).write_bytes(b"xx")

        report = self.repo.verify()
        affected = {(e.version_id, e.relpath) for e in report.errors}
        self.assertEqual(
            affected,
            {(v1, "shared"), (v2, "shared")},
        )
        # The other files of each version remain restorable.
        for vid, rel in ((v1, "a"), (v2, "b")):
            out = self.work / f"out-{vid}"
            r = self.repo.restore(vid, out)
            self.assertEqual(r.restored_files, 1)
            self.assertTrue((out / rel).exists())


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
