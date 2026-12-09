"""Acceptance tests for the compacting ``rebuild`` command.

The scenario mirrors the maintenance incident in the task statement:

* 16 retained versions, 128 files each;
* every version shares the same set of 128 relative paths, each exactly
  200 characters long;
* all distinct payloads together are under 1 KiB;
* 32 further versions of the same shape were deleted.

The modified rebuild must fold the repeated manifests and the deleted
history out of the authoritative log, reclaim the space, keep the whole
repository at or below 384 KiB of regular-file length, and -- even with
the query index destroyed -- restore every file's original path and
bytes through the original ``v<seq>`` version id.  Online saves/deletes
and ``kill -9`` + retry are covered as well.
"""

from __future__ import annotations

import json
import multiprocessing as mp
import os
import shutil
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from snapsnap import Repository  # noqa: E402
from snapsnap.log import scan_log  # noqa: E402
from tests.fixtures import walk_files  # noqa: E402

N_FILES = 128
PATH_LEN = 200
N_LIVE = 16
N_DELETED = 32
SIZE_LIMIT = 384 * 1024
CLI = REPO_ROOT / "snapsnap_cli.py"


def shared_paths() -> list[str]:
    paths: list[str] = []
    for i in range(N_FILES):
        prefix = f"firmware/batch-2026/replay-group-{i:04d}/"
        suffix = f"/manifest-file-{i:04d}.bin"
        middle = "x" * (PATH_LEN - len(prefix) - len(suffix))
        path = prefix + middle + suffix
        assert len(path) == PATH_LEN
        paths.append(path)
    return paths


PATHS = shared_paths()


def payload_byte(path_index: int, version: int, changed: int) -> int:
    return (path_index * 7 + (version * 3 if path_index == changed else 0)) & 0xFF


def build_old_repo(work: Path) -> tuple[Path, dict[str, Path]]:
    """Create the pre-maintenance repository and return (repo, vid->src)."""
    repo_dir = work / "repo"
    src_root = work / "srcs"
    src_root.mkdir(parents=True, exist_ok=True)
    repo = Repository.init(repo_dir)
    expected: dict[str, Path] = {}
    for version in range(N_LIVE + N_DELETED):
        src = src_root / f"v{version:03d}"
        src.mkdir(parents=True, exist_ok=True)
        changed = version % N_FILES
        for i, relpath in enumerate(PATHS):
            data = bytes([payload_byte(i, version, changed)])
            target = src / relpath
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
        info = repo.save(src, name=f"run-{version:02d}")
        if version < N_LIVE:
            expected[info.version_id] = src
    for version in range(N_LIVE, N_LIVE + N_DELETED):
        repo.delete(f"v{version + 1:010d}")
    repo.close()
    return repo_dir, expected


def regular_bytes(root: Path) -> int:
    return sum(p.stat().st_size for p in root.rglob("*") if p.is_file())


def _long_tree(directory: Path, tag: int, salt: int) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    for i, relpath in enumerate(PATHS):
        target = directory / relpath
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(bytes([(i + tag + salt) & 0xFF]))


def _save_worker(repo_dir: str, work_dir: str, tag: str, count: int) -> None:  # pragma: no cover
    repo = Repository(repo_dir)
    try:
        for i in range(count):
            _long_tree(Path(work_dir) / f"{tag}-{i}", i, hash(tag) & 0xFF)
            info = repo.save(Path(work_dir) / f"{tag}-{i}", name=f"{tag}-{i}")
            assert info.file_count == N_FILES
    finally:
        repo.close()


def _churn_worker(repo_dir: str, work_dir: str, count: int) -> None:  # pragma: no cover
    repo = Repository(repo_dir)
    try:
        for i in range(count):
            src = Path(work_dir) / f"churn-{i}"
            _long_tree(src, i, 7)
            info = repo.save(src, name=f"churn-{i}")
            repo.delete(info.version_id)
    finally:
        repo.close()


class CompactionScenarioTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls._template_tmp = tempfile.TemporaryDirectory(prefix="snapsnap-compact-template-")
        cls.template_work = Path(cls._template_tmp.name)
        cls.template_repo, cls.expected = build_old_repo(cls.template_work)

    @classmethod
    def tearDownClass(cls) -> None:
        cls._template_tmp.cleanup()

    def setUp(self) -> None:
        self._case_tmp = tempfile.TemporaryDirectory(prefix="snapsnap-compact-case-")
        self.case = Path(self._case_tmp.name)
        self.repo_dir = self.case / "repo"
        shutil.copytree(self.template_repo, self.repo_dir)

    def tearDown(self) -> None:
        self._case_tmp.cleanup()

    # ------------------------------------------------------------- core bound

    def test_compact_rebuild_meets_384kiB_and_restores_every_version(self) -> None:
        repo = Repository(self.repo_dir)
        try:
            generation = repo.rebuild_index()
            self.assertIsInstance(generation, int)
            self.assertEqual(
                sorted(v.version_id for v in repo.list_versions()),
                sorted(self.expected),
            )
            report = repo.verify()
            self.assertTrue(report.ok, report.affected_paths()[:5])
            for version_id, src in self.expected.items():
                target = self.case / "restored" / version_id
                restore = repo.restore(version_id, target)
                self.assertTrue(restore.ok, [e.reason for e in restore.errors][:3])
                self.assertEqual(walk_files(target), walk_files(src))
        finally:
            repo.close()

        total = regular_bytes(self.repo_dir)
        self.assertLessEqual(
            total, SIZE_LIMIT,
            f"repository regular-file length {total} > {SIZE_LIMIT}",
        )

        scan = scan_log(self.repo_dir / "log" / "append.log")
        self.assertTrue(scan.clean)
        self.assertEqual(len(scan.events), 1)
        self.assertEqual(scan.events[0]["type"], "compact_snapshot")
        # 48 commit frames (16 live + 32 deleted) followed by 32 delete
        # frames -> the folded snapshot carries the original high-water seq.
        self.assertEqual(scan.events[0]["seq"], N_LIVE + 2 * N_DELETED)
        dbs = list((self.repo_dir / "index").glob("index-*.sqlite"))
        self.assertEqual(len(dbs), 1)

    def test_repeated_compaction_is_stable_and_stays_small(self) -> None:
        repo = Repository(self.repo_dir)
        try:
            for _ in range(3):
                repo.rebuild_index()
                self.assertEqual(len(repo.list_versions()), N_LIVE)
                self.assertTrue(repo.verify().ok)
            for version_id, src in list(self.expected.items())[:4]:
                target = self.case / "repeat" / version_id
                report = repo.restore(version_id, target)
                self.assertTrue(report.ok)
                self.assertEqual(walk_files(target), walk_files(src))
        finally:
            repo.close()
        self.assertLessEqual(regular_bytes(self.repo_dir), SIZE_LIMIT)
        self.assertEqual(
            len(list((self.repo_dir / "index").glob("index-*.sqlite"))), 1
        )

    # ------------------------------------------------------- index loss

    def test_index_loss_recovery_through_cli_by_original_id(self) -> None:
        env = {"PATH": os.environ.get("PATH", "")}
        proc = subprocess.run(
            [sys.executable, "-I", str(CLI), "rebuild", str(self.repo_dir), "--json"],
            cwd=str(REPO_ROOT), capture_output=True, text=True, env=env, timeout=120,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        payload = json.loads(proc.stdout)
        self.assertTrue(payload["compacted"])
        self.assertLessEqual(regular_bytes(self.repo_dir), SIZE_LIMIT)

        # Destroy the query index completely; the compact log is enough.
        shutil.rmtree(self.repo_dir / "index")
        for version_id, src in self.expected.items():
            target = self.case / "cli-restore" / version_id
            proc = subprocess.run(
                [sys.executable, "-I", str(CLI), "restore",
                 str(self.repo_dir), version_id, str(target), "--json"],
                cwd=str(REPO_ROOT), capture_output=True, text=True, env=env, timeout=120,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            report = json.loads(proc.stdout)
            self.assertTrue(report["ok"], report)
            self.assertEqual(walk_files(target), walk_files(src))

    # ------------------------------------------------------------- kill/retry

    def test_killed_compact_then_retry_preserves_acknowledged_versions(self) -> None:
        env = dict(os.environ)
        env["SNAPSNAP_REBUILD_DELAY"] = "after_build:30"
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
            env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        deadline = time.time() + 30
        killed = False
        while time.time() < deadline:
            if proc.poll() is not None:
                break
            candidates = list((self.repo_dir / "index").glob("index-*.sqlite"))
            if len(candidates) >= 2:
                time.sleep(0.2)
                proc.kill()
                proc.wait(timeout=10)
                killed = True
                break
            time.sleep(0.05)
        self.assertTrue(killed, "compaction subprocess did not reach build phase")
        proc.communicate(timeout=5)
        self.assertEqual(proc.returncode, -9)

        survivor = Repository(self.repo_dir)
        try:
            self.assertEqual(
                sorted(v.version_id for v in survivor.list_versions()),
                sorted(self.expected),
            )
            self.assertTrue(survivor.verify().ok)
            for version_id, src in list(self.expected.items())[:4]:
                target = self.case / "kill-survivor" / version_id
                report = survivor.restore(version_id, target)
                self.assertTrue(report.ok, [e.reason for e in report.errors])
                self.assertEqual(walk_files(target), walk_files(src))

            generation = survivor.rebuild_index()
            self.assertIsInstance(generation, int)
            self.assertEqual(len(survivor.list_versions()), N_LIVE)
            self.assertTrue(survivor.verify().ok)
        finally:
            survivor.close()

        self.assertLessEqual(regular_bytes(self.repo_dir), SIZE_LIMIT)
        self.assertEqual(
            len(list((self.repo_dir / "index").glob("index-*.sqlite"))), 1
        )
        self.assertEqual(
            [p.name for p in (self.repo_dir / "log").glob(".append.log.compact-*")],
            [],
        )

        # Retry result must survive total index loss as well.
        shutil.rmtree(self.repo_dir / "index")
        reopened = Repository(self.repo_dir)
        try:
            for version_id, src in self.expected.items():
                target = self.case / "kill-reopen" / version_id
                report = reopened.restore(version_id, target)
                self.assertTrue(report.ok, [e.reason for e in report.errors][:3])
                self.assertEqual(walk_files(target), walk_files(src))
        finally:
            reopened.close()

    # ----------------------------------------------------------- concurrency

    def test_saves_and_deletes_continue_during_compaction(self) -> None:
        ctx = mp.get_context("fork")
        procs = [
            ctx.Process(
                target=_save_worker,
                args=(str(self.repo_dir), str(self.case / "work"), "alpha", 4),
                name="compact-save-alpha",
            ),
            ctx.Process(
                target=_save_worker,
                args=(str(self.repo_dir), str(self.case / "work"), "beta", 4),
                name="compact-save-beta",
            ),
            ctx.Process(
                target=_churn_worker,
                args=(str(self.repo_dir), str(self.case / "work"), 6),
                name="compact-churn",
            ),
        ]
        for proc in procs:
            proc.start()

        compactor = Repository(self.repo_dir)
        rounds = 0
        try:
            deadline = time.time() + 6.0
            while time.time() < deadline:
                compactor.rebuild_index()
                rounds += 1
            self.assertGreaterEqual(rounds, 2)
        finally:
            compactor.close()

        for proc in procs:
            proc.join(120)
            self.assertEqual(proc.exitcode, 0, f"{proc.name} failed: {proc.exitcode}")

        repo = Repository(self.repo_dir)
        try:
            names = {v.name for v in repo.list_versions()}
            for i in range(N_LIVE):
                self.assertIn(f"run-{i:02d}", names)
            for tag in ("alpha", "beta"):
                for i in range(4):
                    self.assertIn(f"{tag}-{i}", names)
            self.assertTrue(repo.verify().ok)
            for version_id, src in self.expected.items():
                target = self.case / "concurrent" / version_id
                report = repo.restore(version_id, target)
                self.assertTrue(
                    report.ok, [f"{e.version_id}:{e.relpath}:{e.reason}" for e in report.errors][:5]
                )
                self.assertEqual(walk_files(target), walk_files(src))
            repo.rebuild_index()
        finally:
            repo.close()

        self.assertLessEqual(regular_bytes(self.repo_dir), SIZE_LIMIT)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
