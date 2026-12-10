"""Acceptance tests for the offline-machine constraints.

These mirror the deployment requirements directly:

* every process is capped at a 64 MiB address space (``RLIMIT_AS``);
* a single version may hold tens of thousands of ~600-byte entries whose
  relative paths contain extended (CJK) ideographs, and must still save,
  list and restore byte-for-byte within that cap;
* two independent single-process scripts open the *same* repository at once,
  each sealing one small version, and both observe identical results;
* a seal torn by a simulated power loss is never visible, previously sealed
  versions stay complete, and a deleted version never reappears.

Everything uses local fixtures only.  The heavy 32k-file case is scaled down
here for suite speed; the streaming design it exercises is size-independent
and the full-scale run lives under ``acceptance/``.
"""

from __future__ import annotations

import multiprocessing as mp
import os
import resource
import tempfile
import textwrap
import unittest
from pathlib import Path

from snapsnap import Repository
from snapsnap.log import MAGIC_V2, scan_status
from tests.fixtures import make_tree, walk_files

REPO_ROOT = Path(__file__).resolve().parents[1]
CAP_BYTES = 64 * 1024 * 1024
LARGE_FILES = 4000  # enough to blow a naive in-memory design under the cap


def _bootstrap(target: str, env: dict[str, str]) -> None:  # pragma: no cover
    os.environ.clear()
    os.environ.update(env)
    resource.setrlimit(resource.RLIMIT_AS, (CAP_BYTES, CAP_BYTES))
    try:
        module_name, func_name = target.split(":", 1)
        module = __import__(module_name, fromlist=[func_name])
        getattr(module, func_name)()
    except BaseException:
        import traceback

        traceback.print_exc()
        raise


def _large_save_worker() -> None:  # pragma: no cover - child process
    import sys

    sys.path.insert(0, os.environ["SNAP_CODE"])
    from snapsnap import Repository

    work = Path(os.environ["SNAP_WORK"])
    src = work / "big"
    for i in range(LARGE_FILES):
        target = src / f"目录{i % 20}" / f"龘䶮记录_{i:05d}.bin"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((f"载荷-{i}-" * 25).encode())
    repo = Repository(os.environ["SNAP_REPO"])
    try:
        info = repo.save(src, name="large")
        assert info.file_count == LARGE_FILES
        assert len(repo.list_files("large")) == LARGE_FILES
        out = work / "restored"
        report = repo.restore("large", out)
        assert report.ok and report.restored_files == LARGE_FILES
        assert walk_files(out) == walk_files(src)
    finally:
        repo.close()


def _small_save_worker() -> None:  # pragma: no cover - child process
    import sys

    sys.path.insert(0, os.environ["SNAP_CODE"])
    from snapsnap import Repository

    work = Path(os.environ["SNAP_WORK"])
    tag = os.environ["SNAP_TAG"]
    src = work / f"src-{tag}"
    make_tree(
        src,
        {
            f"{tag}-a.txt": (f"内容-{tag}" * 40).encode(),
            f"子目录/{tag}-b.bin": bytes(range(256)) * 8,
        },
    )
    repo = Repository(os.environ["SNAP_REPO"])
    try:
        info = repo.save(src, name=f"ver-{tag}")
        seen = sorted(v.name for v in repo.list_versions())
        assert info.file_count == 2
        # Both concurrent versions must be visible once both have sealed.
        assert seen == ["ver-alpha", "ver-bravo"], seen
    finally:
        repo.close()


class MemoryBoundedTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.work = Path(self._tmp.name)
        self.repo_dir = self.work / "repo"
        Repository.init(self.repo_dir).close()
        self.env = {
            "PATH": os.environ.get("PATH", ""),
            "SNAP_CODE": str(REPO_ROOT),
            "SNAP_REPO": str(self.repo_dir),
            "SNAP_WORK": str(self.work),
        }

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _spawn(self, target: str, name: str, **extra: str) -> mp.process.BaseProcess:
        env = dict(self.env)
        env.update(extra)
        proc = mp.get_context("fork").Process(
            target=_bootstrap, args=(target, env), name=name
        )
        proc.start()
        return proc

    def test_large_version_inside_64mib_address_space(self) -> None:
        proc = self._spawn(
            "tests.test_resource_limits:_large_save_worker", "large-save"
        )
        proc.join(180)
        self.assertEqual(proc.exitcode, 0, "capped large save failed")
        repo = Repository(self.repo_dir)
        try:
            self.assertTrue(repo.verify().ok)
            self.assertEqual(repo.get_version("large").file_count, LARGE_FILES)
        finally:
            repo.close()

    def test_two_capped_processes_seal_concurrently_and_reopen_agrees(self) -> None:
        procs = [
            self._spawn(
                "tests.test_resource_limits:_small_save_worker",
                f"save-{tag}",
                SNAP_TAG=tag,
            )
            for tag in ("alpha", "bravo")
        ]
        for proc in procs:
            proc.join(120)
            self.assertEqual(proc.exitcode, 0, f"{proc.name} failed")

        # A fresh, separately capped process must observe the identical state.
        observer = self._spawn(
            "tests.test_resource_limits:_observe_worker", "observer"
        )
        observer.join(120)
        self.assertEqual(observer.exitcode, 0)

        repo = Repository(self.repo_dir)
        try:
            names = sorted(v.name for v in repo.list_versions())
            self.assertEqual(names, ["ver-alpha", "ver-bravo"])
            self.assertEqual(sum(v.file_count for v in repo.list_versions()), 4)
            self.assertTrue(repo.verify().ok)
            self.assertTrue(scan_status(repo.paths.log_file)[1])
        finally:
            repo.close()

    def test_torn_seal_is_invisible_while_sealed_versions_stay_complete(self) -> None:
        repo = Repository(self.repo_dir)
        src = self.work / "sealed"
        make_tree(src, {"完整/一.bin": b"alpha" * 64, "二.txt": "βήτα".encode()})
        repo.save(src, name="sealed-1")
        repo.close()

        log = self.repo_dir / "log" / "append.log"
        base = log.read_bytes()
        base_size = len(base)

        # Seal a second version, capture its frame, then emulate power loss by
        # replacing it with truncated copies at several offsets.
        repo = Repository(self.repo_dir)
        big = self.work / "big"
        for i in range(1000):
            target = big / f"目录/尾封_{i:04d}.dat"
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(b"x" * 300)
        repo.save(big, name="torn-candidate")
        frame = log.read_bytes()[base_size:]
        self.assertEqual(frame[:4], MAGIC_V2)
        repo.close()

        for cut in (12, len(frame) // 2, len(frame) - 1):
            log.write_bytes(base + frame[:cut])
            good_end, clean, last_seq = scan_status(log)
            self.assertFalse(clean)
            self.assertEqual((good_end, last_seq), (base_size, 1))

            reopened = Repository(self.repo_dir)  # reconciles + guards watermark
            try:
                self.assertEqual(
                    [v.name for v in reopened.list_versions()], ["sealed-1"]
                )
                out = self.work / f"out-{cut}"
                report = reopened.restore("sealed-1", out)
                self.assertTrue(report.ok)
                self.assertEqual(walk_files(out), walk_files(src))
                # Sequencing continues cleanly after the discarded tail.
                nxt = reopened.save(src, name="after-recovery")
                self.assertEqual(nxt.version_id, "v0000000002")
            finally:
                reopened.close()

    def test_deleted_version_never_returns_after_reopen_and_rebuild(self) -> None:
        repo = Repository(self.repo_dir)
        src = self.work / "src"
        make_tree(src, {"f": b"doomed payload"})
        repo.save(src, name="doomed")
        repo.delete("doomed")
        repo.gc()
        repo.rebuild_index()
        repo.close()

        repo = Repository(self.repo_dir)
        try:
            self.assertEqual(repo.list_versions(), [])
            from snapsnap import VersionNotFoundError

            with self.assertRaises(VersionNotFoundError):
                repo.get_version("doomed")
            self.assertTrue(repo.verify().ok)
        finally:
            repo.close()


def _observe_worker() -> None:  # pragma: no cover - child process
    import json
    import sys

    sys.path.insert(0, os.environ["SNAP_CODE"])
    from snapsnap import Repository

    repo = Repository(os.environ["SNAP_REPO"])
    try:
        versions = repo.list_versions()
        payload = {
            "names": sorted(v.name for v in versions),
            "files": sum(v.file_count for v in versions),
            "verify_ok": repo.verify().ok,
        }
        assert payload["names"] == ["ver-alpha", "ver-bravo"]
        assert payload["files"] == 4 and payload["verify_ok"]
        print(json.dumps(payload, ensure_ascii=False))
    finally:
        repo.close()


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
