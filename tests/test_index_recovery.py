"""Regression tests for index-loss recovery and bounded memory use.

These target the two failure modes reported for old-format repositories:

* the payloads and the append-only log survive but the SQLite index is gone,
  so already-open handles and newly started jobs must transparently rebuild
  it (and keep working concurrently) instead of hanging on the commit lock;
* a ~100 MiB legacy history must be handled by every process in a 64 MiB
  virtual address space, including save/delete/restore/gc/rebuild.
"""

from __future__ import annotations

import multiprocessing as mp
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

from snapsnap import Repository
from tests.fixtures import make_tree, walk_files

REPO_ROOT = Path(__file__).resolve().parents[1]
MEMORY_LIMIT = 64 * 1024 * 1024


class IndexLossRecoveryTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.work = Path(self._tmp.name)
        self.repo_dir = self.work / "repo"
        self.repo = Repository.init(self.repo_dir)

    def tearDown(self) -> None:
        self.repo.close()
        self._tmp.cleanup()

    def _wipe_index(self) -> None:
        for path in self.repo.paths.index_dir.glob("*"):
            path.unlink()

    def test_open_handle_recovers_after_index_loss_without_deadlock(self) -> None:
        src = self.work / "src"
        make_tree(src, {"a": b"alpha", "n/b": b"bravo"})
        self.repo.save(src, name="before")
        # The index disappears while the existing handle still caches a
        # connection to the (now unlinked) database file.
        self._wipe_index()

        # This used to block forever: _catch_up held the commit lock and then
        # called rebuild_index(), which flock()s the same file again.
        self.assertEqual([v.name for v in self.repo.list_versions()], ["before"])
        self.repo.save(src, name="after")
        self.assertEqual(
            sorted(v.name for v in self.repo.list_versions()),
            ["after", "before"],
        )
        self.assertTrue(self.repo.verify().ok)
        out = self.work / "out"
        self.assertTrue(self.repo.restore("before", out).ok)
        self.assertEqual(walk_files(out), {"a": b"alpha", "n/b": b"bravo"})

    def test_index_loss_in_one_process_does_not_stall_others(self) -> None:
        src = self.work / "src"
        make_tree(src, {"shared": b"same", "x": b"x"})
        self.repo.save(src, name="base")
        self._wipe_index()

        ctx = mp.get_context("fork")
        # One worker keeps using the *already open* legacy handle; two more
        # start fresh.  Every one of them must recover independently.
        _HOLDER["repo"] = self.repo
        _HOLDER["src"] = str(src)
        holder = ctx.Process(target=_forked_list_until_done)
        holder.start()
        procs = [holder]
        for tag in ("fresh-a", "fresh-b"):
            proc = ctx.Process(
                target=_forked_save_delete_loop,
                args=(str(self.repo_dir), str(src), tag),
            )
            proc.start()
            procs.append(proc)
        for proc in procs:
            proc.join(60)
            if proc.is_alive():
                proc.kill()
                proc.join()
        for proc in procs:
            self.assertEqual(proc.exitcode, 0, f"{proc.name} hung or failed")

        reopened = Repository(self.repo_dir)
        try:
            names = {v.name for v in reopened.list_versions()}
            self.assertIn("base", names)
            self.assertTrue(reopened.verify().ok)
        finally:
            reopened.close()

    def test_concurrent_save_and_delete_after_recovery(self) -> None:
        src = self.work / "src"
        make_tree(src, {"f": b"payload"})
        self._wipe_index()

        ctx = mp.get_context("fork")
        procs = [
            ctx.Process(
                target=_forked_save_delete_loop,
                args=(str(self.repo_dir), str(src), tag),
            )
            for tag in ("p1", "p2", "p3")
        ]
        for proc in procs:
            proc.start()
        for proc in procs:
            proc.join(60)
            if proc.is_alive():
                proc.kill()
                proc.join()
        for proc in procs:
            self.assertEqual(proc.exitcode, 0)

        reopened = Repository(self.repo_dir)
        try:
            self.assertTrue(reopened.verify().ok)
            for version in reopened.list_versions():
                out = self.work / f"restore-{version.name}"
                self.assertTrue(reopened.restore(version.name, out).ok)
        finally:
            reopened.close()


# Shared via fork: the worker must observe the same open handle instance.
_HOLDER: dict[str, object] = {}


def _forked_list_until_done() -> None:  # pragma: no cover - child
    repo = _HOLDER["repo"]
    for _ in range(20):
        assert len(repo.list_versions()) >= 1
    repo.save(Path(_HOLDER["src"]), name="from-old-handle")
    assert any(v.name == "from-old-handle" for v in repo.list_versions())


def _forked_save_delete_loop(repo_dir: str, src: str, tag: str) -> None:  # pragma: no cover
    repo = Repository(repo_dir)
    try:
        for i in range(5):
            name = f"{tag}-{i}"
            repo.save(src, name=name)
            if i % 2:
                repo.delete(name)
            repo.list_versions()
    finally:
        repo.close()


class MemoryBudgetTest(unittest.TestCase):
    """Exercise an approximately 100 MiB legacy history under a 64 MiB cap."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.work = Path(self._tmp.name)
        self.repo_dir = self.work / "repo"
        self._build_legacy_repo(self.repo_dir)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    @staticmethod
    def _build_legacy_repo(root: Path) -> None:
        """A repository whose log is ~100 MiB, most versions deleted.

        Every surviving version has 256 files; deleted versions are far more
        numerous, which is what made a list/dict based replay explode.
        """
        import hashlib

        from snapsnap.log import append_event

        repo = Repository.init(root)
        repo.close()
        for path in (root / "index").glob("*"):
            path.unlink()
        # Keep the generated log in a compact form: commit events dominate.
        log = root / "log" / "append.log"
        objects = root / "objects"
        seq = 0
        target = 100 * 1024 * 1024
        bucket = 0
        while log.stat().st_size < target:
            seq += 1
            keep = bucket % 100 == 0
            files = []
            for i in range(256):
                content = f"payload-{bucket}-{i}".encode() * 3
                digest = hashlib.sha256(content).hexdigest()
                files.append(
                    {
                        "path": f"d/c{bucket % 97:02d}/f{i:03d}.bin",
                        "hash": digest,
                        "size": len(content),
                    }
                )
                if keep:
                    obj = objects / digest[:2] / digest[2:]
                    if not obj.exists():
                        obj.parent.mkdir(parents=True, exist_ok=True)
                        obj.write_bytes(content)
            append_event(
                log,
                {
                    "seq": seq,
                    "type": "commit",
                    "version_id": f"v{seq:010d}",
                    "name": f"old-v{seq}",
                    "created_at": 1700000000.0 + seq,
                    "files": files,
                },
            )
            if not keep:
                seq += 1
                append_event(
                    log,
                    {
                        "seq": seq,
                        "type": "delete",
                        "version_id": f"v{seq - 1:010d}",
                        "deleted_at": 1700000000.0 + seq,
                    },
                )
            bucket += 1

    def _run_limited(self, script: str) -> subprocess.CompletedProcess:
        """Run *script* in a child with a 64 MiB virtual address space."""
        return subprocess.run(
            [sys.executable, "-I", "-c", _limit_wrapper(script)],
            capture_output=True,
            text=True,
            timeout=300,
            env={"PATH": os.environ.get("PATH", "")},
        )

    def test_lifecycle_fits_in_64mib(self) -> None:
        script = textwrap.dedent(
            f"""
            import sys
            from pathlib import Path
            sys.path.insert(0, {str(REPO_ROOT)!r})
            from snapsnap import Repository

            repo = Repository({str(self.repo_dir)!r})
            versions = repo.list_versions()
            assert len(versions) >= 1, versions
            assert repo.verify().ok
            name = versions[-1].name
            out = Path({str(self.work)!r}) / "restored"
            report = repo.restore(name, out)
            assert report.ok and report.restored_files == 256, report
            assert len(list(out.rglob("*.bin"))) == 256
            # Save and delete a new version on top of the legacy history.
            src = Path({str(self.work)!r}) / "newsrc"
            src.mkdir()
            (src / "new.bin").write_bytes(b"new payload")
            repo.save(src, name="post-recovery")
            repo.delete(name)
            assert repo.verify().ok
            repo.gc()
            repo.rebuild_index()
            assert repo.verify().ok
            repo.close()
            """
        )
        proc = self._run_limited(script)
        self.assertEqual(
            proc.returncode,
            0,
            f"stdout={proc.stdout}\nstderr={proc.stderr}",
        )


def _limit_wrapper(script: str) -> str:
    """Prelude that applies RLIMIT_AS (Linux) before importing snapsnap."""
    return (
        "import resource\n"
        f"resource.setrlimit(resource.RLIMIT_AS, ({MEMORY_LIMIT}, {MEMORY_LIMIT}))\n"
        + script
    )


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
