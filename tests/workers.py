"""Child-process worker functions for concurrency tests.

Each worker reads its parameters from environment variables so that the
same function is trivially picklable across fork/spawn boundaries and fails
loudly (non-zero exit + traceback) on any assertion error.
"""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from snapsnap import Repository  # noqa: E402
from tests.fixtures import make_tree  # noqa: E402


def _env(name: str) -> str:
    value = os.environ.get(name)
    if value is None:  # pragma: no cover - test wiring error
        raise RuntimeError(f"missing env {name}")
    return value


def save_worker() -> None:
    """Save N versions; payloads are deterministic per (worker, iteration)."""
    repo_dir = _env("SNAP_REPO")
    work = Path(_env("SNAP_WORK"))
    iterations = int(_env("SNAP_ITERS"))
    tag = _env("SNAP_TAG")
    repo = Repository(repo_dir)
    try:
        for i in range(iterations):
            src = work / f"{tag}-src-{i}"
            # Shared content across workers/iterations exercises dedup too.
            make_tree(
                src,
                {
                    f"file-{i % 5}.bin": f"{tag}-{i % 7}".encode() * 64,
                    "common.log": b"shared payload across all saves",
                    "nested/meta.txt": f"{tag}:{i}".encode(),
                },
            )
            info = repo.save(src, name=f"{tag}-v{i}")
            assert info.file_count == 3
    finally:
        repo.close()


def delete_worker() -> None:
    """Save versions under its own tag and delete them as they appear."""
    repo_dir = _env("SNAP_REPO")
    tag = _env("SNAP_TAG")
    work = Path(_env("SNAP_WORK"))
    expected = int(_env("SNAP_EXPECT"))
    deadline = time.time() + float(_env("SNAP_DEADLINE_S"))
    deleted: set[str] = set()
    created: set[str] = set()
    repo = Repository(repo_dir)
    try:
        i = 0
        while time.time() < deadline:
            if i < expected:
                src = work / f"{tag}-del-src-{i}"
                make_tree(
                    src,
                    {
                        f"file-{i % 5}.bin": f"{tag}-{i % 7}".encode() * 64,
                        "common.log": b"shared payload across all saves",
                        "nested/meta.txt": f"{tag}:{i}".encode(),
                    },
                )
                info = repo.save(src, name=f"{tag}-v{i}")
                created.add(info.version_id)
                i += 1
            for version in repo.list_versions():
                if version.name and version.name.startswith(tag) and \
                        version.version_id not in deleted:
                    repo.delete(version.version_id)
                    deleted.add(version.version_id)
            if len(deleted) >= expected:
                return
            time.sleep(0.01)
        raise AssertionError(f"delete_worker only removed {len(deleted)}/{expected}")
    finally:
        repo.close()


def gc_worker() -> None:
    """Run GC repeatedly until the deadline; it must never break versions."""
    repo_dir = _env("SNAP_REPO")
    deadline = time.time() + float(_env("SNAP_DEADLINE_S"))
    repo = Repository(repo_dir)
    try:
        while time.time() < deadline:
            repo.gc()
            time.sleep(0.01)
    finally:
        repo.close()


def rebuild_worker() -> None:
    """Rebuild the index repeatedly until the deadline."""
    repo_dir = _env("SNAP_REPO")
    deadline = time.time() + float(_env("SNAP_DEADLINE_S"))
    rounds = 0
    repo = Repository(repo_dir)
    try:
        while time.time() < deadline:
            repo.rebuild_index()
            rounds += 1
        assert rounds >= 1, "rebuild worker performed no rebuild"
    finally:
        repo.close()


def long_save_worker() -> None:
    """A backup that holds an active pin while other processes run GC."""
    repo_dir = _env("SNAP_REPO")
    work = Path(_env("SNAP_WORK"))
    hold = float(_env("SNAP_HOLD_S"))
    src = work / "long-src"
    make_tree(src, {"held.bin": b"payload protected by pin" * 128})
    repo = Repository(repo_dir)
    try:
        # Drive the same pin lifecycle save() uses, but widen the window by
        # pinning first and sleeping before the commit step.
        from snapsnap.pins import transaction_pin
        from snapsnap import objects as objects_mod

        with transaction_pin(repo.paths.pins) as pin:
            digest = objects_mod.hash_file(src / "held.bin")
            pin.add(digest)
            objects_mod.materialize(
                repo.paths.tmp, repo.paths.objects, digest, src / "held.bin"
            )
            time.sleep(hold)  # GC runs concurrently here.
        # After pin release, perform a normal save as well.
        repo.save(src, name="long-save")
    finally:
        repo.close()


def verify_worker() -> None:
    repo_dir = _env("SNAP_REPO")
    deadline = time.time() + float(_env("SNAP_DEADLINE_S"))
    repo = Repository(repo_dir)
    try:
        while time.time() < deadline:
            report = repo.verify()
            assert report.ok, report.affected_paths()
            time.sleep(0.02)
    finally:
        repo.close()
