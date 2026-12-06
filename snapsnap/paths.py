"""Repository on-disk layout, file locking and small filesystem helpers."""

from __future__ import annotations

import fcntl
import os
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

REPO_FORMAT_VERSION = 1

#: Directory names inside a repository root.
DIRS = {
    "objects": "objects",
    "tmp": "tmp",
    "log": "log",
    "index": "index",
    "locks": "locks",
    "pins": "pins",
    "reads": "reads",
}

LOG_NAME = "append.log"
CURRENT_NAME = "CURRENT"
FORMAT_NAME = "format"


class RepoPaths:
    """Resolved paths for a repository rooted at *root*."""

    def __init__(self, root: os.PathLike[str] | str):
        self.root = Path(root).resolve()
        self.objects = self.root / DIRS["objects"]
        self.tmp = self.root / DIRS["tmp"]
        self.log_dir = self.root / DIRS["log"]
        self.index_dir = self.root / DIRS["index"]
        self.locks = self.root / DIRS["locks"]
        self.pins = self.root / DIRS["pins"]
        self.reads = self.root / DIRS["reads"]
        self.log_file = self.log_dir / LOG_NAME
        self.current = self.index_dir / CURRENT_NAME
        self.format_file = self.root / FORMAT_NAME

    def ensure(self) -> None:
        for path in (
            self.root,
            self.objects,
            self.tmp,
            self.log_dir,
            self.index_dir,
            self.locks,
            self.pins,
            self.reads,
        ):
            path.mkdir(parents=True, exist_ok=True)

    def lock_path(self, name: str) -> Path:
        return self.locks / f"{name}.lock"

    def object_relpath(self, digest: str) -> Path:
        return Path(digest[:2]) / digest[2:]

    def object_path(self, digest: str) -> Path:
        return self.objects / self.object_relpath(digest)

    def index_db(self, generation: int) -> Path:
        return self.index_dir / f"index-{generation:012d}.sqlite"

    def list_generations(self) -> list[int]:
        gens: list[int] = []
        for p in self.index_dir.glob("index-*.sqlite"):
            stem = p.name[len("index-"):-len(".sqlite")]
            try:
                gens.append(int(stem))
            except ValueError:
                continue
        gens.sort()
        return gens


@contextmanager
def file_lock(path: Path, exclusive: bool = True) -> Iterator[None]:
    """Hold an flock on *path* for the duration of the context.

    Locks are advisory but shared by every cooperating process.  ``flock``
    semantics mean a lock is released automatically if the holding process
    dies, which is what makes the crash-recovery guarantees work.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(path), os.O_RDWR | os.O_CREAT, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)
        try:
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def fsync_dir(path: Path) -> None:
    """fsync a directory so that renames/unlinks inside it are durable."""
    fd = os.open(str(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_atomic(path: Path, data: bytes) -> None:
    """Write *data* to *path* atomically (tmp file + fsync + rename)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp-{os.getpid()}")
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        os.write(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, path)
    fsync_dir(path.parent)
    try:
        os.unlink(tmp)
    except FileNotFoundError:
        pass


def read_atomic(path: Path) -> bytes | None:
    """Read an atomically written pointer file, tolerating a missing file."""
    try:
        with open(path, "rb") as fh:
            return fh.read()
    except FileNotFoundError:
        return None
