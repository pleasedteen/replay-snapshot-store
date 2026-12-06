"""Flock-protected hash leases shared by backup pins and read views.

A lease is a small file inside a lease directory.  The owning process holds a
**shared** ``flock`` on it for the lease lifetime and writes every content
hash it needs to keep into the file (fsynced per update).  Garbage
collection tries an **exclusive** lock on every lease file:

* failure means the owner is still alive, so every hash listed there must be
  retained;
* success means the owner process is gone (the kernel releases ``flock``
  automatically on process exit, including ``kill -9``) and the lease file is
  stale garbage that is removed immediately.

This module is deliberately generic: :mod:`snapsnap.pins` (in-progress
backups) and :mod:`snapsnap.reads` (in-progress read views) only differ by
the directory and the file suffix they use.
"""

from __future__ import annotations

import fcntl
import os
import uuid
from pathlib import Path


def new_lease_id() -> str:
    """Unique lease id, safe across forks (pid plus random bytes)."""
    return f"{os.getpid()}-{uuid.uuid4().hex}"


def _is_hex64(text: str) -> bool:
    if len(text) != 64:
        return False
    try:
        int(text, 16)
    except ValueError:
        return False
    return True


class Lease:
    """A shared-locked lease file held for the duration of one operation."""

    def __init__(self, directory: Path, lease_id: str, suffix: str = ".lease"):
        self.path = directory / f"{lease_id}{suffix}"
        self._fd: int | None = None
        self._hashes: set[str] = set()

    def acquire(self) -> "Lease":
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fd = os.open(str(self.path), os.O_RDWR | os.O_CREAT, 0o644)
        fcntl.flock(self._fd, fcntl.LOCK_SH)
        return self

    def add(self, digest: str) -> None:
        """Record *digest* as protected by this lease.  Idempotent."""
        if digest in self._hashes or self._fd is None:
            return
        self._hashes.add(digest)
        os.lseek(self._fd, 0, os.SEEK_SET)
        os.ftruncate(self._fd, 0)
        os.write(self._fd, ("\n".join(sorted(self._hashes)) + "\n").encode("ascii"))
        os.fsync(self._fd)

    def update(self, digests) -> None:
        """Record many digests at once (one fsync for the whole batch)."""
        fresh = {d for d in digests if d not in self._hashes}
        if not fresh or self._fd is None:
            return
        self._hashes.update(fresh)
        os.lseek(self._fd, 0, os.SEEK_SET)
        os.ftruncate(self._fd, 0)
        os.write(self._fd, ("\n".join(sorted(self._hashes)) + "\n").encode("ascii"))
        os.fsync(self._fd)

    @property
    def hashes(self) -> frozenset[str]:
        return frozenset(self._hashes)

    def release(self) -> None:
        if self._fd is None:
            return
        fcntl.flock(self._fd, fcntl.LOCK_UN)
        os.close(self._fd)
        self._fd = None
        try:
            self.path.unlink()
        except FileNotFoundError:
            pass

    def __enter__(self) -> "Lease":
        return self.acquire()

    def __exit__(self, *exc: object) -> None:
        self.release()


def read_active_leases(directory: Path, pattern: str = "*.lease") -> set[str]:
    """Return hashes protected by leases whose owner process is still alive.

    Stale lease files (the exclusive lock is acquirable) are deleted.
    Malformed lines are ignored so a torn lease write can never pin garbage
    collection forever.
    """
    protected: set[str] = set()
    if not directory.is_dir():
        return protected
    for lease_path in sorted(directory.glob(pattern)):
        try:
            fd = os.open(str(lease_path), os.O_RDWR)
        except FileNotFoundError:
            continue
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                # Live owner: its shared lock is still held.
                os.lseek(fd, 0, os.SEEK_SET)
                with os.fdopen(os.dup(fd), "r") as fh:
                    for line in fh:
                        digest = line.strip()
                        if _is_hex64(digest):
                            protected.add(digest)
                continue
            # Lock acquired => the owner is gone; the lease is stale.
            try:
                lease_path.unlink()
            except FileNotFoundError:
                pass
        finally:
            os.close(fd)
    return protected
