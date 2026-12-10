"""Transaction pins.

A pin protects the payloads of an in-progress backup from garbage
collection.  Semantics rely on ``flock``, which the kernel releases
automatically when a process dies, so a crashed backup can never pin
objects forever:

* the backup process holds a **shared** lock on its pin file for the whole
  backup and appends every hash it has observed or stored, one per line;
* garbage collection tries an **exclusive** lock on each pin file.  Failure
  means a live backup owns it and every hash listed there must be retained;
  success means the pin is stale (dead process / leftover file) and is
  removed.

Hashes are appended rather than rewritten, so pin memory stays flat no
matter how many files a backup contains.  Duplicate lines are harmless: GC
reads them into a set.
"""

from __future__ import annotations

import fcntl
import os
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator


def new_pin_id() -> str:
    return f"{os.getpid()}-{uuid.uuid4().hex}"


class Pin:
    """A shared-locked pin file held for the duration of one backup."""

    def __init__(self, pins_dir: Path, pin_id: str):
        self.path = pins_dir / f"{pin_id}.pin"
        self._fd: int | None = None

    def acquire(self) -> "Pin":
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fd = os.open(str(self.path), os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o644)
        fcntl.flock(self._fd, fcntl.LOCK_SH)
        return self

    def add(self, digest: str) -> None:
        """Append *digest* as a protected hash.  Idempotent via a set on read."""
        if self._fd is None:
            return
        os.write(self._fd, digest.encode("ascii") + b"\n")

    def flush(self) -> None:
        """Durably persist appended hashes (best-effort, lock still held)."""
        if self._fd is not None:
            os.fsync(self._fd)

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

    def __enter__(self) -> "Pin":
        return self.acquire()

    def __exit__(self, *exc: object) -> None:
        self.release()


def read_active_pins(pins_dir: Path) -> set[str]:
    """Return hashes protected by pins whose owner is still alive.

    Stale pin files (lock acquirable) are deleted.  Malformed lines are
    ignored so a torn pin write can never block garbage collection.  Files
    are streamed line by line, so an unusually large pin costs no extra
    resident memory beyond the de-duplicating set.
    """
    protected: set[str] = set()
    if not pins_dir.is_dir():
        return protected
    for pin_path in sorted(pins_dir.glob("*.pin")):
        try:
            fd = os.open(str(pin_path), os.O_RDWR)
        except FileNotFoundError:
            continue
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                # Live backup: shared lock is held.
                os.lseek(fd, 0, os.SEEK_SET)
                with os.fdopen(os.dup(fd), "r") as fh:
                    for line in fh:
                        digest = line.strip()
                        if len(digest) == 64 and _is_hex(digest):
                            protected.add(digest)
                continue
            # Lock acquired => the owner is gone; the pin is stale.
            try:
                pin_path.unlink()
            except FileNotFoundError:
                pass
        finally:
            os.close(fd)
    return protected


def _is_hex(text: str) -> bool:
    try:
        int(text, 16)
    except ValueError:
        return False
    return True


@contextmanager
def transaction_pin(pins_dir: Path) -> Iterator[Pin]:
    pin = Pin(pins_dir, new_pin_id()).acquire()
    try:
        yield pin
    finally:
        pin.release()
