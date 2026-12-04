"""Content-addressed payload storage.

Payloads live at ``objects/<sha256[:2]>/<sha256[2:]>``.  Files are written
into the repository tmp directory, fsynced and atomically renamed into
place, so readers never observe a partial payload.  Two processes writing
the same content concurrently simply race the same rename; the losing file
is unlinked and the surviving bytes are identical by construction.
"""

from __future__ import annotations

import hashlib
import os
import threading
from pathlib import Path

_CHUNK = 1024 * 1024


def hash_file(path: Path) -> str:
    """Return the hex SHA-256 of *path*, streaming in 1 MiB chunks."""
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(_CHUNK)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def hash_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class HashWriter:
    """Sink that hashes and counts bytes while copying a stream."""

    def __init__(self) -> None:
        self._digest = hashlib.sha256()
        self.bytes_written = 0

    def update(self, chunk: bytes) -> None:
        self._digest.update(chunk)
        self.bytes_written += len(chunk)

    def hexdigest(self) -> str:
        return self._digest.hexdigest()


def materialize(tmp_dir: Path, objects_dir: Path, digest: str, src: Path) -> Path:
    """Copy regular file *src* into the object store under *digest*.

    Returns the final object path.  The caller is responsible for holding a
    pin before invocation so that a concurrent GC cannot remove the object
    mid-backup; this function also re-checks the stored hash defensively.
    """
    final = objects_dir / digest[:2] / digest[2:]
    if final.exists():
        # Another process (or an earlier duplicate file) stored it already.
        return final
    final.parent.mkdir(parents=True, exist_ok=True)
    tmp_dir.mkdir(parents=True, exist_ok=True)
    # The name must be unique across processes *and* across forks: a
    # forked child inherits any per-process counter state, so combine pid,
    # a thread-safe counter and random bytes.
    tmp = tmp_dir / (
        f"obj-{digest}-{os.getpid()}-{_counter()}-{os.urandom(6).hex()}"
    )
    try:
        hasher = HashWriter()
        fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
        try:
            with open(src, "rb") as inp:
                while True:
                    chunk = inp.read(_CHUNK)
                    if not chunk:
                        break
                    os.write(fd, chunk)
                    hasher.update(chunk)
            os.fsync(fd)
        finally:
            os.close(fd)
        actual = hasher.hexdigest()
        if actual != digest:
            raise RuntimeError(
                f"hash mismatch while storing {src}: {actual} != {digest}"
            )
        try:
            os.replace(tmp, final)
        except FileNotFoundError:
            # Two races end here:
            #   1. another writer of the same object already won the
            #      rename (then *final* exists);
            #   2. a concurrent GC removed the now-empty bucket directory
            #      between our mkdir and this rename (then the parent is
            #      gone).  Recreate the bucket and retry once; if the
            #      object still cannot be placed and no winner exists,
            #      propagate the error.
            if final.is_file():
                return final
            final.parent.mkdir(parents=True, exist_ok=True)
            if not tmp.is_file():
                if final.is_file():
                    return final
                raise
            os.replace(tmp, final)
        _fsync_dir(final.parent)
    finally:
        try:
            tmp.unlink()
        except FileNotFoundError:
            pass
    return final


def verify_object(path: Path, expected_digest: str) -> bool:
    """Return True when *path* exists and its bytes hash to *expected_digest*."""
    if not path.is_file():
        return False
    return hash_file(path) == expected_digest


def _fsync_dir(path: Path) -> None:
    fd = os.open(str(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


_counter_state = 0
_counter_lock = threading.Lock()


def _counter() -> int:
    global _counter_state
    with _counter_lock:
        _counter_state += 1
        return _counter_state
