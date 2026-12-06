"""Read leases protecting in-progress verify/restore read views.

A read view (see :class:`snapsnap.repo.ReadView`) fixes the set of versions
and their file manifests at a single point in time and then reads payloads
potentially long afterwards.  While the view is open it holds a read lease:
a shared-``flock`` file listing every object hash the view may read.

Garbage collection therefore cannot remove a payload that an in-flight read
is still using, even when the version referencing it was deleted after the
view was opened.  When the reading process dies (including ``kill -9``), the
kernel releases the flock and the next GC treats the lease as stale, deletes
it and reclaims the payloads that were only being kept for that reader.
"""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
from typing import Iterable, Iterator

from .leases import Lease, new_lease_id, read_active_leases

READ_SUFFIX = ".read"


class ReadLease(Lease):
    """Shared-locked lease held for the lifetime of one read view."""

    def __init__(self, reads_dir: Path, lease_id: str):
        super().__init__(reads_dir, lease_id, suffix=READ_SUFFIX)


def read_active_read_leases(reads_dir: Path) -> set[str]:
    """Hashes protected by read views whose owner process is still alive."""
    return read_active_leases(reads_dir, pattern=f"*{READ_SUFFIX}")


@contextmanager
def read_lease(reads_dir: Path, hashes: Iterable[str]) -> Iterator[ReadLease]:
    """Acquire a read lease already covering *hashes*."""
    lease = ReadLease(reads_dir, new_lease_id()).acquire()
    try:
        lease.update(hashes)
        yield lease
    finally:
        lease.release()
