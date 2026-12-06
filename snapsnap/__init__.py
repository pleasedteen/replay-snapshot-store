"""snapsnap: local content-addressed snapshot repository.

A repository stores read-only *versions* of ordinary file directories.
Identical file contents (byte-identical, regardless of path or version) are
stored once as content-addressed payloads under ``objects/``.  Every mutation
(version commit, version deletion) is first persisted as a checksummed,
append-only record in ``log/append.log``; the SQLite index under ``index/`` is
a pure derivative of that log and can be rebuilt offline from repository
metadata alone.

Typical use::

    from snapsnap import Repository

    repo = Repository.init("/var/lib/snapshots")
    version_id = repo.save("/data/replay-dir-2026-12-01", name="run-42")
    repo.verify(version_id)
    repo.restore(version_id, "/tmp/recovered-run-42")
    repo.gc()

Multiple processes may operate on the same repository concurrently.  See
``README.md`` for the concurrency and crash-recovery guarantees.
"""

from .errors import (
    SnapshotError,
    RepositoryNotFoundError,
    VersionNotFoundError,
    VersionExistsError,
    CorruptRepositoryError,
    RestoreTargetError,
)
from .repo import (
    Repository,
    FileEntry,
    VersionInfo,
    VerifyReport,
    VerifyFileError,
    ReadView,
)

__all__ = [
    "Repository",
    "FileEntry",
    "VersionInfo",
    "VerifyReport",
    "VerifyFileError",
    "ReadView",
    "SnapshotError",
    "RepositoryNotFoundError",
    "VersionNotFoundError",
    "VersionExistsError",
    "CorruptRepositoryError",
    "RestoreTargetError",
]

__version__ = "1.0.0"
