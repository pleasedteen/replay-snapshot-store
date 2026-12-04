"""Exception types raised by snapsnap."""

from __future__ import annotations


class SnapshotError(Exception):
    """Base class for all snapsnap errors."""


class RepositoryNotFoundError(SnapshotError):
    """The path is not an initialized snapsnap repository."""


class VersionNotFoundError(SnapshotError):
    """No live version matches the requested id or name."""


class VersionExistsError(SnapshotError):
    """A version with the requested name already exists."""


class CorruptRepositoryError(SnapshotError):
    """Repository metadata is damaged beyond automatic repair."""


class RestoreTargetError(SnapshotError):
    """The restore target directory cannot be safely used."""
