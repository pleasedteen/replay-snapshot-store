"""High-level repository API.

All public operations are safe to call from multiple processes against the
same repository root.  Cross-process ordering comes from three flock-based
locks (commit / rebuild / gc) plus shared-lock transaction pins; see
``README.md`` for the full guarantee catalogue.

Every operation is also *memory bounded*: the authoritative log may be
hundreds of MiB, so it is only ever streamed frame by frame.  The index keeps
the byte offset of the last applied frame, which makes opening a repository
and catching up after another process's commit O(new bytes) rather than
O(history).  Index (re)construction likewise consumes log events one at a
time and commits them to SQLite in small batches.
"""

from __future__ import annotations

import json
import os
import sqlite3
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Iterator, TypeVar

from . import index as index_mod
from . import objects as objects_mod
from .errors import (
    CorruptRepositoryError,
    RepositoryNotFoundError,
    RestoreTargetError,
    SnapshotError,
    VersionExistsError,
    VersionNotFoundError,
)
from .log import (
    LogState,
    append_event,
    iter_log,
    truncate_log,
)
from .paths import (
    REPO_FORMAT_VERSION,
    RepoPaths,
    file_lock,
    fsync_dir,
)
from .pins import read_active_pins, transaction_pin

#: Environment hook used by the automated rebuild-kill tests.
REBUILD_DELAY_ENV = "SNAPSNAP_REBUILD_DELAY"
#: Grace period (seconds) before a tmp file is considered crash garbage.
TMP_GRACE_ENV = "SNAPSNAP_TMP_GRACE_SECONDS"
_DEFAULT_TMP_GRACE = 24 * 3600.0

T = TypeVar("T")


class IndexUnavailable(Exception):
    """Internal signal: the cached index connection is no longer usable."""


@dataclass(frozen=True)
class FileEntry:
    path: str
    hash: str
    size: int


@dataclass(frozen=True)
class VersionInfo:
    version_id: str
    name: str | None
    created_at: float
    file_count: int
    total_size: int


@dataclass(frozen=True)
class VerifyFileError:
    version_id: str
    relpath: str
    object_hash: str
    reason: str  # "missing" | "corrupt"


@dataclass
class VerifyReport:
    checked_versions: int
    checked_files: int
    errors: list[VerifyFileError] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.errors

    def affected_paths(self) -> list[str]:
        return [f"{e.version_id}:{e.relpath}" for e in self.errors]


@dataclass
class RestoreReport:
    version_id: str
    target: Path
    restored_files: int
    errors: list[VerifyFileError] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.errors


@dataclass
class GCReport:
    removed_objects: int
    freed_bytes: int
    kept_objects: int
    swept_tmp_files: int


class Repository:
    """A snapsnap repository rooted at *root*."""

    # ------------------------------------------------------------------ open

    def __init__(self, root: os.PathLike[str] | str):
        self.paths = RepoPaths(root)
        self._format = self._read_format()
        self.paths.ensure()
        self._gen: int | None = None
        self._conn: sqlite3.Connection | None = None
        # Identity (device, inode) of the index file backing ``self._conn``.
        # Generation numbers alone are not unique over time: if the whole
        # index directory is wiped, a later rebuild legitimately reuses
        # generation 1, and a handle that still holds the unlinked old file
        # would otherwise keep using its stale connection ("readonly
        # database" / missing newest versions).
        self._conn_id: tuple[int, int] | None = None
        # Repair a missing/corrupt index *before* any caller tries to take
        # the commit lock.  rebuild_index() itself acquires the commit lock,
        # so it must never be reached while this handle already holds it
        # (that would self-deadlock on a second flock of the same file).
        self._ensure_index()
        self._catch_up()

    @classmethod
    def init(cls, root: os.PathLike[str] | str) -> "Repository":
        """Initialize a new repository at *root* and return a handle."""
        paths = RepoPaths(root)
        paths.ensure()
        fmt_path = paths.format_file
        if fmt_path.exists():
            raise SnapshotError(f"repository already initialized: {paths.root}")
        fmt_path.write_text(
            json.dumps({"format": REPO_FORMAT_VERSION}, sort_keys=True) + "\n"
        )
        fsync_dir(paths.root)
        # Empty log + generation-1 empty index.
        paths.log_file.touch()
        index_mod.build_fresh(paths.index_db(1), ())
        index_mod.write_current(paths, 1)
        return cls(root)

    @classmethod
    def exists(cls, root: os.PathLike[str] | str) -> bool:
        try:
            return RepoPaths(root).format_file.is_file()
        except OSError:
            return False

    def _read_format(self) -> dict:
        if not self.paths.format_file.is_file():
            raise RepositoryNotFoundError(
                f"not a snapsnap repository (missing format file): {self.paths.root}"
            )
        try:
            data = json.loads(self.paths.format_file.read_text())
        except (OSError, json.JSONDecodeError) as exc:
            raise CorruptRepositoryError(f"unreadable format file: {exc}") from exc
        if int(data.get("format", 0)) != REPO_FORMAT_VERSION:
            raise CorruptRepositoryError(
                f"unsupported repository format: {data.get('format')!r}"
            )
        return data

    # ----------------------------------------------------------- connections

    def _drop_conn(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            finally:
                self._conn = None
                self._gen = None
                self._conn_id = None

    @staticmethod
    def _file_id(path: Path) -> tuple[int, int] | None:
        try:
            st = os.stat(path)
        except OSError:
            return None
        return (st.st_dev, st.st_ino)

    def _connect_existing(self) -> sqlite3.Connection | None:
        """Open the current index generation without ever rebuilding.

        Returns ``None`` when ``CURRENT`` is missing, points at an absent
        file, or the database cannot be opened/schema-migrated.  Callers
        then drop the handle and repair outside any lock (see
        :meth:`_ensure_index`), which is what prevents the commit-lock
        self-deadlock.

        A cached connection is reused only when both the generation *and*
        the underlying file identity match.  Generation numbers are reused
        after the index directory is wiped, so a stale handle must notice
        that its file was unlinked/replaced rather than keep writing into
        the orphaned inode.
        """
        gen = index_mod.read_current(self.paths)
        if gen is None:
            self._drop_conn()
            return None
        db = self.paths.index_db(gen)
        file_id = self._file_id(db)
        if file_id is None:
            self._drop_conn()
            return None
        if self._conn is not None and self._gen == gen and self._conn_id == file_id:
            return self._conn
        self._drop_conn()
        try:
            conn = index_mod.connect_writable(db)
            index_mod.create_schema(conn)
        except sqlite3.DatabaseError:
            self._drop_conn()
            return None
        # Re-stat after opening: if the file was swapped between the stat and
        # the open we would cache a mismatched identity; the next call would
        # then reopen, so this is only an optimisation.
        self._conn = conn
        self._gen = gen
        self._conn_id = self._file_id(db) or file_id
        return self._conn

    def _ensure_index(self, force: bool = False) -> None:
        """Rebuild from the log when the index is absent or unreadable.

        Must be called *without* holding the commit lock.  A *fresh*
        read-only connection is used for the probe (rather than the cached
        writable one) so that in-place corruption of the current index file
        is detected even while this handle still holds an older connection.
        When every process starts from a missing index at once, each could
        decide to rebuild; after taking the rebuild lock we therefore
        re-check under that lock and let the winner's index stand.

        *force* bypasses the fast probe; used when a write to the current
        index failed even though it still answered a trivial query (e.g.
        corruption confined to the files/refcounts tables).
        """
        if not force and self._index_looks_usable():
            return
        self._drop_conn()
        with file_lock(self.paths.lock_path("rebuild")):
            # Another process may have repaired the index while we waited.
            if not force and self._index_looks_usable():
                return
            self._rebuild_locked()

    def _index_looks_usable(self) -> bool:
        gen = index_mod.read_current(self.paths)
        if gen is None:
            return False
        db = self.paths.index_db(gen)
        if not db.exists():
            return False
        try:
            conn = index_mod.connect_readonly(db)
            try:
                row = conn.execute(
                    "SELECT last_seq FROM meta WHERE id = 1"
                ).fetchone()
                if row is None:
                    return False
                # A structurally damaged index (e.g. a dropped table) can
                # still answer the meta query; make sure every table the
                # queries rely on is present so recovery happens up front
                # rather than mid-query.
                present = {
                    r[0]
                    for r in conn.execute(
                        "SELECT name FROM sqlite_master WHERE type = 'table'"
                    )
                }
                required = {"meta", "versions", "files", "refcounts"}
                return required <= present
            finally:
                conn.close()
        except sqlite3.DatabaseError:
            return False

    def _log_size(self) -> int:
        try:
            return os.path.getsize(self.paths.log_file)
        except OSError:
            return 0

    def _apply_pending_locked(self, conn: sqlite3.Connection) -> int:
        """Apply log frames not yet in *conn*; caller holds the commit lock.

        Streams only from the index's recorded byte offset.  A torn tail is
        truncated in place.  Returns the new last sequence number.
        """
        offset = index_mod.get_last_offset(conn)
        last_seq = index_mod.get_last_seq(conn)
        size = self._log_size()
        if offset < 0 or offset > size:
            offset = 0
        if offset >= size:
            return last_seq
        state = LogState()
        try:
            applied = index_mod.replay(
                conn, iter_log(self.paths.log_file, state, start_offset=offset)
            )
        except (sqlite3.OperationalError, sqlite3.DatabaseError):
            # The current index file was damaged/replaced under our cached
            # connection (e.g. index directory wiped and regenerated, or the
            # file content corrupted in place).  Drop the connection and let
            # the caller repair outside the commit lock; the caller retries.
            raise IndexUnavailable from None
        if not state.clean:
            truncate_log(self.paths.log_file, state.good_end)
        index_mod.set_progress(conn, applied, state.good_end)
        return applied

    def _run_with_commit(self, fn: Callable[[sqlite3.Connection], T]) -> T:
        """Run *fn* while holding the commit lock, repairing the index first.

        The index is ensured *outside* the lock; if it disappears or becomes
        unusable in the tiny window before the lock is taken, the handle is
        dropped and the whole attempt retried (again outside the lock).
        ``fn`` must not call rebuild_index().
        """
        force_rebuild = False
        for _attempt in range(8):
            self._ensure_index(force=force_rebuild)
            try:
                with file_lock(self.paths.lock_path("commit")):
                    conn = self._connect_existing()
                    if conn is not None:
                        return fn(conn)
            except IndexUnavailable:
                force_rebuild = True
                self._drop_conn()
                continue
            self._drop_conn()
        raise CorruptRepositoryError("could not open the repository index")

    def _catch_up(self) -> int:
        """Replay log events not yet reflected in the local index."""
        return self._run_with_commit(self._apply_pending_locked)

    def _read_conn(self) -> sqlite3.Connection:
        """Return a connection that reflects every committed log event."""
        force_rebuild = False
        for _attempt in range(8):
            try:
                if force_rebuild:
                    # A previous read failed mid-query on the cached
                    # connection: repair unconditionally before retrying.
                    self._ensure_index(force=True)
                    force_rebuild = False
                self._catch_up()
                conn = self._connect_existing()
                if conn is not None:
                    return conn
            except IndexUnavailable:
                force_rebuild = True
            self._drop_conn()
        raise CorruptRepositoryError("could not open the repository index")

    # ------------------------------------------------------------- save/open

    def save(
        self,
        source_dir: os.PathLike[str] | str,
        name: str | None = None,
    ) -> VersionInfo:
        """Snapshot *source_dir* as a new persistent version.

        Only regular files are stored.  Symlinks and other special files
        raise :class:`SnapshotError`.  Empty directories are not recorded.
        """
        src = Path(source_dir)
        if not src.is_dir():
            raise SnapshotError(f"source is not a directory: {src}")
        if name is not None:
            self._validate_name(name)

        with transaction_pin(self.paths.pins) as pin:
            records: list[tuple[FileEntry, Path]] = []
            for relpath, abs_path in self._iter_source_files(src):
                digest = objects_mod.hash_file(abs_path)
                # Pin before the object exists, so GC always sees the hash.
                pin.add(digest)
                objects_mod.materialize(
                    self.paths.tmp, self.paths.objects, digest, abs_path
                )
                records.append(
                    (
                        FileEntry(
                            path=relpath,
                            hash=digest,
                            size=abs_path.stat().st_size,
                        ),
                        abs_path,
                    )
                )
            entries = [entry for entry, _abs in records]

            def commit(conn: sqlite3.Connection) -> str:
                self._apply_pending_locked(conn)
                if name is not None and self._name_exists(conn, name):
                    raise VersionExistsError(f"version name already exists: {name}")
                # A concurrent GC may have swept a payload we materialized
                # before it started (it read pins before our pin existed).
                # We hold the commit lock now and GC never unlinks while we
                # do, so re-materializing anything missing is race-free.
                self._ensure_objects_present(records)
                seq = index_mod.get_last_seq(conn) + 1
                version_id = self._version_id(seq)
                event = {
                    "seq": seq,
                    "type": "commit",
                    "version_id": version_id,
                    "name": name,
                    "created_at": time.time(),
                    "files": [
                        {"path": e.path, "hash": e.hash, "size": e.size}
                        for e in entries
                    ],
                }
                append_event(self.paths.log_file, event)
                new_offset = os.path.getsize(self.paths.log_file)
                index_mod.commit_event(conn, event, new_offset)
                return version_id

            version_id = self._run_with_commit(commit)
        return self.get_version(version_id)

    def _ensure_objects_present(
        self, records: list[tuple[FileEntry, Path]]
    ) -> None:
        """Materialize any pinned payload a concurrent GC removed."""
        for entry, abs_path in records:
            obj = self.paths.object_path(entry.hash)
            if not obj.is_file():
                objects_mod.materialize(
                    self.paths.tmp, self.paths.objects, entry.hash, abs_path
                )

    def delete(self, version_ref: str) -> None:
        """Delete a version (id or unique name). Payloads survive until gc()."""

        def commit(conn: sqlite3.Connection) -> None:
            self._apply_pending_locked(conn)
            version_id = self._resolve_version_id(conn, version_ref)
            seq = index_mod.get_last_seq(conn) + 1
            event = {
                "seq": seq,
                "type": "delete",
                "version_id": version_id,
                "deleted_at": time.time(),
            }
            append_event(self.paths.log_file, event)
            new_offset = os.path.getsize(self.paths.log_file)
            index_mod.commit_event(conn, event, new_offset)

        self._run_with_commit(commit)

    # ---------------------------------------------------------------- queries

    def list_versions(self) -> list[VersionInfo]:
        conn = self._read_conn()
        rows = conn.execute(
            """
            SELECT v.version_id, v.name, v.created_at,
                   COUNT(f.relpath), COALESCE(SUM(f.size), 0)
            FROM versions v
            LEFT JOIN files f ON f.version_id = v.version_id
            GROUP BY v.version_id
            ORDER BY v.version_id
            """
        ).fetchall()
        return [
            VersionInfo(
                version_id=r[0],
                name=r[1],
                created_at=float(r[2]),
                file_count=int(r[3]),
                total_size=int(r[4]),
            )
            for r in rows
        ]

    def get_version(self, version_ref: str) -> VersionInfo:
        conn = self._read_conn()
        version_id = self._resolve_version_id(conn, version_ref)
        row = conn.execute(
            "SELECT version_id, name, created_at FROM versions WHERE version_id = ?",
            (version_id,),
        ).fetchone()
        if row is None:  # pragma: no cover - resolve already guarantees this
            raise VersionNotFoundError(version_ref)
        stats = conn.execute(
            "SELECT COUNT(*), COALESCE(SUM(size), 0) FROM files WHERE version_id = ?",
            (version_id,),
        ).fetchone()
        return VersionInfo(
            version_id=row[0],
            name=row[1],
            created_at=float(row[2]),
            file_count=int(stats[0]),
            total_size=int(stats[1]),
        )

    def list_files(self, version_ref: str) -> list[FileEntry]:
        conn = self._read_conn()
        version_id = self._resolve_version_id(conn, version_ref)
        rows = conn.execute(
            "SELECT relpath, object_hash, size FROM files "
            "WHERE version_id = ? ORDER BY relpath",
            (version_id,),
        ).fetchall()
        return [FileEntry(path=r[0], hash=r[1], size=int(r[2])) for r in rows]

    # ----------------------------------------------------------------- verify

    def verify(self, version_ref: str | None = None) -> VerifyReport:
        """Check every payload of one version (or all versions).

        Missing or corrupted payloads are reported per affected
        ``version:relative-path``; other versions and intact files remain
        fully usable.
        """
        conn = self._read_conn()
        if version_ref is None:
            version_ids = [r[0] for r in conn.execute(
                "SELECT version_id FROM versions ORDER BY version_id")]
        else:
            version_ids = [self._resolve_version_id(conn, version_ref)]

        report = VerifyReport(checked_versions=0, checked_files=0)
        for version_id in version_ids:
            report.checked_versions += 1
            # Stream rows: a version may legitimately list many files and we
            # must stay within a small, fixed memory budget.
            cursor = conn.execute(
                "SELECT relpath, object_hash FROM files "
                "WHERE version_id = ? ORDER BY relpath",
                (version_id,),
            )
            for relpath, digest in cursor:
                report.checked_files += 1
                obj = self.paths.object_path(digest)
                if not obj.is_file():
                    report.errors.append(
                        VerifyFileError(version_id, relpath, digest, "missing")
                    )
                elif not objects_mod.verify_object(obj, digest):
                    report.errors.append(
                        VerifyFileError(version_id, relpath, digest, "corrupt")
                    )
        return report

    # ---------------------------------------------------------------- restore

    def restore(
        self,
        version_ref: str,
        target_dir: os.PathLike[str] | str,
    ) -> RestoreReport:
        """Restore *version_ref* into the new directory *target_dir*.

        The target must not exist or must be empty.  Files whose payload is
        missing or corrupted are reported and skipped; every intact file is
        materialized with its original relative path and exact bytes.
        """
        conn = self._read_conn()
        version_id = self._resolve_version_id(conn, version_ref)
        target = Path(target_dir)
        if target.exists() and not target.is_dir():
            raise RestoreTargetError(f"target exists and is not a directory: {target}")
        if target.is_dir() and any(target.iterdir()):
            raise RestoreTargetError(f"target directory is not empty: {target}")
        target.mkdir(parents=True, exist_ok=True)

        report = RestoreReport(version_id=version_id, target=target, restored_files=0)
        rows = conn.execute(
            "SELECT relpath, object_hash, size FROM files "
            "WHERE version_id = ? ORDER BY relpath",
            (version_id,),
        ).fetchall()
        for relpath, digest, size in rows:
            obj = self.paths.object_path(digest)
            if not obj.is_file():
                report.errors.append(
                    VerifyFileError(version_id, relpath, digest, "missing")
                )
                continue
            out = target / relpath
            if not self._is_within(target, out):  # pragma: no cover - stored safe
                raise SnapshotError(f"unsafe path in version: {relpath}")
            out.parent.mkdir(parents=True, exist_ok=True)
            tmp_out = out.parent / f".{out.name}.restore-{os.getpid()}"
            try:
                actual = self._copy_payload(obj, tmp_out, digest)
                if actual != digest:
                    report.errors.append(
                        VerifyFileError(version_id, relpath, digest, "corrupt")
                    )
                    tmp_out.unlink(missing_ok=True)
                    continue
                os.replace(tmp_out, out)
                fsync_dir(out.parent)
            finally:
                if tmp_out.exists():
                    tmp_out.unlink(missing_ok=True)
            report.restored_files += 1
        return report

    # --------------------------------------------------------------------- gc

    def gc(self) -> GCReport:
        """Free payloads that no committed version and no live backup uses.

        The live-object set is derived by replaying the authoritative log
        (never from the index, which may be stale mid-rebuild) and unioned
        with hashes protected by active transaction pins.  Replay writes into
        a throw-away on-disk SQLite database, so even a huge history costs a
        bounded amount of memory; the live hashes are then streamed in sorted
        order alongside the sorted object walk.
        """
        with file_lock(self.paths.lock_path("gc")):
            # Phase 1: snapshot the current end offset of the append-only
            # log under the commit lock.  No full scan happens here; a torn
            # tail is handled by the streams below.
            with file_lock(self.paths.lock_path("commit")):
                size = self._log_size()
            live_db = self.paths.tmp / (
                f"gc-{os.getpid()}-{uuid.uuid4().hex}.sqlite"
            )
            try:
                # Phase 2: replay the (potentially huge) history into an
                # on-disk live-set database without blocking writers.
                build_state = LogState()
                index_mod.build_fresh(
                    live_db,
                    iter_log(
                        self.paths.log_file,
                        build_state,
                        stop_offset=size,
                    ),
                )
                # Phase 3: briefly stop commits, fold in the tail events that
                # arrived during the bulk replay, then sweep.  The sweep runs
                # under the commit lock for a simple correctness reason:
                #  * every save that committed before we obtained the lock is
                #    folded in from the tail scan below (which reads to the
                #    current end of the append-only log);
                #  * every save still in progress holds a shared pin, which
                #    is read after the tail scan;
                #  * a save blocked on the commit lock re-checks its payloads
                #    once it acquires the lock (see save()), so anything we
                #    remove here is restored before it commits.
                # This makes "committed or pinned" a hard invariant at sweep
                # time and still keeps the long replay outside the lock.
                with file_lock(self.paths.lock_path("commit")):
                    tail_state = LogState()
                    conn = index_mod.connect_writable(live_db)
                    try:
                        index_mod.replay(
                            conn,
                            iter_log(
                                self.paths.log_file,
                                tail_state,
                                start_offset=build_state.good_end,
                            ),
                        )
                        if not tail_state.clean:
                            truncate_log(self.paths.log_file, tail_state.good_end)
                    finally:
                        conn.close()
                    protected_pins = read_active_pins(self.paths.pins)
                    removed, freed, kept = self._sweep_objects(
                        live_db, protected_pins
                    )
            finally:
                self._unlink_db(live_db)
            self._prune_empty_buckets()
            swept = self._sweep_tmp()
            return GCReport(
                removed_objects=removed,
                freed_bytes=freed,
                kept_objects=kept,
                swept_tmp_files=swept,
            )

    def _sweep_objects(
        self, live_db: Path, protected_pins: set[str]
    ) -> tuple[int, int, int]:
        """Walk objects and live hashes together, both in sorted digest order."""
        conn = index_mod.connect_readonly(live_db)
        cursor = conn.execute(
            "SELECT object_hash FROM refcounts WHERE refs > 0 ORDER BY object_hash"
        )
        try:
            live = next(cursor, None)
            removed = 0
            freed = 0
            kept = 0
            for obj in self._iter_objects():
                digest = f"{obj.parent.name}{obj.name}"
                while live is not None and live[0] < digest:
                    live = next(cursor, None)
                is_live = live is not None and live[0] == digest
                if is_live or digest in protected_pins:
                    kept += 1
                    continue
                try:
                    size = obj.stat().st_size
                    obj.unlink()
                except FileNotFoundError:  # raced another GC / save
                    continue
                removed += 1
                freed += size
            return removed, freed, kept
        finally:
            conn.close()

    @staticmethod
    def _unlink_db(db_path: Path) -> None:
        for suffix in ("", "-journal", "-wal", "-shm"):
            try:
                os.unlink(str(db_path) + suffix)
            except FileNotFoundError:
                pass

    # ---------------------------------------------------------------- rebuild

    def rebuild_index(self) -> int:
        """Rebuild the SQLite index from the event log.

        Online: other processes may keep committing, deleting and running
        GC.  Writes are paused only for the final catch-up, whose work is
        linear in the number of events produced after the bulk build (plus
        fixed overhead).  The bulk build streams frames from a snapshot
        prefix of the log, so memory stays bounded no matter how large the
        history is.  A process killed at any point leaves only disposable
        files; the previously committed index and all versions stay usable.
        """
        with file_lock(self.paths.lock_path("rebuild")):
            return self._rebuild_locked()

    def _rebuild_locked(self) -> int:
        """Rebuild while already holding the rebuild lock."""
        with file_lock(self.paths.lock_path("commit")):
            # Snapshot only the current end offset.  A torn tail (if any)
            # is detected while streaming the prefix below and truncated
            # during the short final phase, so the long build never holds
            # the commit lock for a full log scan.
            size = self._log_size()
            existing = self.paths.list_generations()
            generation = (existing[-1] + 1) if existing else 1
            new_db = self.paths.index_db(generation)

        # Long phase: build without blocking anyone's writes.  The log is
        # append-only below *size* (a writer only ever truncates a torn
        # tail, which the stream below stops at anyway), so events read
        # from that prefix stay valid.
        build_state = LogState()
        index_mod.build_fresh(
            new_db,
            iter_log(
                self.paths.log_file,
                build_state,
                stop_offset=size,
            ),
        )
        self._rebuild_delay("after_build")

        with file_lock(self.paths.lock_path("commit")):
            # Paused writes: replay only the tail from the last frame the
            # bulk build consumed (which also covers events written while
            # we were building), truncating a torn tail if one remains,
            # then promote the candidate atomically.
            tail_state = LogState()
            conn = index_mod.connect_writable(new_db)
            try:
                index_mod.replay(
                    conn,
                    iter_log(
                        self.paths.log_file,
                        tail_state,
                        start_offset=build_state.good_end,
                    ),
                )
                if not tail_state.clean:
                    truncate_log(self.paths.log_file, tail_state.good_end)
                applied = index_mod.get_last_seq(conn)
                expected = (
                    tail_state.last_seq
                    if tail_state.count
                    else build_state.last_seq
                )
                if applied != expected:  # pragma: no cover
                    raise CorruptRepositoryError("index rebuild lost events")
                index_mod.set_progress(conn, applied, tail_state.good_end)
            finally:
                conn.close()
            index_mod.write_current(self.paths, generation)
            index_mod.prune_generations(self.paths, keep=2)
        self._rebuild_delay("after_swap")
        # Drop our own stale connection to the previous generation and
        # reopen the freshly promoted one.  Never recurse into
        # _ensure_index() here: that could rebuild forever if the new
        # generation were somehow unreadable.
        self._drop_conn()
        self._connect_existing()
        return generation

    # ------------------------------------------------------------- internals

    @staticmethod
    def _rebuild_delay(point: str) -> None:
        """Test seam: sleep when SNAPSNAP_REBUILD_DELAY=<point>:<seconds>."""
        spec = os.environ.get(REBUILD_DELAY_ENV)
        if not spec:
            return
        wanted, _, raw = spec.partition(":")
        if wanted == point:
            try:
                time.sleep(float(raw or "0"))
            except ValueError:
                pass

    def _iter_source_files(self, src: Path) -> Iterator[tuple[str, Path]]:
        results: list[tuple[str, Path]] = []
        for dirpath, dirnames, filenames in os.walk(src):
            for name in sorted(filenames):
                abs_path = Path(dirpath) / name
                if abs_path.is_symlink() or not abs_path.is_file():
                    raise SnapshotError(
                        f"only regular files are supported, refusing: {abs_path}"
                    )
                relpath = abs_path.relative_to(src).as_posix()
                self._validate_relpath(relpath)
                results.append((relpath, abs_path))
        results.sort(key=lambda item: item[0])
        yield from results

    @staticmethod
    def _validate_relpath(relpath: str) -> None:
        if not relpath or relpath.startswith("/") or "\x00" in relpath:
            raise SnapshotError(f"unsafe file path: {relpath!r}")
        parts = relpath.split("/")
        if any(part in ("", "..") for part in parts):
            raise SnapshotError(f"unsafe file path: {relpath!r}")

    @staticmethod
    def _validate_name(name: str) -> None:
        if not name or "/" in name or "\x00" in name or name in (".", ".."):
            raise SnapshotError(f"invalid version name: {name!r}")

    @staticmethod
    def _version_id(seq: int) -> str:
        return f"v{seq:010d}"

    @staticmethod
    def _is_within(base: Path, candidate: Path) -> bool:
        try:
            candidate.relative_to(base)
        except ValueError:
            return False
        return True

    @staticmethod
    def _name_exists(conn: sqlite3.Connection, name: str) -> bool:
        row = conn.execute(
            "SELECT 1 FROM versions WHERE name = ? LIMIT 1", (name,)
        ).fetchone()
        return row is not None

    def _resolve_version_id(
        self, conn: sqlite3.Connection, version_ref: str
    ) -> str:
        row = conn.execute(
            "SELECT version_id FROM versions WHERE version_id = ? OR name = ? "
            "LIMIT 2",
            (version_ref, version_ref),
        ).fetchall()
        if not row:
            raise VersionNotFoundError(version_ref)
        if len(row) > 1:
            raise SnapshotError(f"ambiguous version reference: {version_ref}")
        return str(row[0][0])

    @staticmethod
    def _live_hashes_from_events(events: list[dict]) -> set[str]:
        """Replay commit/delete events into the live-object hash set.

        Convenience helper for callers that already hold a small event list
        (used by tests); GC itself uses the bounded on-disk replay.
        """
        counts: dict[str, int] = {}
        version_files: dict[str, list[dict]] = {}
        for event in events:
            if event["type"] == "commit":
                version_files[event["version_id"]] = event["files"]
                for entry in event["files"]:
                    counts[entry["hash"]] = counts.get(entry["hash"], 0) + 1
            elif event["type"] == "delete":
                for entry in version_files.pop(event["version_id"], ()):
                    remaining = counts.get(entry["hash"], 0) - 1
                    if remaining <= 0:
                        counts.pop(entry["hash"], None)
                    else:
                        counts[entry["hash"]] = remaining
        return set(counts)

    def _iter_objects(self) -> Iterator[Path]:
        if not self.paths.objects.is_dir():
            return
        for bucket in sorted(self.paths.objects.iterdir()):
            if not bucket.is_dir() or len(bucket.name) != 2:
                continue
            for obj in sorted(bucket.iterdir()):
                if obj.is_file() and len(obj.name) == 62:
                    yield obj

    def _prune_empty_buckets(self) -> None:
        if not self.paths.objects.is_dir():
            return
        for bucket in list(self.paths.objects.iterdir()):
            try:
                if bucket.is_dir() and not any(bucket.iterdir()):
                    bucket.rmdir()
            except OSError:
                pass

    def _sweep_tmp(self) -> int:
        grace = float(os.environ.get(TMP_GRACE_ENV, _DEFAULT_TMP_GRACE))
        if not self.paths.tmp.is_dir():
            return 0
        cutoff = time.time() - grace
        swept = 0
        for tmp in list(self.paths.tmp.iterdir()):
            try:
                if tmp.is_file() and tmp.stat().st_mtime < cutoff:
                    tmp.unlink()
                    swept += 1
            except FileNotFoundError:
                continue
        return swept

    @staticmethod
    def _copy_payload(obj: Path, tmp_out: Path, expected_digest: str) -> str:
        hasher = objects_mod.HashWriter()
        with open(obj, "rb") as inp, open(tmp_out, "wb") as out:
            while True:
                chunk = inp.read(1024 * 1024)
                if not chunk:
                    break
                out.write(chunk)
                hasher.update(chunk)
            out.flush()
            os.fsync(out.fileno())
        return hasher.hexdigest()

    # ----------------------------------------------------------------- close

    def close(self) -> None:
        self._drop_conn()

    def __enter__(self) -> "Repository":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
