"""High-level repository API.

All public operations are safe to call from multiple processes against the
same repository root.  Cross-process ordering comes from three flock-based
locks (commit / rebuild / gc) plus shared-lock transaction pins; see
``README.md`` for the full guarantee catalogue.

Memory discipline: every path that scales with the number of files in a
version (tens of thousands of ~600-byte entries, including extended-Unicode
relative paths) is implemented as a stream — directory walk, object
materialization, event framing, log replay, index writes and payload
verification — so a single process stays within a small, fixed address-space
budget (the target deployment caps each process at 64 MiB).
"""

from __future__ import annotations

import json
import os
import sqlite3
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterator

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
    K_CREATED,
    K_NAME,
    K_SEQ,
    K_TYPE,
    K_VERSION,
    append_event,
    iter_frames,
    write_commit_frame,
)
from .paths import (
    REPO_FORMAT_VERSION,
    RepoPaths,
    file_lock,
    fsync_dir,
)
from .pins import transaction_pin

#: Environment hook used by the automated rebuild-kill tests.
REBUILD_DELAY_ENV = "SNAPSNAP_REBUILD_DELAY"
#: Grace period (seconds) before a tmp file is considered crash garbage.
TMP_GRACE_ENV = "SNAPSNAP_TMP_GRACE_SECONDS"
_DEFAULT_TMP_GRACE = 24 * 3600.0
#: Rows pulled per SQLite cursor fetch on streaming read paths.
_READ_BATCH = index_mod.WRITE_BATCH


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
        index_mod.build_fresh_from_events(paths.index_db(1), [])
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

    def _current_generation(self) -> int | None:
        return index_mod.read_current(self.paths)

    def _connect(self) -> sqlite3.Connection:
        """Return a writable connection to the current index generation."""
        gen = self._current_generation()
        if gen is None:
            # CURRENT was removed out-of-band; rebuild before anything else.
            self.rebuild_index()
            gen = self._current_generation()
        assert gen is not None
        if self._conn is None or gen != self._gen:
            if self._conn is not None:
                self._conn.close()
            db = self.paths.index_db(gen)
            if not db.exists():
                self.rebuild_index()
                gen = self._current_generation()
                assert gen is not None
                db = self.paths.index_db(gen)
            self._conn = index_mod.connect_writable(db)
            index_mod.create_schema(self._conn)
            self._gen = gen
        return self._conn

    def _ensure_index(self) -> None:
        """Rebuild from the log when the index is absent or unreadable."""
        db = index_mod.current_db_path(self.paths)
        if db is None:
            self.rebuild_index()
            return
        try:
            conn = index_mod.connect_readonly(db)
            try:
                conn.execute("SELECT last_seq FROM meta WHERE id = 1").fetchone()
            finally:
                conn.close()
        except sqlite3.DatabaseError:
            self.rebuild_index()

    def _catch_up(self) -> int:
        """Replay log events not yet reflected in the local index.

        Takes the commit lock so a concurrent rebuild cannot swap the
        CURRENT pointer while we are applying events; if the pointer did
        change while waiting, the connection is reopened first.  Events are
        streamed straight from disk into the index, never materialized.

        The log is authoritative.  If the index's sequence watermark is
        *ahead* of the last fully valid frame, the index reflects a commit
        whose log frame was torn by a crash (a half-written seal).  Such an
        index is discarded and rebuilt from the log so the partial version
        never becomes visible.
        """
        with file_lock(self.paths.lock_path("commit")):
            self._connect()
            _, _, log_seq = self._reconcile_locked()
            conn = self._connect()  # rebuild may have swapped generations
            if index_mod.get_last_seq(conn) > log_seq:
                self._rebuild_from_log_locked()
                conn = self._connect()
            for _ in index_mod.replay_frames(
                conn, iter_frames(self.paths.log_file)
            ):
                pass
            return index_mod.get_last_seq(conn)

    # ------------------------------------------------------------- save/open

    def save(
        self,
        source_dir: os.PathLike[str] | str,
        name: str | None = None,
    ) -> VersionInfo:
        """Snapshot *source_dir* as a new persistent version.

        Only regular files are stored.  Symlinks and other special files
        raise :class:`SnapshotError`.  Empty directories are not recorded.
        The scan streams one file at a time; per-file entries are spooled to
        a temporary staging file rather than held in memory, so the resident
        footprint does not grow with the number of files.
        """
        src = Path(source_dir)
        if not src.is_dir():
            raise SnapshotError(f"source is not a directory: {src}")
        if name is not None:
            self._validate_name(name)

        with transaction_pin(self.paths.pins) as pin:
            staging = self.paths.tmp / f"stage-{os.getpid()}-{os.urandom(6).hex()}.jsonl"
            created_at = time.time()
            file_count = 0
            total_size = 0
            staging.parent.mkdir(parents=True, exist_ok=True)
            try:
                sf = os.open(str(staging), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
                try:
                    for relpath, abs_path in self._iter_source_files(src):
                        digest = objects_mod.hash_file(abs_path)
                        # Pin before the object exists, so GC always sees the hash.
                        pin.add(digest)
                        objects_mod.materialize(
                            self.paths.tmp, self.paths.objects, digest, abs_path
                        )
                        size = abs_path.stat().st_size
                        line = json.dumps(
                            {"path": relpath, "hash": digest, "size": size},
                            ensure_ascii=False, separators=(",", ":"),
                        ) + "\n"
                        os.write(sf, line.encode("utf-8"))
                        file_count += 1
                        total_size += size
                    os.fsync(sf)
                finally:
                    os.close(sf)
                pin.flush()

                with file_lock(self.paths.lock_path("commit")):
                    _, _, last_seq = self._reconcile_locked()
                    seq = last_seq + 1
                    conn = self._connect()
                    if name is not None and self._name_exists(conn, name):
                        raise VersionExistsError(
                            f"version name already exists: {name}"
                        )
                    version_id = self._version_id(seq)
                    event = {
                        K_SEQ: seq,
                        K_TYPE: "commit",
                        K_VERSION: version_id,
                        K_NAME: name,
                        K_CREATED: created_at,
                    }
                    write_commit_frame(
                        self.paths.log_file, event, self._staged_entries(staging)
                    )
                    # Apply just this one commit straight from the staging spool,
                    # one file row at a time (no full-log rescan, no materialized
                    # file list).  Its seq is past the index watermark.
                    stats = None
                    single_frame = [
                        ("commit", event, self._staged_entries(staging))
                    ]
                    for kind, _header, got in index_mod.replay_frames(
                        conn, single_frame
                    ):
                        if kind == "commit":
                            stats = got
            finally:
                staging.unlink(missing_ok=True)
        if stats is None:  # pragma: no cover - framing guarantees the event
            stats = (file_count, total_size)
        return VersionInfo(version_id, name, created_at, stats[0], stats[1])

    def delete(self, version_ref: str) -> None:
        """Delete a version (id or unique name). Payloads survive until gc()."""
        with file_lock(self.paths.lock_path("commit")):
            _, _, last_seq = self._reconcile_locked()
            conn = self._connect()
            version_id = self._resolve_version_id(conn, version_ref)
            seq = last_seq + 1
            event = {
                K_SEQ: seq,
                K_TYPE: "delete",
                K_VERSION: version_id,
                "deleted_at": time.time(),
            }
            append_event(self.paths.log_file, event)
            for _ in index_mod.replay_frames(conn, [("delete", event, None)]):
                pass

    def _reconcile_locked(self):
        # Local alias keeps the locked truncation step explicit at call sites.
        from .log import scan_status
        good_end, clean, last_seq = scan_status(self.paths.log_file)
        if not clean:
            with open(self.paths.log_file, "r+b") as fh:
                fh.truncate(good_end)
                fh.flush()
                os.fsync(fh.fileno())
            last_seq = scan_status(self.paths.log_file)[2]
        return good_end, clean, last_seq

    def _staged_entries(self, staging: Path) -> Iterator[dict]:
        """Yield staged file entries one line at a time (bounded memory)."""
        with open(staging, "rb") as fh:
            for raw in fh:
                yield json.loads(raw.decode("utf-8"))

    # ---------------------------------------------------------------- queries

    def list_versions(self) -> list[VersionInfo]:
        self._catch_up()
        conn = self._connect()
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
        self._catch_up()
        conn = self._connect()
        version_id = self._resolve_version_id(conn, version_ref)
        row = conn.execute(
            "SELECT version_id, name, created_at FROM versions WHERE version_id = ?",
            (version_id,),
        ).fetchone()
        if row is None:  # pragma: no cover - resolve already guarantees this
            raise VersionNotFoundError(version_ref)
        file_count, total_size = index_mod.version_stats(conn, version_id)
        return VersionInfo(
            version_id=row[0],
            name=row[1],
            created_at=float(row[2]),
            file_count=file_count,
            total_size=total_size,
        )

    def iter_files(self, version_ref: str) -> Iterator[FileEntry]:
        """Stream the file entries of one version without fetching all rows."""
        self._catch_up()
        conn = self._connect()
        version_id = self._resolve_version_id(conn, version_ref)
        cursor = conn.execute(
            "SELECT relpath, object_hash, size FROM files "
            "WHERE version_id = ? ORDER BY relpath",
            (version_id,),
        )
        while True:
            rows = cursor.fetchmany(_READ_BATCH)
            if not rows:
                break
            for relpath, digest, size in rows:
                yield FileEntry(path=relpath, hash=digest, size=int(size))

    def list_files(self, version_ref: str) -> list[FileEntry]:
        """Materialized variant of :meth:`iter_files` for small callers/tests."""
        return list(self.iter_files(version_ref))

    # ----------------------------------------------------------------- verify

    def verify(self, version_ref: str | None = None) -> VerifyReport:
        """Check every payload of one version (or all versions).

        Missing or corrupted payloads are reported per affected
        ``version:relative-path``; other versions and intact files remain
        fully usable.  Rows and hashing are streamed in chunks.
        """
        self._catch_up()
        conn = self._connect()
        if version_ref is None:
            version_ids = [r[0] for r in conn.execute(
                "SELECT version_id FROM versions ORDER BY version_id")]
        else:
            version_ids = [self._resolve_version_id(conn, version_ref)]

        report = VerifyReport(checked_versions=0, checked_files=0)
        for version_id in version_ids:
            report.checked_versions += 1
            cursor = conn.execute(
                "SELECT relpath, object_hash FROM files "
                "WHERE version_id = ? ORDER BY relpath",
                (version_id,),
            )
            while True:
                rows = cursor.fetchmany(_READ_BATCH)
                if not rows:
                    break
                for relpath, digest in rows:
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
        self._catch_up()
        conn = self._connect()
        version_id = self._resolve_version_id(conn, version_ref)
        target = Path(target_dir)
        if target.exists() and not target.is_dir():
            raise RestoreTargetError(f"target exists and is not a directory: {target}")
        if target.is_dir() and any(target.iterdir()):
            raise RestoreTargetError(f"target directory is not empty: {target}")
        target.mkdir(parents=True, exist_ok=True)

        report = RestoreReport(version_id=version_id, target=target, restored_files=0)
        cursor = conn.execute(
            "SELECT relpath, object_hash, size FROM files "
            "WHERE version_id = ? ORDER BY relpath",
            (version_id,),
        )
        while True:
            rows = cursor.fetchmany(_READ_BATCH)
            if not rows:
                break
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

        The live-object set is taken from the index's ``refcounts`` table
        after the index has been caught up to the durable log (the index is
        therefore an exact derivative at the GC snapshot), then unioned with
        hashes protected by active pins.  ``flock`` is not re-entrant on a
        single descriptor, so the catch-up (which itself takes the commit
        lock) happens before the GC's own commit-lock section; a final
        watermark re-check inside that section retries if a commit landed in
        between.  The refcount scan and object walk are both streaming.
        """
        with file_lock(self.paths.lock_path("gc")):
            # Catch up first; this acquires/releases the commit lock itself,
            # so it must not run while we already hold that lock.
            self._catch_up()
            with file_lock(self.paths.lock_path("commit")):
                self._reconcile_locked()
                conn = self._connect()
                seq_in_lock = index_mod.get_last_seq(conn)
            log_seq = self._reconcile_locked()[2]
            if seq_in_lock != log_seq:
                # A commit/delete slipped in between; re-run catch-up and
                # re-enter the locked section before computing liveness.
                self._catch_up()
                with file_lock(self.paths.lock_path("commit")):
                    self._reconcile_locked()
                    conn = self._connect()
            protected = set(self._iter_live_hashes(conn))
            from .pins import read_active_pins
            protected |= read_active_pins(self.paths.pins)

            removed = 0
            freed = 0
            kept = 0
            for obj in self._iter_objects():
                digest = f"{obj.parent.name}{obj.name}"
                if digest in protected:
                    kept += 1
                    continue
                try:
                    size = obj.stat().st_size
                    obj.unlink()
                except FileNotFoundError:  # raced another GC / save
                    continue
                removed += 1
                freed += size
            self._prune_empty_buckets()
            swept = self._sweep_tmp()
            return GCReport(
                removed_objects=removed,
                freed_bytes=freed,
                kept_objects=kept,
                swept_tmp_files=swept,
            )

    @staticmethod
    def _iter_live_hashes(conn: sqlite3.Connection) -> Iterator[str]:
        cursor = conn.execute(
            "SELECT object_hash FROM refcounts WHERE refs > 0 ORDER BY object_hash"
        )
        while True:
            rows = cursor.fetchmany(_READ_BATCH)
            if not rows:
                break
            for (object_hash,) in rows:
                yield object_hash

    @staticmethod
    def _live_hashes_from_events(events) -> set[str]:
        """Replay commit/delete events into the live-object hash set.

        Retained as a reference implementation for tests that compare the
        index against a pure log replay.  Memory here is O(live objects),
        which is inherent to the returned set; production GC derives the same
        set directly from the index's ``refcounts`` table instead.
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

    # ---------------------------------------------------------------- rebuild

    def _rebuild_from_log_locked(self) -> int:
        """Rebuild a fresh index while the caller already holds commit lock.

        Used by the crash-recovery path in :meth:`_catch_up`, where the log
        has just been reconciled and no other writer can be appending.  It
        must not take the commit (or rebuild) lock again: ``flock`` on a
        single descriptor is not re-entrant.
        """
        existing = self.paths.list_generations()
        generation = (existing[-1] + 1) if existing else 1
        new_db = self.paths.index_db(generation)
        # build_fresh already streams every durable frame into the new DB.
        index_mod.build_fresh(new_db, iter_frames(self.paths.log_file))
        conn = index_mod.connect_writable(new_db)
        try:
            if index_mod.get_last_seq(conn) != self._reconcile_locked()[2]:  # pragma: no cover
                raise CorruptRepositoryError("crash recovery rebuild lost events")
        finally:
            conn.close()
        index_mod.write_current(self.paths, generation)
        index_mod.prune_generations(self.paths, keep=2)
        if self._conn is not None:
            self._conn.close()
            self._conn = None
            self._gen = None
        self._connect()
        return generation

    def rebuild_index(self) -> int:
        """Rebuild the SQLite index from the event log.

        Online: other processes may keep committing, deleting and running
        GC.  Writes are paused only for the final catch-up, whose work is
        linear in the number of events produced after the bulk build (plus
        fixed overhead).  A process killed at any point leaves only
        disposable files; the previously committed index and all versions
        stay usable.  Both build phases stream the log, so memory stays flat
        even when individual commits contain tens of thousands of files.
        """
        with file_lock(self.paths.lock_path("rebuild")):
            with file_lock(self.paths.lock_path("commit")):
                self._reconcile_locked()
                existing = self.paths.list_generations()
                generation = (existing[-1] + 1) if existing else 1
                new_db = self.paths.index_db(generation)

            # Long phase: build without blocking anyone's writes.
            index_mod.build_fresh(new_db, iter_frames(self.paths.log_file))
            self._rebuild_delay("after_build")

            with file_lock(self.paths.lock_path("commit")):
                # Paused writes: reconcile then replay only the tail, streamed.
                self._reconcile_locked()
                conn = index_mod.connect_writable(new_db)
                try:
                    for _ in index_mod.replay_frames(
                        conn, iter_frames(self.paths.log_file)
                    ):
                        pass
                    applied = index_mod.get_last_seq(conn)
                    if applied != self._reconcile_locked()[2]:  # pragma: no cover
                        raise CorruptRepositoryError("index rebuild lost events")
                finally:
                    conn.close()
                index_mod.write_current(self.paths, generation)
                index_mod.prune_generations(self.paths, keep=2)
            self._rebuild_delay("after_swap")
            # Drop our own stale connection to the previous generation.
            if self._conn is not None:
                self._conn.close()
                self._conn = None
                self._gen = None
            self._connect()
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
        """Walk *src* lazily, validating each regular file as it is reached.

        Directory entries are sorted per directory for deterministic order;
        nothing is accumulated across directories.
        """
        for dirpath, dirnames, filenames in os.walk(src):
            dirnames.sort()
            for name in sorted(filenames):
                abs_path = Path(dirpath) / name
                if abs_path.is_symlink() or not abs_path.is_file():
                    raise SnapshotError(
                        f"only regular files are supported, refusing: {abs_path}"
                    )
                relpath = abs_path.relative_to(src).as_posix()
                self._validate_relpath(relpath)
                yield relpath, abs_path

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
        if self._conn is not None:
            self._conn.close()
            self._conn = None
            self._gen = None

    def __enter__(self) -> "Repository":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
