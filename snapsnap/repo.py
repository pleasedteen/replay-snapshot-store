"""High-level repository API.

All public operations are safe to call from multiple processes against the
same repository root.  Cross-process ordering comes from three flock-based
locks (commit / rebuild / gc) plus shared-lock transaction pins; see
``README.md`` for the full guarantee catalogue.

Sequence numbers are always allocated from the authoritative event log
(never from the derived index), and every index update is checked for a
strict contiguous progression.  A legacy repository whose index has
diverged from its log is healed automatically on open by rebuilding from
the log, which preserves the original version ids and file contents.
All history-scanning paths stream frames in fixed-size batches, so opening
or rebuilding a repository keeps a flat memory footprint regardless of the
total log size.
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
    append_event,
    reconcile_and_iter,
    reconcile_summary,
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
        index_mod.build_fresh(paths.index_db(1), [])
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
        change while waiting, the connection is reopened first.  Sequence
        numbers are validated against the authoritative log: any gap,
        duplicate or rewind means a legacy writer left the index behind, so
        the index is rebuilt from the log instead of silently dropping the
        affected (fully durable) versions.
        """
        with file_lock(self.paths.lock_path("commit")):
            # Reconcile a torn tail and learn the log's scalar position
            # without buffering any event payloads.
            summary = reconcile_summary(self.paths.log_file)
            conn = self._connect()  # rebuild may have swapped generations
            index_last = index_mod.get_last_seq(conn)
            if not summary.monotonic or index_last > summary.last_seq:
                # Unrepairable by appending: rebuild from the log.  A legacy
                # non-monotonic log is folded in physical commit order.
                self._rebuild_locked(tolerant=not summary.monotonic)
                conn = self._connect()
                return index_mod.get_last_seq(conn)
            if index_last == summary.last_seq:
                return index_last
            try:
                index_mod.replay(
                    conn,
                    self._events_after(index_last),
                )
            except CorruptRepositoryError:
                # Defensive: monotonic log but application still disagreed.
                self._rebuild_locked()
                conn = self._connect()
            return index_mod.get_last_seq(conn)

    def _events_after(self, start_after: int) -> Iterator[dict]:
        """Stream durable events whose seq exceeds *start_after*."""
        for event in reconcile_and_iter(self.paths.log_file):
            if int(event["seq"]) > start_after:
                yield event

    def _rebuild_locked(self, tolerant: bool = False) -> None:
        """Rebuild while the caller already holds the commit lock.

        Uses a distinct generation and swaps CURRENT atomically, mirroring
        the public rebuild path without re-entering the commit lock.  When
        *tolerant* is set, events are folded in physical log order even if
        their sequence numbers are not contiguous (legacy recovery).
        """
        existing = self.paths.list_generations()
        generation = (existing[-1] + 1) if existing else 1
        new_db = self.paths.index_db(generation)
        index_mod.build_fresh_stream(
            new_db,
            reconcile_and_iter(self.paths.log_file),
            tolerant=tolerant,
        )
        index_mod.write_current(self.paths, generation)
        index_mod.prune_generations(self.paths, keep=2)
        if self._conn is not None:
            self._conn.close()
            self._conn = None
            self._gen = None
        self._connect()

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
            entries: list[FileEntry] = []
            for relpath, abs_path in self._iter_source_files(src):
                digest = objects_mod.hash_file(abs_path)
                # Pin before the object exists, so GC always sees the hash.
                pin.add(digest)
                objects_mod.materialize(
                    self.paths.tmp, self.paths.objects, digest, abs_path
                )
                entries.append(
                    FileEntry(
                        path=relpath,
                        hash=digest,
                        size=abs_path.stat().st_size,
                    )
                )

            with file_lock(self.paths.lock_path("commit")):
                # The log is the sole authority for the next sequence; this
                # stays correct even if a stale index lags behind it.
                summary = reconcile_summary(self.paths.log_file)
                seq = summary.last_seq + 1
                conn = self._connect()
                index_last = index_mod.get_last_seq(conn)
                if not summary.monotonic or index_last > summary.last_seq:
                    self._rebuild_locked(tolerant=not summary.monotonic)
                    conn = self._connect()
                    index_last = index_mod.get_last_seq(conn)
                if name is not None and self._name_exists(conn, name):
                    raise VersionExistsError(f"version name already exists: {name}")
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
                try:
                    index_mod.replay(conn, iter((event,)))
                except CorruptRepositoryError:
                    self._rebuild_locked()
        return self.get_version(version_id)

    def delete(self, version_ref: str) -> None:
        """Delete a version (id or unique name). Payloads survive until gc()."""
        with file_lock(self.paths.lock_path("commit")):
            # Allocate the sequence from the log, exactly like save(), so a
            # stale index can never make a delete reuse an existing seq and
            # shadow a durable commit.
            summary = reconcile_summary(self.paths.log_file)
            conn = self._connect()
            index_last = index_mod.get_last_seq(conn)
            if not summary.monotonic or index_last > summary.last_seq:
                self._rebuild_locked(tolerant=not summary.monotonic)
                conn = self._connect()
                index_last = index_mod.get_last_seq(conn)
            version_id = self._resolve_version_id(conn, version_ref)
            seq = summary.last_seq + 1
            event = {
                "seq": seq,
                "type": "delete",
                "version_id": version_id,
                "deleted_at": time.time(),
            }
            append_event(self.paths.log_file, event)
            try:
                index_mod.replay(conn, iter((event,)))
            except CorruptRepositoryError:
                self._rebuild_locked()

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
        self._catch_up()
        conn = self._connect()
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
            rows = conn.execute(
                "SELECT relpath, object_hash FROM files "
                "WHERE version_id = ? ORDER BY relpath",
                (version_id,),
            ).fetchall()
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

        The live-object set is derived by streaming the authoritative log
        (never from the index, which may be stale mid-rebuild) and unioned
        with hashes protected by active transaction pins.  The log pass keeps
        only per-hash reference counts for *live* versions, so its memory use
        is bounded by the current live set rather than the full history.
        """
        with file_lock(self.paths.lock_path("gc")):
            # Reconcile a torn tail while holding the commit lock so the
            # snapshot below is based on all durable events.
            with file_lock(self.paths.lock_path("commit")):
                events = reconcile_and_iter(self.paths.log_file)
                live = self._live_hashes_from_events(events)
            from .pins import read_active_pins

            protected = live | read_active_pins(self.paths.pins)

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

    # ---------------------------------------------------------------- rebuild

    def rebuild_index(self) -> int:
        """Rebuild the SQLite index from the event log.

        Online: other processes may keep committing, deleting and running
        GC.  Writes are paused only for the final catch-up, whose work is
        linear in the number of events produced after the bulk build (plus
        fixed overhead).  A process killed at any point leaves only
        disposable files; the previously committed index and all versions
        stay usable.

        The whole replay streams frames in fixed-size batches, so a history
        far larger than the process address space rebuilds with a flat,
        small resident footprint.
        """
        with file_lock(self.paths.lock_path("rebuild")):
            with file_lock(self.paths.lock_path("commit")):
                summary = reconcile_summary(self.paths.log_file)
                existing = self.paths.list_generations()
                generation = (existing[-1] + 1) if existing else 1
                new_db = self.paths.index_db(generation)

            # Long phase: build without blocking anyone's writes.  The
            # iterator and the batched replay never buffer the whole log.
            # A legacy non-monotonic log is folded in physical commit order.
            index_mod.build_fresh_stream(
                new_db,
                reconcile_and_iter(self.paths.log_file),
                tolerant=not summary.monotonic,
            )
            self._rebuild_delay("after_build")

            with file_lock(self.paths.lock_path("commit")):
                # Paused writes: reconcile, then replay only the tail events
                # the bulk build did not see.
                tail = reconcile_summary(self.paths.log_file)
                conn = index_mod.connect_writable(new_db)
                try:
                    applied = index_mod.get_last_seq(conn)
                    if applied != tail.last_seq:
                        if tail.monotonic:
                            # Strict contiguous replay of newer seqs only.
                            index_mod.replay(
                                conn, self._events_after(applied)
                            )
                        else:
                            # Legacy log: fold remaining frames in physical
                            # order, skipping the prefix the bulk build has.
                            index_mod.replay_stream_tolerant(
                                conn, self._tail_events(applied)
                            )
                        applied = index_mod.get_last_seq(conn)
                    if applied < tail.last_seq:  # pragma: no cover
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

    def _tail_events(self, applied: int) -> Iterator[dict]:
        """Stream durable events produced after seq *applied*.

        For a non-monotonic (legacy) log, a high-water seq comparison cannot
        identify already-applied frames, so a monotonically increasing
        *applied* counter is passed in by the tolerant replayer instead.
        """
        for event in reconcile_and_iter(self.paths.log_file):
            if int(event["seq"]) > applied:
                yield event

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
    def _live_hashes_from_events(events: Iterator[dict]) -> set[str]:
        """Replay commit/delete events into the live-object hash set.

        Accepts a streaming iterator.  Only the files of currently live
        versions and a per-hash reference count are retained, so memory is
        bounded by the live set even when the log spans a long history of
        deleted versions.
        """
        counts: dict[str, int] = {}
        live_files: dict[str, list[dict]] = {}
        for event in events:
            if event["type"] == "commit":
                files = event["files"]
                live_files[event["version_id"]] = files
                for entry in files:
                    digest = entry["hash"]
                    counts[digest] = counts.get(digest, 0) + 1
            elif event["type"] == "delete":
                for entry in live_files.pop(event["version_id"], ()):
                    digest = entry["hash"]
                    remaining = counts.get(digest, 0) - 1
                    if remaining <= 0:
                        counts.pop(digest, None)
                    else:
                        counts[digest] = remaining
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
        if self._conn is not None:
            self._conn.close()
            self._conn = None
            self._gen = None

    def __enter__(self) -> "Repository":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
