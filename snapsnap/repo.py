"""High-level repository API.

All public operations are safe to call from multiple processes against the
same repository root.  Cross-process ordering comes from three flock-based
locks (commit / rebuild / gc) plus shared-flock leases: transaction pins
protect in-progress backups and read leases protect in-progress read views
(see :class:`ReadView`).  See ``README.md`` for the full guarantee
catalogue.
"""

from __future__ import annotations

import json
import os
import sqlite3
import time
import zlib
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
from .log import MAGIC, MAX_PAYLOAD, LOG_HEADER, append_event, reconcile_log
from .paths import (
    REPO_FORMAT_VERSION,
    RepoPaths,
    file_lock,
    fsync_dir,
)
from .pins import read_active_pins, transaction_pin
from .reads import ReadLease, read_active_read_leases
from .leases import new_lease_id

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
        change while waiting, the connection is reopened first.
        """
        with file_lock(self.paths.lock_path("commit")):
            return self._catch_up_locked()

    def _catch_up_locked(self) -> int:
        """Catch-up variant for callers that already hold the commit lock."""
        self._connect()
        scan = reconcile_log(self.paths.log_file)
        conn = self._connect()  # rebuild may have swapped generations
        index_mod.replay(conn, scan.events)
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
        """
        src = Path(source_dir)
        if not src.is_dir():
            raise SnapshotError(f"source is not a directory: {src}")
        if name is not None:
            self._validate_name(name)

        with transaction_pin(self.paths.pins) as pin:
            entries: list[FileEntry] = []
            sources: dict[str, Path] = {}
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
                sources[digest] = abs_path

            with file_lock(self.paths.lock_path("commit")):
                scan = reconcile_log(self.paths.log_file)
                # Defense in depth: no cooperating GC can remove a pinned
                # payload, but re-materialize anything absent before the
                # commit is recorded so a committed version can never
                # reference a missing object.
                for entry in entries:
                    obj = self.paths.object_path(entry.hash)
                    if not obj.is_file():
                        objects_mod.materialize(
                            self.paths.tmp,
                            self.paths.objects,
                            entry.hash,
                            sources[entry.hash],
                        )
                seq = scan.last_seq + 1
                conn = self._connect()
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
                index_mod.replay(conn, [event])
        return self.get_version(version_id)

    def delete(self, version_ref: str) -> None:
        """Delete a version (id or unique name). Payloads survive until gc()."""
        with file_lock(self.paths.lock_path("commit")):
            reconcile_log(self.paths.log_file)
            conn = self._connect()
            version_id = self._resolve_version_id(conn, version_ref)
            seq = index_mod.get_last_seq(conn) + 1
            event = {
                "seq": seq,
                "type": "delete",
                "version_id": version_id,
                "deleted_at": time.time(),
            }
            append_event(self.paths.log_file, event)
            index_mod.replay(conn, [event])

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
        fully usable.  The whole check runs against one fixed read view, so
        a concurrent commit/delete or an index rebuild cannot change the
        version set or file manifest half-way through.
        """
        with self.read_view(version_ref) as view:
            return view.verify()

    # ---------------------------------------------------------------- restore

    def restore(
        self,
        version_ref: str,
        target_dir: os.PathLike[str] | str,
    ) -> RestoreReport:
        """Restore *version_ref* into the new directory *target_dir*.

        The target must not exist or must be empty.  Files whose payload is
        missing or corrupted are reported and skipped; every intact file is
        materialized with its original relative path and exact bytes.  The
        read view fixes the manifest up front and pins every payload it
        needs, so concurrent deletes, GC runs and index rebuilds cannot
        disturb an in-flight restore.
        """
        with self.read_view(version_ref) as view:
            return view.restore(target_dir)

    # --------------------------------------------------------------- read view

    def read_view(self, version_ref: str | None = None) -> "ReadView":
        """Open a consistent read view fixed at one point in time.

        The view captures the current version set and every selected
        version's file manifest atomically (under the commit lock) and holds
        a read lease over the payload hashes until the view is closed.
        Subsequent saves, deletes, GC runs and index rebuilds do not affect
        the view; new reads open their own view and therefore observe
        deletions immediately.  Use the view as a context manager, or call
        :meth:`ReadView.close` explicitly.
        """
        return ReadView.open(self, version_ref)

    # --------------------------------------------------------------------- gc

    def gc(self) -> GCReport:
        """Free payloads that no committed version, backup or reader uses.

        Two phases keep the commit-lock hold time short, so saves, deletes
        and newly opened read views do not wait for a whole GC round:

        1. a brief locked section reconciles the log and snapshots the event
           stream and every active lease (backup pins + read leases); the
           expensive full log replay and object enumeration then run
           **without** holding any lock;
        2. a second brief locked section replays only the events appended in
           the meantime, re-reads the leases and unlinks the objects that
           are still unprotected.

        Leases are always created inside the commit lock (see
        :class:`ReadView` and :meth:`save`), so every lease protecting a
        payload is necessarily visible in one of the two locked snapshots;
        a payload unlinked in phase 2 therefore had no live version, no
        in-progress backup and no open reader at unlink time.  Stale lease
        files left by killed processes are removed while their directory is
        scanned.
        """
        with file_lock(self.paths.lock_path("gc")):
            # ---- phase 1a: short locked snapshot ------------------------
            with file_lock(self.paths.lock_path("commit")):
                scan = reconcile_log(self.paths.log_file)
                snapshot_end = scan.good_end
                leases_snapshot = (
                    read_active_pins(self.paths.pins)
                    | read_active_read_leases(self.paths.reads)
                )

            # ---- phase 1b: expensive analysis, fully unlocked ----------
            live = self._live_hashes_from_events(scan.events)
            protected_snapshot = live | leases_snapshot
            candidates: list[tuple[Path, str]] = []
            total_objects = 0
            for obj in self._iter_objects():
                total_objects += 1
                digest = f"{obj.parent.name}{obj.name}"
                if digest not in protected_snapshot:
                    candidates.append((obj, digest))
            # Payloads already protected at snapshot time survive the round
            # regardless of what phase 2 decides about the candidates.
            retained_snapshot = total_objects - len(candidates)

            # ---- phase 2: locked finalization ---------------------------
            removed = 0
            freed = 0
            kept = retained_snapshot
            with file_lock(self.paths.lock_path("commit")):
                # Only the frames appended after the phase-1 snapshot can
                # change the answer; replay just that tail.
                tail_events = self._scan_log_tail(snapshot_end)
                live_now = self._live_hashes_from_events(scan.events + tail_events)
                protected_now = (
                    live_now
                    | read_active_pins(self.paths.pins)
                    | read_active_read_leases(self.paths.reads)
                )
                for obj, digest in candidates:
                    if digest in protected_now:
                        kept += 1
                        continue
                    try:
                        size = obj.stat().st_size
                        obj.unlink()
                    except FileNotFoundError:  # raced another GC
                        continue
                    removed += 1
                    freed += size
                self._prune_empty_buckets()

            # Tmp sweep only removes grace-expired crash leftovers and never
            # touches live object payloads, so it needs no commit lock.
            swept = self._sweep_tmp()
            return GCReport(
                removed_objects=removed,
                freed_bytes=freed,
                kept_objects=kept,
                swept_tmp_files=swept,
            )

    def _scan_log_tail(self, offset: int) -> list[dict]:
        """Return complete log frames starting at byte *offset*.

        Frames are immutable once appended, so an append-only tail scan
        needs no lock; the caller holds the commit lock anyway when acting
        on the result.  A torn tail is skipped here and handled by the next
        regular reconcile.
        """
        events: list[dict] = []
        try:
            fh = open(self.paths.log_file, "rb")
        except FileNotFoundError:
            return events
        with fh:
            fh.seek(offset)
            while True:
                header = fh.read(LOG_HEADER.size)
                if not header:
                    break
                if len(header) < LOG_HEADER.size:
                    break
                magic, length, expected_crc = LOG_HEADER.unpack(header)
                if magic != MAGIC or length > MAX_PAYLOAD:
                    break
                payload = fh.read(length)
                if len(payload) < length:
                    break
                if (zlib.crc32(payload) & 0xFFFFFFFF) != expected_crc:
                    break
                try:
                    event = json.loads(payload.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    break
                if not isinstance(event, dict) or "seq" not in event:
                    break
                events.append(event)
        return events

    # ---------------------------------------------------------------- rebuild

    def rebuild_index(self) -> int:
        """Rebuild the SQLite index from the event log.

        Online: other processes may keep committing, deleting and running
        GC.  Writes are paused only for the final catch-up, whose work is
        linear in the number of events produced after the bulk build (plus
        fixed overhead).  A process killed at any point leaves only
        disposable files; the previously committed index and all versions
        stay usable.
        """
        with file_lock(self.paths.lock_path("rebuild")):
            with file_lock(self.paths.lock_path("commit")):
                scan = reconcile_log(self.paths.log_file)
                existing = self.paths.list_generations()
                generation = (existing[-1] + 1) if existing else 1
                new_db = self.paths.index_db(generation)

            # Long phase: build without blocking anyone's writes.
            index_mod.build_fresh(new_db, scan.events)
            self._rebuild_delay("after_build")

            with file_lock(self.paths.lock_path("commit")):
                # Paused writes: reconcile + replay only the tail.
                tail_scan = reconcile_log(self.paths.log_file)
                conn = index_mod.connect_writable(new_db)
                try:
                    index_mod.replay(conn, tail_scan.events)
                    applied = index_mod.get_last_seq(conn)
                    if applied != tail_scan.last_seq:  # pragma: no cover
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
        """Replay commit/delete events into the live-object hash set."""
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
        if self._conn is not None:
            self._conn.close()
            self._conn = None
            self._gen = None

    def __enter__(self) -> "Repository":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class ReadView:
    """An immutable, GC-safe snapshot of the repository's readable state.

    A read view is the single funnel through which :meth:`Repository.verify`
    and :meth:`Repository.restore` obtain both their metadata (the live
    version set and each version's file manifest) and their payloads:

    * the version set and every selected manifest are read inside one
      commit-lock critical section, so they are fixed at exactly the same
      point in time.  A later save/delete or an index-generation swap does
      not change the view — in-flight reads always finish against the
      manifest they started with, while freshly opened views observe
      deletions immediately;
    * while the view is open it holds a read lease over every object hash
      its manifests reference, so concurrent garbage collection cannot
      remove a payload the view still needs.  If the reading process is
      killed, the kernel drops the lease lock and the next GC reclaims the
      payloads that were only kept for that reader.

    The manifest materializes into memory at open time, so payload reads do
    not touch the SQLite index at all: even an index rebuild that prunes the
    generation the view was built from cannot disturb an in-flight read.
    """

    def __init__(
        self,
        repo: "Repository",
        versions: list[VersionInfo],
        manifests: dict[str, list[FileEntry]],
        lease: ReadLease,
    ) -> None:
        self._repo = repo
        self._versions = versions
        self._manifests = manifests
        self._lease = lease
        self._closed = False

    # ------------------------------------------------------------- lifecycle

    @classmethod
    def open(
        cls, repo: "Repository", version_ref: str | None = None
    ) -> "ReadView":
        """Fix a read view at the current point in time."""
        with file_lock(repo.paths.lock_path("commit")):
            repo._catch_up_locked()
            conn = repo._connect()
            # One read transaction makes every metadata query below see the
            # same snapshot; the commit lock additionally guarantees no
            # other process can append events while we build the view.
            conn.execute("BEGIN")
            try:
                if version_ref is None:
                    version_ids = [
                        r[0]
                        for r in conn.execute(
                            "SELECT version_id FROM versions ORDER BY version_id"
                        )
                    ]
                else:
                    version_ids = [repo._resolve_version_id(conn, version_ref)]

                meta = {
                    vid: (name, created_at)
                    for vid, name, created_at in conn.execute(
                        "SELECT version_id, name, created_at FROM versions "
                        "WHERE version_id IN (%s)"
                        % ",".join("?" for _ in version_ids),
                        version_ids,
                    ).fetchall()
                } if version_ids else {}

                manifests: dict[str, list[FileEntry]] = {
                    vid: [] for vid in version_ids
                }
                if version_ids:
                    rows = conn.execute(
                        "SELECT version_id, relpath, object_hash, size FROM files "
                        "WHERE version_id IN (%s) "
                        "ORDER BY version_id, relpath"
                        % ",".join("?" for _ in version_ids),
                        version_ids,
                    ).fetchall()
                    for vid, relpath, digest, size in rows:
                        manifests[vid].append(
                            FileEntry(path=relpath, hash=digest, size=int(size))
                        )
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise

            versions: list[VersionInfo] = []
            for vid in version_ids:
                entries = manifests[vid]
                name, created_at = meta[vid]
                versions.append(
                    VersionInfo(
                        version_id=vid,
                        name=name,
                        created_at=float(created_at),
                        file_count=len(entries),
                        total_size=sum(e.size for e in entries),
                    )
                )

            needed = {entry.hash for entries in manifests.values() for entry in entries}
            # The lease is born inside the same commit-lock section as the
            # manifest snapshot, so GC can never order itself between the two.
            lease = ReadLease(repo.paths.reads, new_lease_id()).acquire()
            lease.update(needed)
        return cls(repo, versions, manifests, lease)

    def close(self) -> None:
        """Release the read lease; payloads are no longer protected."""
        if self._closed:
            return
        self._closed = True
        self._lease.release()

    def __enter__(self) -> "ReadView":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # -------------------------------------------------------- frozen metadata

    @property
    def closed(self) -> bool:
        return self._closed

    def list_versions(self) -> list[VersionInfo]:
        """Versions that were live when the view opened (fixed snapshot)."""
        self._check_open()
        return list(self._versions)

    def get_version(self, version_ref: str) -> VersionInfo:
        self._check_open()
        return self._resolve(version_ref)

    def list_files(self, version_ref: str) -> list[FileEntry]:
        """The fixed file manifest of *version_ref* at view-open time."""
        self._check_open()
        info = self._resolve(version_ref)
        return list(self._manifests[info.version_id])

    # ----------------------------------------------------------------- verify

    def verify(self) -> VerifyReport:
        """Check every payload covered by this view.

        Missing or corrupted payloads are reported per affected
        ``version:relative-path``; intact files remain fully usable.
        """
        self._check_open()
        report = VerifyReport(
            checked_versions=len(self._versions), checked_files=0
        )
        for info in self._versions:
            for entry in self._manifests[info.version_id]:
                report.checked_files += 1
                obj = self._repo.paths.object_path(entry.hash)
                if not obj.is_file():
                    report.errors.append(
                        VerifyFileError(
                            info.version_id, entry.path, entry.hash, "missing"
                        )
                    )
                elif not objects_mod.verify_object(obj, entry.hash):
                    report.errors.append(
                        VerifyFileError(
                            info.version_id, entry.path, entry.hash, "corrupt"
                        )
                    )
        return report

    # ---------------------------------------------------------------- restore

    def restore(
        self, target_dir: os.PathLike[str] | str
    ) -> RestoreReport:
        """Restore the view's single selected version into *target_dir*.

        Only valid for single-version views (the ones :meth:`Repository.restore`
        opens).  The target must not exist or must be empty.  Files whose
        payload is missing or corrupted are reported and skipped; every
        intact file is materialized with its original relative path and
        exact bytes.
        """
        self._check_open()
        if len(self._versions) != 1:
            raise SnapshotError(
                "restore requires a read view over exactly one version"
            )
        info = self._versions[0]
        target = Path(target_dir)
        if target.exists() and not target.is_dir():
            raise RestoreTargetError(
                f"target exists and is not a directory: {target}"
            )
        if target.is_dir() and any(target.iterdir()):
            raise RestoreTargetError(f"target directory is not empty: {target}")
        target.mkdir(parents=True, exist_ok=True)

        report = RestoreReport(
            version_id=info.version_id, target=target, restored_files=0
        )
        for entry in self._manifests[info.version_id]:
            obj = self._repo.paths.object_path(entry.hash)
            if not obj.is_file():
                report.errors.append(
                    VerifyFileError(
                        info.version_id, entry.path, entry.hash, "missing"
                    )
                )
                continue
            out = target / entry.path
            if not Repository._is_within(target, out):  # pragma: no cover
                raise SnapshotError(f"unsafe path in version: {entry.path}")
            out.parent.mkdir(parents=True, exist_ok=True)
            tmp_out = out.parent / f".{out.name}.restore-{os.getpid()}"
            try:
                actual = Repository._copy_payload(obj, tmp_out, entry.hash)
                if actual != entry.hash:
                    report.errors.append(
                        VerifyFileError(
                            info.version_id, entry.path, entry.hash, "corrupt"
                        )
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

    # ------------------------------------------------------------- internals

    def _resolve(self, version_ref: str) -> VersionInfo:
        matches = [
            info
            for info in self._versions
            if info.version_id == version_ref or info.name == version_ref
        ]
        if not matches:
            raise VersionNotFoundError(version_ref)
        if len(matches) > 1:
            raise SnapshotError(f"ambiguous version reference: {version_ref}")
        return matches[0]

    def _check_open(self) -> None:
        if self._closed:
            raise SnapshotError("read view is already closed")
