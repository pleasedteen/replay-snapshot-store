"""Rebuildable SQLite index.

The index is a pure derivative of the event log.  It answers version
queries and tracks object reference counts so garbage collection does not
have to re-read every payload.  Because every table can be reconstructed by
replaying log events, a lost or damaged index is never fatal: maintenance
can rebuild it from repository metadata alone.

All replay paths accept an *iterable* of events and apply them in fixed-size
transactions, so replaying a 32k-file commit keeps the same small memory
footprint as replaying a one-file commit.

Schema
------
``meta``            single-row bookkeeping (last applied event sequence)
``versions``        one row per live version (deleted rows are removed)
``files``           one row per (version, relative path) with its hash/size
``refcounts``       number of live files referencing each object hash
"""

from __future__ import annotations

import os
import sqlite3
from pathlib import Path
from typing import Any, Iterable, Iterator

from .paths import RepoPaths, read_atomic, write_atomic

SCHEMA_VERSION = 1

#: Number of file rows / refcount updates accumulated per SQL transaction.
#: Bounded so even a single very large commit is applied in small chunks.
WRITE_BATCH = 512


def connect_writable(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=30.0, isolation_level=None)
    # WAL lets a second process read while a writer is mid-transaction and
    # keeps the rollback journal small; both processes open the same file.
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=FULL")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA temp_store=MEMORY")
    conn.execute("PRAGMA cache_size=-2048")  # ~2 MiB page cache ceiling
    return conn


def connect_readonly(db_path: Path) -> sqlite3.Connection:
    uri = f"file:{db_path.as_posix()}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=30.0)
    conn.execute("PRAGMA query_only=ON")
    return conn


def create_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS meta (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            schema_version INTEGER NOT NULL,
            last_seq INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS versions (
            version_id TEXT PRIMARY KEY,
            name TEXT,
            created_at REAL NOT NULL
        );
        CREATE UNIQUE INDEX IF NOT EXISTS versions_name_ux
            ON versions(name) WHERE name IS NOT NULL;
        CREATE TABLE IF NOT EXISTS files (
            version_id TEXT NOT NULL,
            relpath TEXT NOT NULL,
            object_hash TEXT NOT NULL,
            size INTEGER NOT NULL,
            PRIMARY KEY (version_id, relpath)
        );
        CREATE INDEX IF NOT EXISTS files_hash_ix ON files(object_hash);
        CREATE TABLE IF NOT EXISTS refcounts (
            object_hash TEXT PRIMARY KEY,
            refs INTEGER NOT NULL
        );
        """
    )
    conn.execute(
        "INSERT OR IGNORE INTO meta(id, schema_version, last_seq) VALUES (1, ?, 0)",
        (SCHEMA_VERSION,),
    )


def get_last_seq(conn: sqlite3.Connection) -> int:
    row = conn.execute("SELECT last_seq FROM meta WHERE id = 1").fetchone()
    return int(row[0]) if row else 0


def apply_event(conn: sqlite3.Connection, event: dict[str, Any]) -> None:
    """Apply one log event inside the caller's already-open transaction."""
    seq = int(event["seq"])
    etype = event["type"]
    if etype == "commit":
        _apply_commit(conn, event)
    elif etype == "delete":
        _apply_delete(conn, event)
    else:
        raise ValueError(f"unknown event type: {etype!r}")
    conn.execute("UPDATE meta SET last_seq = ? WHERE id = 1", (seq,))


def _apply_commit(conn: sqlite3.Connection, event: dict[str, Any]) -> None:
    version_id = event["version_id"]
    conn.execute(
        "INSERT INTO versions(version_id, name, created_at) VALUES (?, ?, ?)",
        (version_id, event.get("name"), float(event["created_at"])),
    )
    files = event["files"]
    for start in range(0, len(files), WRITE_BATCH):
        chunk = files[start:start + WRITE_BATCH]
        conn.executemany(
            "INSERT INTO files(version_id, relpath, object_hash, size) "
            "VALUES (?, ?, ?, ?)",
            [
                (version_id, entry["path"], entry["hash"], int(entry["size"]))
                for entry in chunk
            ],
        )
        conn.executemany(
            "INSERT INTO refcounts(object_hash, refs) VALUES (?, 1) "
            "ON CONFLICT(object_hash) DO UPDATE SET refs = refs + 1",
            [(entry["hash"],) for entry in chunk],
        )


def _apply_delete(conn: sqlite3.Connection, event: dict[str, Any]) -> None:
    version_id = event["version_id"]
    # Stream this version's hashes out of the index in batches instead of
    # fetching the whole file list into memory.
    cursor = conn.execute(
        "SELECT object_hash FROM files WHERE version_id = ?", (version_id,)
    )
    while True:
        rows = cursor.fetchmany(WRITE_BATCH)
        if not rows:
            break
        conn.executemany(
            "UPDATE refcounts SET refs = refs - 1 WHERE object_hash = ?",
            [(object_hash,) for (object_hash,) in rows],
        )
    conn.execute("DELETE FROM refcounts WHERE refs <= 0")
    conn.execute("DELETE FROM files WHERE version_id = ?", (version_id,))
    conn.execute("DELETE FROM versions WHERE version_id = ?", (version_id,))


class _StreamingCommit:
    """Apply one commit event as its file lines are yielded from the log."""

    def __init__(self, conn: sqlite3.Connection, header: dict[str, Any]):
        self.conn = conn
        self.version_id = header["version_id"]
        self._rows: list[tuple[str, str, str, int]] = []
        self._hashes: list[tuple[str]] = []
        self._count = 0
        self._total = 0
        self.conn.execute("BEGIN IMMEDIATE")
        self.conn.execute(
            "INSERT INTO versions(version_id, name, created_at) VALUES (?, ?, ?)",
            (self.version_id, header.get("name"), float(header["created_at"])),
        )

    def add_file(self, entry: dict[str, Any]) -> None:
        self._rows.append(
            (self.version_id, entry["path"], entry["hash"], int(entry["size"]))
        )
        self._hashes.append((entry["hash"],))
        self._count += 1
        self._total += int(entry["size"])
        if len(self._rows) >= WRITE_BATCH:
            self._flush()

    def _flush(self) -> None:
        if not self._rows:
            return
        self.conn.executemany(
            "INSERT INTO files(version_id, relpath, object_hash, size) "
            "VALUES (?, ?, ?, ?)",
            self._rows,
        )
        self.conn.executemany(
            "INSERT INTO refcounts(object_hash, refs) VALUES (?, 1) "
            "ON CONFLICT(object_hash) DO UPDATE SET refs = refs + 1",
            self._hashes,
        )
        self._rows.clear()
        self._hashes.clear()

    def finish(self, seq: int) -> tuple[int, int]:
        self._flush()
        self.conn.execute(
            "UPDATE meta SET last_seq = ? WHERE id = 1", (int(seq),)
        )
        self.conn.execute("COMMIT")
        return self._count, self._total


def replay_frames(
    conn: sqlite3.Connection,
    frames: Iterable[tuple[str, dict[str, Any], Any]],
) -> Iterator[tuple[str, dict[str, Any], tuple[int, int] | None]]:
    """Replay log frames, applying commit file rows as they stream in.

    ``frames`` is the output of :func:`snapsnap.log.iter_frames`: triples of
    ``(kind, header, file_row_iterator)``.  A large commit is applied in one
    streaming transaction whose batches are capped at :data:`WRITE_BATCH`, so
    peak memory is independent of file count.  For each applied event yields
    ``(kind, header, stats)`` with ``stats`` the ``(file_count, total_size)``
    for a commit and ``None`` for a delete.
    """
    last = get_last_seq(conn)
    txn_open = False
    since_commit = 0

    def begin() -> None:
        nonlocal txn_open
        conn.execute("BEGIN IMMEDIATE")
        txn_open = True

    def commit() -> None:
        nonlocal txn_open, since_commit
        conn.execute("COMMIT")
        txn_open = False
        since_commit = 0

    try:
        for kind, header, rows in frames:
            seq = int(header["seq"])
            if seq <= last:
                # Still must drain a commit's row iterator so the underlying
                # log file position advances to the next frame.
                if kind == "commit" and rows is not None:
                    for _ in rows:
                        pass
                continue
            if kind == "commit":
                if txn_open:
                    commit()
                stream = _StreamingCommit(conn, header)
                for entry in rows:
                    stream.add_file(entry)
                stats = stream.finish(seq)
                last = seq
                yield ("commit", header, stats)
            else:
                if not txn_open:
                    begin()
                apply_event(conn, header)
                since_commit += 1
                last = seq
                if since_commit >= WRITE_BATCH:
                    commit()
                yield ("delete", header, None)

        if txn_open:
            commit()
    except Exception:
        if txn_open:
            conn.execute("ROLLBACK")
        raise
    return last


def build_fresh(db_path: Path, frames: Iterable[Any]) -> None:
    """Create a brand-new index by replaying a stream of log frames.

    ``frames`` is the output of :func:`snapsnap.log.iter_frames`; it is
    consumed lazily so building an index for a 32k-file commit keeps the same
    bounded footprint as for a one-file commit.
    """
    if db_path.exists():
        for suffix in ("", "-wal", "-shm"):
            try:
                os.unlink(str(db_path) + suffix)
            except FileNotFoundError:
                pass
    conn = connect_writable(db_path)
    try:
        create_schema(conn)
        for _ in replay_frames(conn, frames):  # drain; summaries not needed
            pass
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        conn.close()


def build_fresh_from_events(db_path: Path, events: Iterable[dict[str, Any]]) -> None:
    """Build an index from materialized event dicts (small logs/tests only)."""
    build_fresh(db_path, _events_as_frames(events))


def _events_as_frames(
    events: Iterable[dict[str, Any]],
) -> Iterator[tuple[str, dict[str, Any], Any]]:
    for event in events:
        kind = event["type"]
        if kind == "commit":
            header = {k: v for k, v in event.items() if k != "files"}
            yield "commit", header, iter(list(event["files"]))
        else:
            yield "delete", event, None


def version_stats(conn: sqlite3.Connection, version_id: str) -> tuple[int, int]:
    """Return ``(file_count, total_size)`` for one version via SQL only."""
    row = conn.execute(
        "SELECT COUNT(*), COALESCE(SUM(size), 0) FROM files WHERE version_id = ?",
        (version_id,),
    ).fetchone()
    return int(row[0]), int(row[1])


def read_current(paths: RepoPaths) -> int | None:
    raw = read_atomic(paths.current)
    if not raw:
        return None
    try:
        return int(raw.decode("ascii").strip())
    except (UnicodeDecodeError, ValueError):
        return None


def write_current(paths: RepoPaths, generation: int) -> None:
    write_atomic(paths.current, str(generation).encode("ascii"))


def current_db_path(paths: RepoPaths) -> Path | None:
    gen = read_current(paths)
    if gen is None:
        return None
    db = paths.index_db(gen)
    if not db.exists():
        return None
    return db


def prune_generations(paths: RepoPaths, keep: int) -> None:
    """Remove old index databases, always keeping the newest *keep* files."""
    gens = paths.list_generations()
    for gen in gens[: max(0, len(gens) - keep)]:
        for suffix in ("", "-wal", "-shm"):
            try:
                os.unlink(str(paths.index_db(gen)) + suffix)
            except FileNotFoundError:
                pass
