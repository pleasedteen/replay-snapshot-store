"""Rebuildable SQLite index.

The index is a pure derivative of the event log.  It answers version
queries and tracks object reference counts so garbage collection does not
have to re-read every payload.  Because every table can be reconstructed by
replaying log events, a lost or damaged index is never fatal: maintenance
can rebuild it from repository metadata alone.

Schema
------
``meta``            single-row bookkeeping (last applied event sequence)
``versions``        one row per live version (deleted rows are removed)
``files``           one row per (version, relative path) with its hash/size
``refcounts``       number of live files referencing each object hash

Both the incremental catch-up and the from-scratch rebuild accept streaming
event iterators and apply them in fixed-size batches, so replaying a history
much larger than the process address space keeps a flat memory footprint.
"""

from __future__ import annotations

import os
import sqlite3
from pathlib import Path
from typing import Any, Iterable, Iterator

from .errors import CorruptRepositoryError
from .paths import RepoPaths, read_atomic, write_atomic

SCHEMA_VERSION = 1

#: Maximum number of events materialized inside one replay transaction.
#: Together with :data:`REPLAY_MAX_BATCH_BYTES` this bounds resident memory:
#: a single save's metadata stays below 512 KiB, so even the smallest,
#: largest-frame batch can never approach the process address-space budget
#: regardless of total history length.
REPLAY_BATCH = 64
#: Soft cap (~4 MiB) on the estimated size of one in-memory event batch.
REPLAY_MAX_BATCH_BYTES = 4 * 1024 * 1024


def _event_size(event: dict[str, Any]) -> int:
    """Cheap upper-bound estimate of an event's decoded footprint."""
    size = 256
    files = event.get("files")
    if isinstance(files, list):
        # Each file entry is a small dict with a 64-char hash and two ints.
        size += len(files) * 192
    return size


def connect_writable(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=30.0, isolation_level=None)
    conn.execute("PRAGMA journal_mode=DELETE")
    conn.execute("PRAGMA synchronous=FULL")
    conn.execute("PRAGMA foreign_keys=ON")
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
    """Apply one log event inside the caller's transaction."""
    seq = int(event["seq"])
    etype = event["type"]
    if etype == "commit":
        version_id = event["version_id"]
        conn.execute(
            "INSERT INTO versions(version_id, name, created_at) VALUES (?, ?, ?)",
            (version_id, event.get("name"), float(event["created_at"])),
        )
        conn.executemany(
            "INSERT INTO files(version_id, relpath, object_hash, size) "
            "VALUES (?, ?, ?, ?)",
            [
                (version_id, entry["path"], entry["hash"], int(entry["size"]))
                for entry in event["files"]
            ],
        )
        for entry in event["files"]:
            conn.execute(
                "INSERT INTO refcounts(object_hash, refs) VALUES (?, 1) "
                "ON CONFLICT(object_hash) DO UPDATE SET refs = refs + 1",
                (entry["hash"],),
            )
    elif etype == "delete":
        version_id = event["version_id"]
        rows = conn.execute(
            "SELECT object_hash FROM files WHERE version_id = ?", (version_id,)
        ).fetchall()
        for (object_hash,) in rows:
            conn.execute(
                "UPDATE refcounts SET refs = refs - 1 WHERE object_hash = ?",
                (object_hash,),
            )
        conn.execute("DELETE FROM refcounts WHERE refs <= 0")
        conn.execute("DELETE FROM files WHERE version_id = ?", (version_id,))
        conn.execute("DELETE FROM versions WHERE version_id = ?", (version_id,))
    else:
        raise ValueError(f"unknown event type: {etype!r}")
    conn.execute("UPDATE meta SET last_seq = ? WHERE id = 1", (seq,))


def _apply_batch(
    conn: sqlite3.Connection, batch: list[dict[str, Any]], expected_seq: int
) -> int:
    """Apply one contiguous batch; every event must be the exact next seq.

    A duplicate, rewind or gap means the index and the authoritative log have
    diverged (e.g. a legacy writer allocated a sequence number from a stale
    index).  Rather than silently skipping an event and losing a version, the
    divergence is reported so the caller can rebuild from the log.
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        for event in batch:
            seq = int(event["seq"])
            if seq != expected_seq:
                raise CorruptRepositoryError(
                    f"non-contiguous event sequence: expected {expected_seq}, "
                    f"found {seq}; index has diverged from the event log"
                )
            apply_event(conn, event)
            expected_seq = seq + 1
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return expected_seq


def _replay_batched(
    conn: sqlite3.Connection, events: Iterable[dict[str, Any]], start_after: int
) -> int:
    expected_seq = start_after + 1
    last_applied = start_after
    batch: list[dict[str, Any]] = []
    batch_bytes = 0
    for event in events:
        if int(event["seq"]) <= start_after:
            # Valid only for a monotonic stream: prefix the index already has.
            continue
        if batch and (
            len(batch) >= REPLAY_BATCH
            or batch_bytes + _event_size(event) > REPLAY_MAX_BATCH_BYTES
        ):
            expected_seq = _apply_batch(conn, batch, expected_seq)
            last_applied = int(batch[-1]["seq"])
            batch = []
            batch_bytes = 0
        batch.append(event)
        batch_bytes += _event_size(event)
    if batch:
        expected_seq = _apply_batch(conn, batch, expected_seq)
        last_applied = int(batch[-1]["seq"])
    return last_applied


def replay(conn: sqlite3.Connection, events: Iterable[dict[str, Any]]) -> int:
    """Apply events newer than the index's last seq.

    The events must originate from a clean, gap-free monotonic log (the
    repository validates this under the commit lock before calling).  Diverged
    sequence numbers raise :class:`CorruptRepositoryError` instead of being
    silently dropped.
    """
    return _replay_batched(conn, events, get_last_seq(conn))


def replay_stream_tolerant(
    conn: sqlite3.Connection, events: Iterator[dict[str, Any]]
) -> int:
    """Fold events in physical log order, ignoring seq contiguity.

    Legacy repositories may contain duplicate or non-contiguous sequence
    numbers (an old writer once allocated seqs from a stale index).  The log
    is still the authoritative, append-ordered record of what happened, so
    the events are folded in the order they were durably written.  Commit
    events keep their original ``version_id`` and file contents; delete
    events remove whatever the prior physical events established.  ``last_seq``
    ends at the largest seq observed, which keeps subsequent log-sourced seq
    allocation ahead of every historical record.

    Usable both on an empty index (full legacy rebuild) and on a candidate
    index that already holds the bulk-built prefix (tail catch-up).
    """
    last_seq = get_last_seq(conn)
    batch: list[dict[str, Any]] = []
    batch_bytes = 0

    def flush() -> None:
        nonlocal last_seq, batch_bytes
        if not batch:
            return
        conn.execute("BEGIN IMMEDIATE")
        try:
            for event in batch:
                apply_event(conn, event)
                last_seq = max(last_seq, int(event["seq"]))
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
        batch.clear()
        batch_bytes = 0

    for event in events:
        if batch and (
            len(batch) >= REPLAY_BATCH
            or batch_bytes + _event_size(event) > REPLAY_MAX_BATCH_BYTES
        ):
            flush()
        batch.append(event)
        batch_bytes += _event_size(event)
    flush()
    # Record the high-water mark even when the physical last frame had a
    # smaller (colliding) seq, so future appends never reuse a historical id.
    if last_seq:
        conn.execute("UPDATE meta SET last_seq = ? WHERE id = 1", (last_seq,))
    return last_seq


def build_fresh(
    db_path: Path, events: Iterable[dict[str, Any]] = (), tolerant: bool = False
) -> None:
    """Create a brand-new index database containing exactly *events*.

    *tolerant* rebuilds fold events in physical log order regardless of seq
    contiguity (legacy recovery); the default enforces a strict contiguous
    progression and raises on divergence.
    """
    if db_path.exists():
        db_path.unlink()
    conn = connect_writable(db_path)
    try:
        create_schema(conn)
        if tolerant:
            replay_stream_tolerant(conn, iter(events))
        else:
            _replay_batched(conn, iter(events), 0)
        # Defensive hardening before the database becomes a live index.
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        conn.close()


def build_fresh_stream(
    db_path: Path,
    events: Iterator[dict[str, Any]],
    tolerant: bool = False,
) -> None:
    """Streaming variant of :func:`build_fresh` for large histories."""
    build_fresh(db_path, events, tolerant=tolerant)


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
