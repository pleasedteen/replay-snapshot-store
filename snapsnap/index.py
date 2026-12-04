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
"""

from __future__ import annotations

import os
import sqlite3
from pathlib import Path
from typing import Any, Iterable

from .paths import RepoPaths, read_atomic, write_atomic

SCHEMA_VERSION = 1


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


def replay(conn: sqlite3.Connection, events: Iterable[dict[str, Any]]) -> int:
    """Apply a batch of events in one transaction; return the last seq."""
    last = get_last_seq(conn)
    pending = [ev for ev in events if int(ev["seq"]) > last]
    if not pending:
        return last
    conn.execute("BEGIN IMMEDIATE")
    try:
        for event in pending:
            apply_event(conn, event)
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return int(pending[-1]["seq"])


def build_fresh(db_path: Path, events: Iterable[dict[str, Any]]) -> None:
    """Create a brand-new index database containing exactly *events*."""
    if db_path.exists():
        db_path.unlink()
    conn = connect_writable(db_path)
    try:
        create_schema(conn)
        conn.execute("BEGIN IMMEDIATE")
        try:
            for event in events:
                apply_event(conn, event)
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
        # Defensive hardening before the database becomes a live index.
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        conn.close()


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
