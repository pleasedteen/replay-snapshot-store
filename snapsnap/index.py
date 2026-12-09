"""Rebuildable SQLite index.

The index is a pure derivative of the event log.  It answers version
queries and tracks object reference counts so garbage collection does not
have to re-read every payload.  Because every table can be reconstructed by
replaying log events, a lost or damaged index is never fatal: maintenance
can rebuild it from repository metadata alone.

The on-disk schema is normalized so that the repeated 200-character path
lists shared by many versions are stored once in ``path_dict`` and the
64-character hashes once in ``hash_dict``; ``file_rows`` references them by
integer id.  The ``files`` view keeps the historical query shape
(``version_id, relpath, object_hash, size``) so readers and the test suite
keep working unchanged.

Schema
------
``meta``            single-row bookkeeping (last applied event sequence)
``path_dict``       distinct relative paths (deduplicated manifest strings)
``hash_dict``       distinct payload hashes
``versions``        one row per live version (deleted rows are removed)
``file_rows``       one row per (version, position) referencing the dicts
``files``           view joining ``file_rows`` to the dictionaries
``refcounts``       number of live files referencing each object hash
"""

from __future__ import annotations

import os
import sqlite3
from pathlib import Path
from typing import Any, Iterable

from .paths import RepoPaths, read_atomic, write_atomic

SCHEMA_VERSION = 2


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
        CREATE TABLE IF NOT EXISTS path_dict (
            id INTEGER PRIMARY KEY,
            path TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS hash_dict (
            id INTEGER PRIMARY KEY,
            hash TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS versions (
            version_id TEXT PRIMARY KEY,
            name TEXT,
            created_at REAL NOT NULL
        );
        CREATE UNIQUE INDEX IF NOT EXISTS versions_name_ux
            ON versions(name) WHERE name IS NOT NULL;
        CREATE TABLE IF NOT EXISTS file_rows (
            version_id TEXT NOT NULL,
            path_id INTEGER NOT NULL REFERENCES path_dict(id),
            hash_id INTEGER NOT NULL REFERENCES hash_dict(id),
            size INTEGER NOT NULL,
            pos INTEGER NOT NULL,
            PRIMARY KEY (version_id, pos)
        ) WITHOUT ROWID;
        CREATE VIEW IF NOT EXISTS files AS
            SELECT f.version_id AS version_id,
                   p.path       AS relpath,
                   h.hash       AS object_hash,
                   f.size       AS size
            FROM file_rows AS f
            JOIN path_dict AS p ON p.id = f.path_id
            JOIN hash_dict AS h ON h.id = f.hash_id;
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


def _path_id(conn: sqlite3.Connection, path: str) -> int:
    row = conn.execute("SELECT id FROM path_dict WHERE path = ?", (path,)).fetchone()
    if row is not None:
        return int(row[0])
    # All index mutations run inside the commit-lock serialized section (or
    # a fresh bulk build), so find-or-create needs no database-level unique
    # index; omitting it keeps the long shared path strings stored once.
    cur = conn.execute("INSERT INTO path_dict(path) VALUES (?)", (path,))
    return int(cur.lastrowid)


def _hash_id(conn: sqlite3.Connection, digest: str) -> int:
    row = conn.execute("SELECT id FROM hash_dict WHERE hash = ?", (digest,)).fetchone()
    if row is not None:
        return int(row[0])
    cur = conn.execute("INSERT INTO hash_dict(hash) VALUES (?)", (digest,))
    return int(cur.lastrowid)


def _apply_commit(conn: sqlite3.Connection, event: dict[str, Any]) -> None:
    version_id = event["version_id"]
    conn.execute(
        "INSERT INTO versions(version_id, name, created_at) VALUES (?, ?, ?)",
        (version_id, event.get("name"), float(event["created_at"])),
    )
    for pos, entry in enumerate(event["files"]):
        path_id = _path_id(conn, entry["path"])
        hash_id = _hash_id(conn, entry["hash"])
        conn.execute(
            "INSERT INTO file_rows(version_id, path_id, hash_id, size, pos) "
            "VALUES (?, ?, ?, ?, ?)",
            (version_id, path_id, hash_id, int(entry["size"]), pos),
        )
        conn.execute(
            "INSERT INTO refcounts(object_hash, refs) VALUES (?, 1) "
            "ON CONFLICT(object_hash) DO UPDATE SET refs = refs + 1",
            (entry["hash"],),
        )


def _apply_delete(conn: sqlite3.Connection, event: dict[str, Any]) -> None:
    version_id = event["version_id"]
    rows = conn.execute(
        "SELECT h.hash FROM file_rows f JOIN hash_dict h ON h.id = f.hash_id "
        "WHERE f.version_id = ?",
        (version_id,),
    ).fetchall()
    for (object_hash,) in rows:
        conn.execute(
            "UPDATE refcounts SET refs = refs - 1 WHERE object_hash = ?",
            (object_hash,),
        )
    conn.execute("DELETE FROM refcounts WHERE refs <= 0")
    conn.execute("DELETE FROM file_rows WHERE version_id = ?", (version_id,))
    conn.execute("DELETE FROM versions WHERE version_id = ?", (version_id,))


def _apply_snapshot(conn: sqlite3.Connection, event: dict[str, Any]) -> None:
    """Bulk-load a ``compact_snapshot`` frame into an empty candidate index."""
    paths = event["paths"]
    hashes = event["hashes"]
    conn.executemany(
        "INSERT INTO path_dict(id, path) VALUES (?, ?)",
        list(enumerate(paths)),
    )
    conn.executemany(
        "INSERT INTO hash_dict(id, hash) VALUES (?, ?)",
        list(enumerate(hashes)),
    )
    ref_counts: dict[str, int] = {}
    for vrec in event["versions"]:
        version_id = vrec["version_id"]
        conn.execute(
            "INSERT INTO versions(version_id, name, created_at) VALUES (?, ?, ?)",
            (version_id, vrec.get("name"), float(vrec["created_at"])),
        )
        for pos, triple in enumerate(vrec["entries"]):
            path_i, hash_i, size = triple
            digest = hashes[hash_i]
            conn.execute(
                "INSERT INTO file_rows(version_id, path_id, hash_id, size, pos) "
                "VALUES (?, ?, ?, ?, ?)",
                (version_id, int(path_i), int(hash_i), int(size), pos),
            )
            ref_counts[digest] = ref_counts.get(digest, 0) + 1
    conn.executemany(
        "INSERT INTO refcounts(object_hash, refs) VALUES (?, ?)",
        list(ref_counts.items()),
    )


def apply_event(conn: sqlite3.Connection, event: dict[str, Any]) -> None:
    """Apply one log event inside the caller's transaction."""
    seq = int(event["seq"])
    etype = event["type"]
    if etype == "commit":
        _apply_commit(conn, event)
    elif etype == "delete":
        _apply_delete(conn, event)
    elif etype == "compact_snapshot":
        _apply_snapshot(conn, event)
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
        # Rebuild the file without free pages left by insert/delete cycles
        # so the candidate index already carries its compact footprint.
        conn.execute("VACUUM")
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
        for suffix in ("", "-wal", "-shm", "-journal"):
            try:
                os.unlink(str(paths.index_db(gen)) + suffix)
            except FileNotFoundError:
                pass


def prune_index_dir(paths: RepoPaths, keep_generation: int) -> None:
    """Remove every index artifact except the live *keep_generation* DB.

    Unlike :func:`prune_generations` this also sweeps SQLite journal/WAL
    sidecars of superseded generations and atomic-pointer temp files left
    by a killed rebuild, so a finished compaction leaves the smallest
    possible on-disk footprint.
    """
    index_dir = paths.index_dir
    if not index_dir.is_dir():
        return
    keep_db = paths.index_db(keep_generation)
    for entry in list(index_dir.iterdir()):
        if not entry.is_file():
            continue
        name = entry.name
        if name == keep_db.name:
            continue
        if name.startswith("index-"):
            # Main DB of another generation, or a sidecar (-wal/-shm/
            # -journal) of any generation (including the kept one).
            try:
                entry.unlink()
            except FileNotFoundError:
                pass
        elif name.startswith(".CURRENT.tmp-"):
            try:
                entry.unlink()
            except FileNotFoundError:
                pass
