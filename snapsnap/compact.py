"""Log compaction / manifest deduplication.

The event log is the single authoritative metadata store.  On a repository
whose versions repeatedly archive the same directory tree, every commit
frame repeats the full relative-path list and every deleted version keeps
its manifest forever.  A rebuild can therefore *fold* the whole event stream
into one ``compact_snapshot`` frame that stores:

* one global dictionary of distinct relative paths (the shared 200-char
  path set is stored once instead of once per version);
* one global dictionary of distinct payload hashes;
* one compact per-version list of ``[path_index, hash_index, size]``
  triples referencing those dictionaries, preserving the original
  ``version_id`` (``v0000000001`` style) and every file's path/bytes
  coordinates.

The compact frame is still an ordinary checksummed ``SNAP`` log frame, so
the existing torn-tail scanning, CRC verification and append protocol keep
working.  Everything a query index would answer is reconstructible from
this frame alone; the SQLite index remains a pure derivative.
"""

from __future__ import annotations

import os
import uuid
from pathlib import Path
from typing import Any

from .log import _frame_for
from .paths import fsync_dir

COMPACT_TYPE = "compact_snapshot"
COMPACT_FORMAT = "snapsnap-compact/1"

#: File-name prefix for temp files used while replacing the log atomically.
COMPACT_TMP_PREFIX = ".append.log.compact-"


def build_snapshot_event(seq: int, versions: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """Build the compact snapshot event for the live state at *seq*.

    *versions* maps ``version_id`` to a record with keys
    ``name``, ``created_at`` and ``files`` (list of
    ``{"path", "hash", "size"}``).
    """
    paths = sorted({entry["path"] for rec in versions.values() for entry in rec["files"]})
    hashes = sorted({entry["hash"] for rec in versions.values() for entry in rec["files"]})
    path_index = {path: i for i, path in enumerate(paths)}
    hash_index = {digest: i for i, digest in enumerate(hashes)}

    encoded_versions: list[dict[str, Any]] = []
    for version_id in sorted(versions):
        rec = versions[version_id]
        entries = [
            [
                path_index[entry["path"]],
                hash_index[entry["hash"]],
                int(entry["size"]),
            ]
            for entry in rec["files"]
        ]
        encoded_versions.append(
            {
                "version_id": version_id,
                "name": rec.get("name"),
                "created_at": float(rec["created_at"]),
                "entries": entries,
            }
        )

    return {
        "seq": int(seq),
        "type": COMPACT_TYPE,
        "format": COMPACT_FORMAT,
        "paths": paths,
        "hashes": hashes,
        "versions": encoded_versions,
    }


def snapshot_to_versions(event: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Expand a compact snapshot event back into ordinary version records."""
    paths = event["paths"]
    hashes = event["hashes"]
    versions: dict[str, dict[str, Any]] = {}
    for vrec in event.get("versions", []):
        files = []
        for triple in vrec["entries"]:
            path_i, hash_i, size = triple
            files.append(
                {
                    "path": paths[path_i],
                    "hash": hashes[hash_i],
                    "size": int(size),
                }
            )
        versions[vrec["version_id"]] = {
            "name": vrec.get("name"),
            "created_at": float(vrec["created_at"]),
            "files": files,
        }
    return versions


def reduce_state(events: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Replay events into the current live-version state.

    A ``compact_snapshot`` frame replaces the whole state (it is a full
    point-in-time image); ordinary commit/delete frames then mutate it.
    The returned mapping is keyed by original ``version_id``.
    """
    versions: dict[str, dict[str, Any]] = {}
    for event in events:
        etype = event.get("type")
        if etype == COMPACT_TYPE:
            versions = snapshot_to_versions(event)
        elif etype == "commit":
            versions[event["version_id"]] = {
                "name": event.get("name"),
                "created_at": event["created_at"],
                "files": list(event["files"]),
            }
        elif etype == "delete":
            versions.pop(event["version_id"], None)
        # Unknown frame types are ignored by the state reducer; the index
        # layer still rejects genuinely unknown event types on replay.
    return versions


def live_hash_set(events: list[dict[str, Any]]) -> set[str]:
    """Return the set of payload hashes referenced by the live state."""
    state = reduce_state(events)
    return {entry["hash"] for rec in state.values() for entry in rec["files"]}


def write_compacted_log(log_file: Path, snapshot_event: dict[str, Any]) -> None:
    """Replace *log_file* with a single-frame compacted log atomically.

    The new frame is fully written and fsynced to a temp file in the log
    directory before ``os.replace``; the directory is fsynced afterwards.
    A process killed before the rename leaves only a disposable temp file
    and the previous authoritative log untouched.
    """
    log_dir = log_file.parent
    log_dir.mkdir(parents=True, exist_ok=True)
    frame = _frame_for(snapshot_event)
    tmp = log_dir / f"{COMPACT_TMP_PREFIX}{os.getpid()}-{uuid.uuid4().hex}.tmp"
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        view = memoryview(frame)
        while view:
            written = os.write(fd, view)
            view = view[written:]
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, log_file)
    fsync_dir(log_dir)
    try:
        os.unlink(tmp)
    except FileNotFoundError:
        pass


def cleanup_compact_temp_files(log_dir: Path) -> int:
    """Remove disposable temp files left by a killed compaction attempt."""
    if not log_dir.is_dir():
        return 0
    removed = 0
    for tmp in log_dir.glob(f"{COMPACT_TMP_PREFIX}*"):
        try:
            if tmp.is_file():
                tmp.unlink()
                removed += 1
        except FileNotFoundError:
            continue
    return removed
