"""Append-only, checksummed event log.

The log is the single authoritative source of repository metadata.  Each
record is a self-delimited frame::

    magic (b"SNAP", 4 bytes) | payload length (uint32 BE) |
    payload CRC32 (uint32 BE) | JSON payload (UTF-8)

A process killed mid-write can leave at most one truncated or torn frame at
the tail.  Readers stop at the first invalid frame and callers holding the
commit lock truncate the tail, so torn writes never corrupt committed
records.  All committed frames are fsynced before the corresponding index
transaction completes.

The log is also allowed to be large (hundreds of MiB).  Everything below is
therefore *streaming*: :func:`iter_log` yields one decoded event at a time and
never retains the whole history in memory.  :func:`scan_log` still offers the
convenience list view for callers (and tests) that explicitly want it.
"""

from __future__ import annotations

import json
import os
import struct
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator

MAGIC = b"SNAP"
_HEADER = struct.Struct(">4sII")
MAX_PAYLOAD = 256 * 1024 * 1024  # 256 MiB hard cap keeps torn scans bounded


@dataclass
class LogState:
    """Running state produced while :func:`iter_log` streams a log."""

    #: Byte offset immediately after the last fully valid frame read.
    good_end: int = 0
    #: True when every frame read was complete and valid.
    clean: bool = True
    #: Highest event sequence number seen (0 if none).
    last_seq: int = 0
    #: Number of complete frames decoded.
    count: int = 0


@dataclass
class LogScan:
    """Complete scan result.  Used by callers that need every event."""

    events: list[dict[str, Any]]
    #: Byte offset immediately after the last fully valid frame.
    good_end: int
    #: True when the whole file consists of valid frames (no torn tail).
    clean: bool

    @property
    def last_seq(self) -> int:
        return self.events[-1]["seq"] if self.events else 0


def iter_log(
    path: Path,
    state: LogState | None = None,
    *,
    start_offset: int = 0,
    stop_offset: int | None = None,
) -> Iterator[dict[str, Any]]:
    """Yield events from *path*, one at a time, without buffering the log.

    ``start_offset`` must be the byte offset just past a frame (as reported
    by a previous :class:`LogState`), which makes incremental catch-up cheap.
    ``stop_offset`` bounds the scan to a consistent snapshot prefix that was
    taken while holding the commit lock; the log is append-only, so bytes
    before that offset never change afterwards.

    Iteration stops at the first truncated/invalid frame; *state* then
    describes the valid prefix so a caller holding the commit lock can
    truncate the torn tail.
    """
    if state is None:
        state = LogState()
    try:
        size = os.path.getsize(path)
    except OSError:
        size = 0
    if start_offset < 0 or start_offset > size:
        start_offset = 0
    state.good_end = start_offset
    try:
        fh = open(path, "rb")
    except FileNotFoundError:
        return
    with fh:
        if start_offset:
            fh.seek(start_offset)
        while True:
            start = fh.tell()
            if stop_offset is not None and start >= stop_offset:
                break
            header = fh.read(_HEADER.size)
            if not header:
                break
            if len(header) < _HEADER.size:
                state.clean = False
                break
            magic, length, expected_crc = _HEADER.unpack(header)
            if magic != MAGIC or length > MAX_PAYLOAD:
                state.clean = False
                break
            if stop_offset is not None and start + _HEADER.size + length > stop_offset:
                # A frame crossing the snapshot boundary cannot belong to the
                # locked snapshot; leave it for the next (tail) pass.
                break
            payload = fh.read(length)
            if len(payload) < length:
                state.clean = False
                break
            if (zlib.crc32(payload) & 0xFFFFFFFF) != expected_crc:
                state.clean = False
                break
            try:
                event = json.loads(payload.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                state.clean = False
                break
            if not isinstance(event, dict) or "seq" not in event or "type" not in event:
                state.clean = False
                break
            del payload
            try:
                seq = int(event["seq"])
            except (TypeError, ValueError):
                state.clean = False
                break
            state.count += 1
            if seq > state.last_seq:
                state.last_seq = seq
            state.good_end = fh.tell()
            yield event


def scan_log(path: Path) -> LogScan:
    """Scan *path* and return all readable events as a list.

    A missing or empty log yields an empty, clean scan.  A truncated frame,
    bad magic, length or checksum mismatch ends the scan; the caller may
    truncate the file to ``good_end`` while holding the commit lock.

    Prefer :func:`iter_log` for large logs: this helper necessarily keeps the
    entire event history in memory.
    """
    events: list[dict[str, Any]] = []
    state = LogState()
    for event in iter_log(path, state):
        events.append(event)
    return LogScan(events, state.good_end, state.clean)


def truncate_log(path: Path, good_end: int) -> None:
    """Drop a torn tail; caller holds the exclusive commit lock."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "r+b") as fh:
        fh.truncate(good_end)
        fh.flush()
        os.fsync(fh.fileno())


def reconcile_state(path: Path, *, start_offset: int = 0) -> LogState:
    """Scan *path* (streaming) and truncate a torn tail.

    The caller must hold the exclusive commit lock.  Only the small
    :class:`LogState` is retained, so this is safe for very large logs.
    The repository hot paths instead stream with :func:`iter_log` and call
    :func:`truncate_log` directly when they are already inside the lock.
    """
    state = LogState()
    for _event in iter_log(path, state, start_offset=start_offset):
        pass
    if not state.clean:
        truncate_log(path, state.good_end)
    return state


def reconcile_log(path: Path) -> LogScan:
    """Truncate a torn tail and return the full list view.

    Caller must hold the exclusive commit lock.  Kept for compatibility;
    memory-bounded internal code uses :func:`iter_log`/:func:`truncate_log`.
    """
    scan = scan_log(path)
    if not scan.clean:
        truncate_log(path, scan.good_end)
    return scan


def _frame_for(event: dict[str, Any]) -> bytes:
    payload = json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    crc = zlib.crc32(payload) & 0xFFFFFFFF
    return _HEADER.pack(MAGIC, len(payload), crc) + payload


def append_event(path: Path, event: dict[str, Any]) -> None:
    """Append one framed, fsynced event.  Caller holds the commit lock."""
    path.parent.mkdir(parents=True, exist_ok=True)
    frame = _frame_for(event)
    fd = os.open(str(path), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    try:
        view = memoryview(frame)
        while view:
            written = os.write(fd, view)
            view = view[written:]
        os.fsync(fd)
    finally:
        os.close(fd)
