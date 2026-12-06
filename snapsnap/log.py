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
"""

from __future__ import annotations

import json
import os
import struct
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

MAGIC = b"SNAP"
LOG_HEADER = struct.Struct(">4sII")
MAX_PAYLOAD = 256 * 1024 * 1024  # 256 MiB hard cap keeps torn scans bounded


@dataclass
class LogScan:
    """Result of scanning the log from the beginning."""

    events: list[dict[str, Any]]
    #: Byte offset immediately after the last fully valid frame.
    good_end: int
    #: True when the whole file consists of valid frames (no torn tail).
    clean: bool

    @property
    def last_seq(self) -> int:
        return self.events[-1]["seq"] if self.events else 0


def scan_log(path: Path) -> LogScan:
    """Scan *path* and return all readable events.

    A missing or empty log yields an empty, clean scan.  A truncated frame,
    bad magic, length or checksum mismatch ends the scan; the caller may
    truncate the file to ``good_end`` while holding the commit lock.
    """
    events: list[dict[str, Any]] = []
    good_end = 0
    clean = True
    try:
        fh = open(path, "rb")
    except FileNotFoundError:
        return LogScan(events, 0, True)
    with fh:
        while True:
            header = fh.read(LOG_HEADER.size)
            if not header:
                break
            if len(header) < LOG_HEADER.size:
                clean = False
                break
            magic, length, expected_crc = LOG_HEADER.unpack(header)
            if magic != MAGIC or length > MAX_PAYLOAD:
                clean = False
                break
            payload = fh.read(length)
            if len(payload) < length:
                clean = False
                break
            if (zlib.crc32(payload) & 0xFFFFFFFF) != expected_crc:
                clean = False
                break
            try:
                event = json.loads(payload.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                clean = False
                break
            if not isinstance(event, dict) or "seq" not in event or "type" not in event:
                clean = False
                break
            events.append(event)
            good_end = fh.tell()
    return LogScan(events, good_end, clean)


def reconcile_log(path: Path) -> LogScan:
    """Truncate a torn tail.  Caller must hold the exclusive commit lock."""
    scan = scan_log(path)
    if not scan.clean:
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "r+b") as fh:
            fh.truncate(scan.good_end)
            fh.flush()
            os.fsync(fh.fileno())
    return scan


def _frame_for(event: dict[str, Any]) -> bytes:
    payload = json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    crc = zlib.crc32(payload) & 0xFFFFFFFF
    return LOG_HEADER.pack(MAGIC, len(payload), crc) + payload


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
