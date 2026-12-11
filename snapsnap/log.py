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

Two reading styles are provided:

* :func:`scan_log` / :func:`reconcile_log` materialize every event and are
  kept for small logs and for the test-suite;
* :func:`iter_events` / :func:`reconcile_summary` /
  :func:`reconcile_and_iter` stream frames one at a time, so a repository
  whose history is far larger than the process address space can still be
  opened, rebuilt and garbage collected with a flat memory footprint.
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


@dataclass
class LogSummary:
    """Compact, allocation-light result of a full streaming log pass.

    Only scalar bookkeeping is retained, which is all the write path needs
    to allocate the next authoritative sequence number.
    """

    last_seq: int
    event_count: int
    good_end: int
    clean: bool
    #: True when every event seq is a strict, gap-free +1 progression.
    monotonic: bool


def _decode_frame(fh: Any) -> tuple[dict[str, Any] | None, bool]:
    """Read one frame from *fh*.

    Returns ``(event, ok)``; ``ok`` is False at a torn or invalid frame
    (including a truncated header) and ``event`` is None in that case.
    End of file yields ``(None, True)``.
    """
    header = fh.read(_HEADER.size)
    if not header:
        return None, True
    if len(header) < _HEADER.size:
        return None, False
    magic, length, expected_crc = _HEADER.unpack(header)
    if magic != MAGIC or length > MAX_PAYLOAD:
        return None, False
    payload = fh.read(length)
    if len(payload) < length:
        return None, False
    if (zlib.crc32(payload) & 0xFFFFFFFF) != expected_crc:
        return None, False
    try:
        event = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None, False
    if not isinstance(event, dict) or "seq" not in event or "type" not in event:
        return None, False
    return event, True


def iter_events(path: Path) -> Iterator[dict[str, Any]]:
    """Yield valid log events one frame at a time, stopping at a torn tail.

    The file is only opened for reading; no truncation is attempted.  Use
    :func:`reconcile_and_iter` while holding the commit lock when the tail
    must be repaired first.
    """
    try:
        fh = open(path, "rb")
    except FileNotFoundError:
        return
    with fh:
        while True:
            event, ok = _decode_frame(fh)
            if not ok:
                return
            if event is None:
                return
            yield event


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
            event, ok = _decode_frame(fh)
            if not ok:
                clean = False
                break
            if event is None:
                break
            events.append(event)
            good_end = fh.tell()
    return LogScan(events, good_end, clean)


def summarize_log(path: Path) -> LogSummary:
    """Stream the whole log retaining only scalar sequence bookkeeping."""
    last_seq = 0
    expected_seq = 1
    event_count = 0
    good_end = 0
    clean = True
    monotonic = True
    try:
        fh = open(path, "rb")
    except FileNotFoundError:
        return LogSummary(0, 0, 0, True, True)
    with fh:
        while True:
            event, ok = _decode_frame(fh)
            if not ok:
                clean = False
                monotonic = False
                break
            if event is None:
                break
            seq = int(event["seq"])
            if seq != expected_seq:
                monotonic = False
            expected_seq = seq + 1
            last_seq = seq
            event_count += 1
            good_end = fh.tell()
    return LogSummary(last_seq, event_count, good_end, clean, monotonic)


def _truncate_tail(path: Path, good_end: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "r+b") as fh:
        fh.truncate(good_end)
        fh.flush()
        os.fsync(fh.fileno())


def reconcile_log(path: Path) -> LogScan:
    """Truncate a torn tail.  Caller must hold the exclusive commit lock."""
    scan = scan_log(path)
    if not scan.clean:
        _truncate_tail(path, scan.good_end)
    return scan


def reconcile_summary(path: Path) -> LogSummary:
    """Truncate a torn tail, returning only scalar bookkeeping.

    Streaming counterpart of :func:`reconcile_log` for callers that must not
    buffer the whole history.  Caller must hold the exclusive commit lock.
    """
    summary = summarize_log(path)
    if not summary.clean:
        _truncate_tail(path, summary.good_end)
    return summary


def reconcile_and_iter(path: Path) -> Iterator[dict[str, Any]]:
    """Repair the torn tail, then stream every durable event.

    Caller must hold the exclusive commit lock.  Only one frame (plus its
    JSON payload, capped at 512 KiB for a single save) is resident at a
    time, so the pass is bounded in memory regardless of history length.
    """
    summary = reconcile_summary(path)
    if summary.event_count == 0:
        return
    with open(path, "rb") as fh:
        while True:
            event, ok = _decode_frame(fh)
            if not ok or event is None:
                return
            yield event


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
