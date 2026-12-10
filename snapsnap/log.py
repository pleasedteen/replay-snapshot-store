"""Append-only, checksummed event log.

The log is the single authoritative source of repository metadata.  Two
on-disk frame generations are readable; fresh writes always use v2.

v1 frame (legacy, kept so pre-upgrade repositories stay readable)::

    magic (b"SNAP", 4 bytes) | payload length (uint32 BE) |
    payload CRC32 (uint32 BE) | JSON payload (UTF-8)

v2 frame (streaming, flat memory regardless of version size)::

    magic (b"SN2", 4 bytes) | frame length (uint32 BE) | frame CRC32 (uint32 BE)
    header line:  {"v":2,"seq":N,"type":"commit", ...metadata...}
    file lines (commit only, one per stored file):
                  {"p": <relpath>, "h": <sha256>, "s": <size>}
    end line:     {"end": true}

Each line is part of the frame and the single frame CRC covers every byte
after the 12-byte header.  A commit only becomes a visible version once its
``end`` line has been read and the whole-frame checksum matches; a process
killed mid-write can leave at most one truncated/torn frame at the tail,
which is discarded.  Readers therefore never observe a half-written seal.

The primary read API is :func:`iter_frames`, which emits file rows one at a
time so resident memory is independent of the number of files in a commit
(tens of thousands of ~600-byte entries, including extended-Unicode paths).
:func:`iter_events` is a thin materializing wrapper for small logs/tests.
"""

from __future__ import annotations

import json
import os
import struct
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator

MAGIC_V1 = b"SNAP"
MAGIC_V2 = b"SN2 "
_HEADER = struct.Struct(">4sII")
MAX_FRAME = 256 * 1024 * 1024  # 256 MiB hard cap keeps torn scans bounded
_READ_CHUNK = 1024 * 1024

#: JSON keys used inside v2 frames (short names keep the log compact).
K_SEQ = "seq"
K_TYPE = "type"
K_VERSION = "version_id"
K_NAME = "name"
K_CREATED = "created_at"
K_DELETED = "deleted_at"
K_PATH = "p"
K_HASH = "h"
K_SIZE = "s"
K_END = "end"


@dataclass
class LogScan:
    """Result of materializing a whole (small) log.  See :func:`scan_log`."""

    events: list[dict[str, Any]]
    #: Byte offset immediately after the last fully valid frame.
    good_end: int
    #: True when the whole file consists of valid frames (no torn tail).
    clean: bool

    @property
    def last_seq(self) -> int:
        return self.events[-1][K_SEQ] if self.events else 0


class _TailError(Exception):
    """Raised internally when a frame is truncated or fails validation."""


# --------------------------------------------------------------------- read


def iter_frames(
    path: Path,
) -> Iterator[tuple[str, dict[str, Any], Iterator[dict[str, Any]] | None]]:
    """Stream durable frames as ``(kind, header, file_row_iterator)``.

    ``kind`` is ``"commit"`` or ``"delete"``.  For a commit,
    ``file_row_iterator`` yields one ``{"path","hash","size"}`` dict at a
    time and must be fully drained before the next frame is read (the
    generator owns the underlying file position).  Delete frames yield
    ``None``.  Scanning stops at the first torn/invalid frame.
    """
    try:
        fh = open(path, "rb")
    except FileNotFoundError:
        return
    with fh:
        while True:
            head = fh.read(_HEADER.size)
            if not head:
                return
            if len(head) < _HEADER.size:
                return
            magic, length, crc = _HEADER.unpack(head)
            if length > MAX_FRAME or magic not in (MAGIC_V1, MAGIC_V2):
                return
            try:
                if magic == MAGIC_V1:
                    yield from _iter_v1(fh, length, crc)
                else:
                    yield from _iter_v2(fh, length, crc)
            except (_TailError, UnicodeDecodeError, json.JSONDecodeError):
                return


def _iter_v1(fh, length: int, crc: int):
    chunks: list[bytes] = []
    remaining = length
    while remaining:
        chunk = fh.read(min(remaining, _READ_CHUNK))
        if not chunk:
            raise _TailError("truncated v1 frame")
        chunks.append(chunk)
        remaining -= len(chunk)
    payload = b"".join(chunks)
    if (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
        raise _TailError("bad v1 crc")
    event = json.loads(payload.decode("utf-8"))
    if not isinstance(event, dict) or K_SEQ not in event or K_TYPE not in event:
        raise _TailError("malformed v1 event")
    etype = event[K_TYPE]
    if etype == "commit":
        header = {k: v for k, v in event.items() if k != "files"}
        yield "commit", header, iter(list(event["files"]))
    elif etype == "delete":
        yield "delete", event, None
    else:
        raise _TailError("unknown v1 event type")


def _iter_v2(fh, length: int, crc: int):
    state = {"remaining": length, "running": 0}

    def read_line() -> dict[str, Any]:
        line = bytearray()
        while True:
            b = fh.read(1)
            if not b:
                raise _TailError("truncated v2 line")
            state["remaining"] -= 1
            state["running"] = zlib.crc32(b, state["running"])
            if b == b"\n":
                break
            line += b
            if len(line) > MAX_FRAME:
                raise _TailError("line too long")
        try:
            obj = json.loads(line.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise _TailError("malformed v2 line") from exc
        if not isinstance(obj, dict):
            raise _TailError("v2 line is not an object")
        return obj

    header = read_line()
    if not isinstance(header.get(K_SEQ), int) or K_TYPE not in header:
        raise _TailError("bad v2 header")
    etype = header[K_TYPE]
    if etype not in ("commit", "delete"):
        raise _TailError("unknown v2 event type")

    if etype == "delete":
        end = read_line()
        if end.get(K_END) is not True or state["remaining"] != 0:
            raise _TailError("bad v2 delete frame")
        if (state["running"] & 0xFFFFFFFF) != crc:
            raise _TailError("bad v2 crc")
        yield "delete", header, None
        return

    def file_rows() -> Iterator[dict[str, Any]]:
        while True:
            line = read_line()
            if line.get(K_END) is True:
                if state["remaining"] != 0:
                    raise _TailError("v2 frame length mismatch")
                if (state["running"] & 0xFFFFFFFF) != crc:
                    raise _TailError("bad v2 crc")
                return
            try:
                yield {
                    "path": line[K_PATH],
                    "hash": line[K_HASH],
                    "size": int(line[K_SIZE]),
                }
            except (KeyError, TypeError, ValueError) as exc:
                raise _TailError("bad v2 file line") from exc

    yield "commit", header, file_rows()


def iter_events(path: Path) -> Iterator[dict[str, Any]]:
    """Yield whole event dicts (commits carry a materialized ``files`` list).

    Convenience for small logs and tests; large production paths use
    :func:`iter_frames` directly.
    """
    for kind, header, rows in iter_frames(path):
        event = dict(header)
        if kind == "commit":
            event["files"] = list(rows)  # type: ignore[arg-type]
        yield event


def _read_frame(fh, magic: bytes, length: int, crc: int):
    """Parse one frame whose 12-byte header has already been consumed."""
    if magic == MAGIC_V1:
        return _iter_v1(fh, length, crc)
    return _iter_v2(fh, length, crc)


def scan_status(path: Path) -> tuple[int, bool, int]:
    """Return ``(good_end_offset, clean, last_seq)`` without buffering rows."""
    good_end = 0
    last_seq = 0
    clean = True
    try:
        fh = open(path, "rb")
    except FileNotFoundError:
        return 0, True, 0
    with fh:
        while True:
            head = fh.read(_HEADER.size)
            if not head:
                break
            if len(head) < _HEADER.size:
                clean = False
                break
            magic, length, crc = _HEADER.unpack(head)
            if length > MAX_FRAME or magic not in (MAGIC_V1, MAGIC_V2):
                clean = False
                break
            try:
                kind, header, rows = next(_read_frame(fh, magic, length, crc))
                if rows is not None:
                    for _ in rows:  # drain: validate every file line + crc
                        pass
            except (_TailError, UnicodeDecodeError, json.JSONDecodeError, StopIteration):
                clean = False
                break
            good_end = fh.tell()
            last_seq = int(header[K_SEQ])
    return good_end, clean, last_seq


def scan_log(path: Path) -> LogScan:
    """Materialize every readable event (convenience for small logs/tests)."""
    events = list(iter_events(path))
    good_end, clean, _ = scan_status(path)
    return LogScan(events, good_end, clean)


# -------------------------------------------------------------------- write


def _dumps(obj: dict[str, Any]) -> bytes:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def write_commit_frame(
    path: Path,
    event: dict[str, Any],
    file_iter: Iterator[dict[str, Any]],
) -> None:
    """Append a v2 commit frame, streaming file lines from *file_iter*.

    The frame is assembled in a temporary file first (reserved header, then
    one line at a time with an incremental CRC), then spliced onto the log
    while the caller holds the commit lock.  Concurrent readers can therefore
    never see a partially copied frame, and resident memory never scales with
    file count.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".frame-{os.getpid()}-{os.urandom(6).hex()}")
    try:
        fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
        try:
            os.write(fd, b"\x00" * _HEADER.size)
            length = 0
            crc = 0

            def feed(line: bytes) -> None:
                nonlocal length, crc
                os.write(fd, line)
                length += len(line)
                crc = zlib.crc32(line, crc)

            header = {
                K_SEQ: int(event[K_SEQ]),
                K_TYPE: "commit",
                K_VERSION: event[K_VERSION],
                K_NAME: event.get(K_NAME),
                K_CREATED: float(event[K_CREATED]),
            }
            feed(_dumps(header) + b"\n")
            for entry in file_iter:
                line = _dumps(
                    {
                        K_PATH: entry["path"],
                        K_HASH: entry["hash"],
                        K_SIZE: int(entry["size"]),
                    }
                )
                feed(line + b"\n")
            feed(_dumps({K_END: True}) + b"\n")

            os.pwrite(fd, _HEADER.pack(MAGIC_V2, length, crc & 0xFFFFFFFF), 0)
            os.fsync(fd)
        finally:
            os.close(fd)
        _splice(tmp, path)
    finally:
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass


def append_event(path: Path, event: dict[str, Any]) -> None:
    """Append one small framed, fsynced v2 event (currently delete events)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    if event[K_TYPE] == "delete":
        body = (
            _dumps(
                {
                    K_SEQ: int(event[K_SEQ]),
                    K_TYPE: "delete",
                    K_VERSION: event[K_VERSION],
                    K_DELETED: float(event[K_DELETED]),
                }
            )
            + b"\n"
            + _dumps({K_END: True})
            + b"\n"
        )
        frame = (
            _HEADER.pack(MAGIC_V2, len(body), zlib.crc32(body) & 0xFFFFFFFF) + body
        )
    else:  # pragma: no cover - commits go through write_commit_frame
        payload = _dumps(event)
        frame = (
            _HEADER.pack(MAGIC_V2, len(payload), zlib.crc32(payload) & 0xFFFFFFFF)
            + payload
        )
    fd = os.open(str(path), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    try:
        view = memoryview(frame)
        while view:
            written = os.write(fd, view)
            view = view[written:]
        os.fsync(fd)
    finally:
        os.close(fd)


def _splice(tmp: Path, dest: Path) -> None:
    """Copy a fully written frame file onto the log, fsynced, then unlink."""
    out_fd = os.open(str(dest), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    try:
        in_fd = os.open(str(tmp), os.O_RDONLY)
        try:
            while True:
                chunk = os.read(in_fd, _READ_CHUNK)
                if not chunk:
                    break
                view = memoryview(chunk)
                while view:
                    written = os.write(out_fd, view)
                    view = view[written:]
        finally:
            os.close(in_fd)
        os.fsync(out_fd)
    finally:
        os.close(out_fd)
