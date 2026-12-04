"""Local test fixtures and helpers for the snapsnap test-suite."""

from __future__ import annotations

import hashlib
import os
import random
import shutil
from pathlib import Path

# Deterministic pseudo-random source so test runs are reproducible.
RNG = random.Random(20261204)


def make_tree(root: Path, spec: dict[str, int | bytes]) -> dict[str, bytes]:
    """Create *root* containing files described by *spec*.

    ``spec`` maps POSIX relative paths to either an exact bytes payload or
    an integer size, in which case deterministic random bytes are written.
    Returns the same mapping with every value materialized to bytes.
    """
    materialized: dict[str, bytes] = {}
    for relpath, value in spec.items():
        target = root / relpath
        target.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(value, int):
            value = bytes(RNG.randrange(256) for _ in range(value))
        target.write_bytes(value)
        materialized[relpath] = value
    return materialized


def file_sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def walk_files(root: Path) -> dict[str, bytes]:
    out: dict[str, bytes] = {}
    for dirpath, _dirs, files in os.walk(root):
        for name in files:
            p = Path(dirpath) / name
            out[p.relative_to(root).as_posix()] = p.read_bytes()
    return out


def remove_tree(path: Path) -> None:
    shutil.rmtree(path, ignore_errors=True)
