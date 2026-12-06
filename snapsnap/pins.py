"""Transaction pins for in-progress backups.

A pin protects the payloads of an in-progress backup from garbage
collection.  Semantics rely on ``flock``, which the kernel releases
automatically when a process dies, so a crashed backup can never pin
objects forever:

* the backup process holds a **shared** lock on its pin file for the whole
  backup and lists every hash it has observed or stored inside it;
* garbage collection tries an **exclusive** lock on each pin file.  Failure
  means a live backup owns it and every hash listed there must be retained;
  success means the pin is stale (dead process / leftover file) and is
  removed.

Pins are a thin specialization of the generic flock lease machinery in
:mod:`snapsnap.leases`; read views use the same mechanism under
:mod:`snapsnap.reads`.
"""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from .leases import Lease, new_lease_id, read_active_leases

PIN_SUFFIX = ".pin"


def new_pin_id() -> str:
    # Same shape as every other lease id: pid plus random hex.
    return new_lease_id()


class Pin(Lease):
    """A shared-locked pin file held for the duration of one backup."""

    def __init__(self, pins_dir: Path, pin_id: str):
        super().__init__(pins_dir, pin_id, suffix=PIN_SUFFIX)


def read_active_pins(pins_dir: Path) -> set[str]:
    """Return hashes protected by pins whose owner is still alive.

    Stale pin files (lock acquirable) are deleted.  Malformed lines are
    ignored so a torn pin write can never block garbage collection.
    """
    return read_active_leases(pins_dir, pattern=f"*{PIN_SUFFIX}")


@contextmanager
def transaction_pin(pins_dir: Path) -> Iterator[Pin]:
    pin = Pin(pins_dir, new_pin_id()).acquire()
    try:
        yield pin
    finally:
        pin.release()
