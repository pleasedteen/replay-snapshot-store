"""Reproduce the stale-handle seq collision bug.

Scenario from the issue:
  * Process B opens the repo and keeps its connection.
  * A rebuild swaps CURRENT to a new index generation and prunes B's old
    database file (B still holds an open fd to the unlinked file).
  * Process A saves a fully-fsynced version and exits.
  * B then deletes the old version and saves a new one. delete() derives
    its seq from B's stale index (last_seq=1) instead of the authoritative
    log (last_seq=2), so its events reuse seq 2/3 which A already took.
  * Replaying by `seq > last_seq` silently skips A's event; B's list misses
    A's version. A fresh open inherits the broken state too, while a rebuild
    from the log disagrees.
"""

from __future__ import annotations

import sqlite3
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, "/workspace")

from snapsnap import Repository
from snapsnap.index import current_db_path
from snapsnap.log import scan_log
from tests.fixtures import make_tree


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="snapsnap-repro-"))
    repo_dir = work / "repo"

    seed_src = work / "seed"
    make_tree(seed_src, {"seed.txt": b"seed bytes"})
    first = Repository.init(repo_dir)
    first.save(seed_src, name="seed")
    first.close()

    process_b = Repository(repo_dir)  # long-lived handle, index gen 1, seq 1

    # Another process rebuilds the index: CURRENT moves to gen 2 and gen 1
    # is pruned from disk. B's connection still points at the unlinked gen 1.
    rebuilder = Repository(repo_dir)
    rebuilder.rebuild_index()
    rebuilder.close()
    print("CURRENT after rebuild:", current_db_path(process_b.paths).name)
    print("B still bound to generation:", process_b._gen)

    # Process A (brand new handle) saves a complete version and exits.
    process_a = Repository(repo_dir)
    a_src = work / "a-save"
    make_tree(a_src, {"a.txt": b"content saved by process A"})
    info_a = process_a.save(a_src, name="run-a")
    process_a.close()
    print("A committed:", info_a.version_id)

    # B, still on its stale connection, deletes the seed and saves.
    process_b.delete("seed")
    b_src = work / "b-save"
    make_tree(b_src, {"b.txt": b"content saved by process B"})
    info_b = process_b.save(b_src, name="run-b")
    print("B committed:", info_b.version_id)

    listed = {v.name for v in process_b.list_versions()}
    print("B list_versions():", sorted(listed))

    scan = scan_log(process_b.paths.log_file)
    print("log events:", [(e["seq"], e["type"], e.get("version_id")) for e in scan.events])

    fresh = Repository(repo_dir)
    fresh_listed = {v.name for v in fresh.list_versions()}
    print("fresh open list_versions():", sorted(fresh_listed))
    conn = sqlite3.connect(current_db_path(fresh.paths))
    print("fresh index last_seq:", conn.execute("SELECT last_seq FROM meta").fetchone()[0])
    conn.close()

    fresh.rebuild_index()
    rebuilt = {v.name for v in fresh.list_versions()}
    print("after rebuild list_versions():", sorted(rebuilt))
    fresh.close()
    process_b.close()

    ok = True
    if "run-a" not in listed:
        print("BUG: B's list misses run-a (A's committed version)")
        ok = False
    if "run-a" not in fresh_listed:
        print("BUG: fresh open also misses run-a; normal open cannot recover")
        ok = False
    if rebuilt != fresh_listed:
        print("BUG: rebuild", sorted(rebuilt), "!= live index", sorted(fresh_listed))
        ok = False
    print("RESULT:", "OK" if ok else "BUG REPRODUCED")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
