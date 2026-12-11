"""Reproduce index/log divergence after a crash between log and index writes.

The write path appends+fsyncs the log event *before* applying it to the
SQLite index. A kill -9 (or any crash) in that window leaves an event that
is authoritative in the log but absent from the index. The next writer that
calls delete() takes its seq from the index (get_last_seq + 1) instead of
the log, so it collides with the orphaned log event's seq. replay() then
filters by `seq > index_last_seq` and the orphaned commit is skipped
forever: the version disappears from every list, yet a log-only rebuild
brings it back.
"""

from __future__ import annotations

import sqlite3
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, "/workspace")

from snapsnap import Repository
from snapsnap.index import current_db_path
from snapsnap.log import append_event, scan_log
from tests.fixtures import make_tree


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="snapsnap-crash-"))
    repo_dir = work / "repo"

    seed_src = work / "seed"
    make_tree(seed_src, {"seed.txt": b"seed bytes"})
    repo = Repository.init(repo_dir)
    repo.save(seed_src, name="seed")  # seq 1, log and index agree
    repo.close()

    # Simulate process A: it appended+fsynced event seq 2 to the log, then
    # died before applying it to the index.
    paths = Repository(repo_dir).paths
    orphan = {
        "seq": 2,
        "type": "commit",
        "version_id": "v0000000002",
        "name": "run-a",
        "created_at": 1.0,
        "files": [{"path": "a.txt", "hash": "ab" * 32, "size": 23}],
    }
    append_event(paths.log_file, orphan)

    # A long-lived process B opens the repo: _catch_up should notice the log
    # is ahead... check what it actually does.
    process_b = Repository(repo_dir)
    conn = sqlite3.connect(current_db_path(process_b.paths))
    idx_seq = conn.execute("SELECT last_seq FROM meta").fetchone()[0]
    conn.close()
    log_seq = scan_log(paths.log_file).last_seq
    print(f"after open: index last_seq={idx_seq} log last_seq={log_seq}")
    print("B list:", [v.name for v in process_b.list_versions()])

    # B deletes the seed: delete() uses INDEX last_seq + 1 = 2 -> collision.
    process_b.delete("seed")
    process_b.save(work / "b", name="run-b") if (work / "b").exists() else None
    b_src = work / "b-src"
    make_tree(b_src, {"b.txt": b"content saved by process B"})
    info_b = process_b.save(b_src, name="run-b")
    print("B committed:", info_b.version_id)

    scan = scan_log(process_b.paths.log_file)
    print("log events:", [(e["seq"], e["type"], e.get("version_id")) for e in scan.events])

    listed = [v.name for v in process_b.list_versions()]
    print("B list_versions():", listed)

    fresh = Repository(repo_dir)
    fresh_listed = [v.name for v in fresh.list_versions()]
    print("fresh open list_versions():", fresh_listed)

    fresh.rebuild_index()
    rebuilt = [v.name for v in fresh.list_versions()]
    print("after rebuild list_versions():", rebuilt)
    fresh.close()
    process_b.close()

    ok = "run-a" in listed and "run-a" in fresh_listed and rebuilt == fresh_listed
    print("RESULT:", "OK" if ok else "BUG REPRODUCED")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
