"""Demonstrate the permanent index/log split once seq numbers collide.

Build the exact on-disk state the buggy write path can leave behind:
  * log has events at seq 1 (commit seed), 2 (commit run-a),
    3 (delete seed, but logged with seq 2), 4 (commit run-b, logged seq 3)
  * the index only applied seq 1..3 *as numbered* so it contains
    run-b only and last_seq=3
Then observe:
  - normal open cannot recover run-a (replay skips seq<=3)
  - rebuild from the log produces a different list (run-a AND run-b)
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
    work = Path(tempfile.mkdtemp(prefix="snapsnap-split-"))
    repo_dir = work / "repo"
    repo = Repository.init(repo_dir)
    repo.close()
    paths = Repository(repo_dir).paths

    seed = {
        "seq": 1, "type": "commit", "version_id": "v0000000001",
        "name": "seed", "created_at": 1.0,
        "files": [{"path": "seed.txt", "hash": "01" * 32, "size": 10}],
    }
    run_a = {
        "seq": 2, "type": "commit", "version_id": "v0000000002",
        "name": "run-a", "created_at": 2.0,
        "files": [{"path": "a.txt", "hash": "02" * 32, "size": 23}],
    }
    # B's delete derived seq from its stale index (last_seq=1) -> reused 2.
    delete_seed = {
        "seq": 2, "type": "delete", "version_id": "v0000000001",
        "deleted_at": 3.0,
    }
    # B's save then took seq 3 (index last_seq 2 + 1).
    run_b = {
        "seq": 3, "type": "commit", "version_id": "v0000000003",
        "name": "run-b", "created_at": 4.0,
        "files": [{"path": "b.txt", "hash": "03" * 32, "size": 31}],
    }
    for ev in (seed, run_a, delete_seed, run_b):
        append_event(paths.log_file, ev)

    print("log:", [(e["seq"], e["type"], e.get("version_id"))
                   for e in scan_log(paths.log_file).events])

    fresh = Repository(repo_dir)
    listed = [v.name for v in fresh.list_versions()]
    conn = sqlite3.connect(current_db_path(fresh.paths))
    idx_seq = conn.execute("SELECT last_seq FROM meta").fetchone()[0]
    conn.close()
    print(f"normal open: list={listed} index_last_seq={idx_seq}")

    fresh.rebuild_index()
    rebuilt = [v.name for v in fresh.list_versions()]
    print("after rebuild:", rebuilt)
    fresh.close()

    ok = listed == rebuilt and "run-a" in listed and "run-b" in listed
    print("RESULT:", "OK" if ok else "BUG REPRODUCED")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
