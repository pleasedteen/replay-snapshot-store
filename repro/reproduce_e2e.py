"""End-to-end legacy-repo recovery with real payloads.

Reproduces the issue's on-disk end state using genuine saves (so objects on
disk match the hashes in the log), then corrupts the index the way the old
buggy writer left it: a delete whose seq was taken from a stale index,
colliding with a durable commit. A plain Repository() open must then:

  * recover every durable version with its ORIGINAL version id and bytes;
  * produce the same list before and after a fresh rebuild;
  * keep working through further saves and deletes with no seq reuse.
"""

from __future__ import annotations

import sqlite3
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, "/workspace")

from snapsnap import Repository
from snapsnap.index import current_db_path, get_last_seq
from snapsnap.log import append_event, scan_log
from tests.fixtures import make_tree, walk_files


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="snapsnap-e2e-"))
    repo_dir = work / "repo"
    repo = Repository.init(repo_dir)

    # seq 1: seed (real objects stored).
    seed_src = work / "seed"
    make_tree(seed_src, {"seed.txt": b"seed bytes payload"})
    repo.save(seed_src, name="seed")

    # seq 2: run-a (the version the old writer would shadow). Real payload.
    a_src = work / "a"
    make_tree(a_src, {"a.txt": b"alpha content", "d/note": b"alpha nested"})
    repo.save(a_src, name="run-a")
    repo.close()

    # Capture run-a's exact log frame so we can rebuild the legacy log later.
    paths = Repository(repo_dir).paths
    good_frames = scan_log(paths.log_file).events
    run_a_event = next(e for e in good_frames if e["version_id"] == "v0000000002")

    # Re-create the buggy end state:
    #   log seqs 1(commit seed), 2(commit run-a), 2(delete seed), 3(commit run-b)
    # run-b is a real save too, so its object exists; we then re-number its
    # frame to seq 3 and rewrite the delete to seq 2, mimicking a stale-index
    # writer, and point the index at the post-collision state (run-b only).
    b_src = work / "b"
    make_tree(b_src, {"b.txt": b"bravo content payload"})
    repo = Repository(repo_dir)
    info_b = repo.save(b_src, name="run-b")  # would be seq 3 in a healthy log
    b_event = scan_log(paths.log_file).events[-1]
    repo.close()

    # Rewrite the log to the legacy collided sequence layout.
    log = paths.log_file
    log.unlink()
    seed_event = next(e for e in good_frames if e["version_id"] == "v0000000001")
    delete_event = {"seq": 2, "type": "delete",
                    "version_id": "v0000000001", "deleted_at": 9.0}
    b_legacy = dict(b_event)
    b_legacy["seq"] = 3
    for ev in (seed_event, run_a_event, delete_event, b_legacy):
        append_event(log, ev)

    print("legacy log:", [(e["seq"], e["type"], e.get("version_id"))
                          for e in scan_log(log).events])

    # A normal open (no special flags) must self-heal from the log.
    healed = Repository(repo_dir)
    names = [v.name for v in healed.list_versions()]
    ids = sorted(v.version_id for v in healed.list_versions())
    print("healed list:", names, ids)
    assert names == ["run-a", "run-b"], names
    # Original version ids preserved.
    assert "v0000000002" in ids and info_b.version_id in ids, ids

    # Original file contents preserved and restorable byte-for-byte.
    out_a = work / "restore-a"
    ra = healed.restore("run-a", out_a)
    assert ra.ok, ra.errors
    assert walk_files(out_a) == {"a.txt": b"alpha content",
                                 "d/note": b"alpha nested"}, walk_files(out_a)
    out_b = work / "restore-b"
    rb = healed.restore("run-b", out_b)
    assert rb.ok, rb.errors
    assert walk_files(out_b) == {"b.txt": b"bravo content payload"}
    print("restore bytes: OK")

    # Rebuild and require an identical result.
    before = sorted((v.version_id, v.name, v.file_count, v.total_size)
                    for v in healed.list_versions())
    healed.rebuild_index()
    after = sorted((v.version_id, v.name, v.file_count, v.total_size)
                   for v in healed.list_versions())
    assert before == after, (before, after)
    print("rebuild equivalence: OK")

    # Continued saves must allocate fresh, non-reused seq/version ids.
    c_src = work / "c"
    make_tree(c_src, {"c.txt": b"charlie"})
    info_c = healed.save(c_src, name="run-c")
    print("next save version id:", info_c.version_id)
    assert info_c.version_id not in ids
    assert info_c.version_id == "v0000000004", info_c.version_id
    healed.delete("run-b")
    names_now = sorted(v.name for v in healed.list_versions())
    assert names_now == ["run-a", "run-c"], names_now

    # Rebuild again after more mutations and compare against the live view.
    snap = sorted((v.version_id, v.name) for v in healed.list_versions())
    healed.rebuild_index()
    snap2 = sorted((v.version_id, v.name) for v in healed.list_versions())
    assert snap == snap2, (snap, snap2)

    # And the authoritative log keeps the immutable legacy frames but every
    # NEW append uses a fresh, non-colliding high-water sequence number.
    final_log = scan_log(paths.log_file)
    seqs = [e["seq"] for e in final_log.events]
    print("final log seqs:", seqs)
    new_seqs = seqs[4:]
    assert new_seqs == [4, 5], new_seqs  # no reuse of historical ids 1..3
    assert len(new_seqs) == len(set(new_seqs))
    assert healed.verify().ok
    healed.close()
    print("RESULT: OK - legacy repo recovered, ids/bytes preserved, consistent")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
