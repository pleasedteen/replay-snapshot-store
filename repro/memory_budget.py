"""Memory-budget check: open + first correct list under a 64 MiB AS cap.

Builds a repository whose event log is roughly 100 MiB of history.  Each
metadata frame stays well under the 512 KiB per-save ceiling.  Most of the
history consists of versions that were later deleted (as after a GC, their
payloads are gone); only a handful of versions with real, verifiable
payloads survive.

A child process running with RLIMIT_AS=64 MiB must go from interpreter
start to returning the correct list, and must also rebuild the index,
without ever buffering the whole log in memory.
"""

from __future__ import annotations

import json
import os
import resource
import shutil
import subprocess
import sys
import tempfile
import textwrap
import time
from pathlib import Path

ROOT = "/workspace"
CAP = 64 * 1024 * 1024
TARGET_LOG_BYTES = 100 * 1024 * 1024  # ~100 MiB of history
# Keep each synthetic frame bounded (~400 KiB of JSON), under 512 KiB.
FILES_PER_SYNTH_SAVE = 1500
KEEP_LIVE = 3


def _hexdigest(i: int, k: int) -> str:
    return f"{(i * 1000003 + k * 97 + 11):064x}"[:64]


def build_repo(repo_dir: Path, work: Path) -> list[str]:
    """Create a big-log repo; return the names of the few live versions."""
    sys.path.insert(0, ROOT)
    from snapsnap import Repository
    from snapsnap.log import append_event, scan_log
    from tests.fixtures import make_tree

    repo = Repository.init(repo_dir)

    # A few real versions whose payloads exist and must verify byte-for-byte.
    live_names: list[str] = []
    for j in range(KEEP_LIVE):
        src = work / "live"
        shutil.rmtree(src, ignore_errors=True)
        make_tree(src, {
            "real.txt": f"live-{j} bytes".encode() * 8,
            "nested/f.bin": os.urandom(4096),
        })
        info = repo.save(src, name=f"live-{j}")
        live_names.append(info.name)
    repo.close()

    # Append a large, deleted synthetic history directly to the authoritative
    # log. These versions are deleted before the check, so their (fake) hashes
    # never need backing objects; this mirrors a GC'd, long-history repo.
    paths = Repository(repo_dir).paths
    log = paths.log_file
    seq = scan_log(log).last_seq
    i = 0
    while log.stat().st_size < TARGET_LOG_BYTES:
        seq += 1
        version_id = f"v{seq:010d}"
        commit = {
            "seq": seq,
            "type": "commit",
            "version_id": version_id,
            "name": f"hist-{i}",
            "created_at": 1_000_000.0 + i,
            "files": [
                {"path": f"d{k % 16:02d}/f{k:04d}.bin",
                 "hash": _hexdigest(i, k), "size": 256}
                for k in range(FILES_PER_SYNTH_SAVE)
            ],
        }
        append_event(log, commit)
        seq += 1
        append_event(log, {
            "seq": seq, "type": "delete",
            "version_id": version_id, "deleted_at": 2_000_000.0 + i,
        })
        i += 1

    # Refresh the committed index so the on-disk repo is internally consistent
    # before the constrained process opens it (the index itself is small:
    # only the few live versions remain).
    repo = Repository(repo_dir)
    repo.rebuild_index()
    repo.gc()  # remove nothing live; confirms streaming GC at this size
    repo.close()

    stats = {
        "synthetic_versions": i,
        "log_bytes": log.stat().st_size,
        "events": len(scan_log(log).events),
        "live": live_names,
    }
    print(json.dumps(stats))
    return live_names


CHILD = textwrap.dedent("""
    import json, resource, sys
    resource.setrlimit(resource.RLIMIT_AS, ({cap}, {cap}))
    sys.path.insert(0, {root!r})
    from snapsnap import Repository
    from snapsnap.log import summarize_log

    def vm(tag):
        with open("/proc/self/status") as fh:
            for line in fh:
                if line.startswith(("VmPeak", "VmSize", "VmRSS")):
                    print(tag, line.strip(), file=sys.stderr)

    repo = Repository({repo!r})
    versions = repo.list_versions()
    vm("after-list ")
    names = sorted(v.name for v in versions)
    assert names == {expected!r}, names

    gen = repo.rebuild_index()
    vm("after-rebuild ")
    names2 = sorted(v.name for v in repo.list_versions())
    assert names2 == names, (names, names2)
    assert repo.verify().ok
    print(json.dumps({{"generation": gen, "names": names,
                      "log_last_seq": summarize_log(repo.paths.log_file).last_seq}}))
    repo.close()
""")


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="snapsnap-mem-"))
    try:
        repo_dir = work / "repo"
        src_dir = work / "src"
        t0 = time.perf_counter()
        expected = build_repo(repo_dir, src_dir)
        print(f"build took {time.perf_counter() - t0:.1f}s; live={expected}")

        script = CHILD.format(
            cap=CAP, root=ROOT, repo=str(repo_dir), expected=expected
        )
        proc = subprocess.run(
            [sys.executable, "-I", "-c", script],
            capture_output=True, text=True,
        )
        print("--- child stderr (memory) ---")
        print(proc.stderr)
        print("--- child stdout ---")
        print(proc.stdout)
        if proc.returncode != 0:
            print("CHILD FAILED, exit", proc.returncode)
            return 1
        print("RESULT: OK - open + list + rebuild succeeded under 64 MiB RLIMIT_AS")
        return 0
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
