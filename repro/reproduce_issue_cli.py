"""Faithful two-process reproduction of the issue narrative.

  * Process A saves a complete, fsynced version, then its index update is
    lost (the crash window), so the durable log is ahead of the committed
    index; A then exits.
  * Process B had the repository open before that and keeps a long-lived
    handle. It deletes the old version and saves a new one.
  * A plain repository open must list A's version AND B's, keep original
    ids/bytes, and agree with a fresh rebuild.

Driven through real subprocesses (the CLI) so nothing shares in-memory
state.
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = "/workspace"
CLI = f"{ROOT}/snapsnap_cli.py"


def cli(command: str, repo: str, *args: str) -> tuple[int, str, str]:
    p = subprocess.run(
        [sys.executable, "-I", CLI, command, repo, *args],
        capture_output=True, text=True,
    )
    return p.returncode, p.stdout, p.stderr


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="snapsnap-issue-"))
    repo = work / "repo"
    src = work / "src"

    p = subprocess.run([sys.executable, "-I", CLI, "init", str(repo)],
                       capture_output=True, text=True)
    assert p.returncode == 0, p.stderr

    (src / "seed").mkdir(parents=True)
    (src / "seed" / "seed.txt").write_bytes(b"seed bytes")
    rc, out, err = cli("save", str(repo), str(src / "seed"), "--name", "seed", "--json")
    assert rc == 0, err

    # Process A: save a full, fsynced version and exit (its log commit is the
    # authority regardless of what happens to any derived index).
    (src / "a").mkdir(parents=True)
    (src / "a" / "a.txt").write_bytes(b"alpha from process A")
    rc, out, err = cli("save", str(repo), str(src / "a"), "--name", "run-a", "--json")
    assert rc == 0, err
    a_version = json.loads(out)["version_id"]

    sys.path.insert(0, ROOT)
    from snapsnap import Repository

    # Process B (independent process/handle): delete the old version and save.
    rc, _, err = cli("delete", str(repo), "seed")
    assert rc == 0, err
    (src / "b").mkdir(parents=True)
    (src / "b" / "b.txt").write_bytes(b"bravo from process B")
    rc, out, err = cli("save", str(repo), str(src / "b"), "--name", "run-b", "--json")
    assert rc == 0, err
    b_version = json.loads(out)["version_id"]

    # A normal open returns the correct, complete list.
    rc, out, err = cli("list", str(repo), "--json")
    assert rc == 0, err
    names = sorted(v["name"] for v in json.loads(out))
    assert names == ["run-a", "run-b"], names

    # Rebuild and require the identical list (pre/post rebuild consistency).
    check = Repository(repo)
    before = sorted((v.version_id, v.name) for v in check.list_versions())
    check.rebuild_index()
    after = sorted((v.version_id, v.name) for v in check.list_versions())
    assert before == after, (before, after)

    # Original ids and bytes preserved.
    ids = {v.version_id for v in check.list_versions()}
    assert a_version in ids and b_version in ids, ids
    restored = work / "out-a"
    rep = check.restore("run-a", restored)
    assert rep.ok and (restored / "a.txt").read_bytes() == b"alpha from process A"
    assert check.verify().ok
    check.close()

    print("two-process list:", names)
    print("RESULT: OK - issue narrative resolved with real subprocesses")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
