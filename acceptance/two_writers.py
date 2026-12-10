"""Two independent 64-MiB-capped processes append one small version each to
the SAME repository, concurrently, then both list the result.  Run twice via
the driver (different processes each time) and a third reopen checks
consistency."""
import json
import os
import resource
import sys
import tempfile
from pathlib import Path

CAP = 64 * 1024 * 1024
resource.setrlimit(resource.RLIMIT_AS, (CAP, CAP))
sys.path.insert(0, os.environ["SNAP_CODE"])
from snapsnap import Repository  # noqa: E402

repo_dir = Path(os.environ["SNAP_REPO"])
work = Path(os.environ["SNAP_WORK"])
tag = os.environ["SNAP_TAG"]
src = work / f"src-{tag}"
src.mkdir(parents=True, exist_ok=True)
(src / f"{tag}-a.txt").write_bytes((f"内容-{tag}-A" * 50).encode())
(src / "子目录" / f"{tag}-b.bin").parent.mkdir(parents=True, exist_ok=True)
(src / "子目录" / f"{tag}-b.bin").write_bytes(os.urandom(2048))

repo = Repository(repo_dir)
try:
    info = repo.save(src, name=f"ver-{tag}")
    versions = [
        {"id": v.version_id, "name": v.name, "files": v.file_count}
        for v in repo.list_versions()
    ]
    print(json.dumps({"saved": info.version_id, "seen": versions}, ensure_ascii=False))
finally:
    repo.close()
