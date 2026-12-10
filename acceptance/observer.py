import json, os, resource, sys
resource.setrlimit(resource.RLIMIT_AS, (64*1024*1024, 64*1024*1024))
from pathlib import Path
sys.path.insert(0, os.environ["SNAP_CODE"])
from snapsnap import Repository
repo = Repository(Path(os.environ["SNAP_REPO"]))
try:
    versions = repo.list_versions()
    total = sum(v.file_count for v in versions)
    report = repo.verify()
    print(json.dumps({
        "names": sorted(v.name for v in versions),
        "total_files": total,
        "verify_ok": report.ok,
    }, ensure_ascii=False))
finally:
    repo.close()
