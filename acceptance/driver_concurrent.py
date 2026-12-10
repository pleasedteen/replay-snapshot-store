import json, os, resource, subprocess, sys, tempfile
from pathlib import Path
CAP = 64 * 1024 * 1024
resource.setrlimit(resource.RLIMIT_AS, (CAP, CAP))
CODE = "/workspace"
work = Path(tempfile.mkdtemp(prefix="accept-"))
repo_dir = work / "repo"
sys.path.insert(0, CODE)
from snapsnap import Repository
Repository.init(repo_dir).close()

env = {
    "PATH": os.environ.get("PATH", ""),
    "SNAP_CODE": CODE,
    "SNAP_REPO": str(repo_dir),
    "SNAP_WORK": str(work / "work"),
}
Path(env["SNAP_WORK"]).mkdir()
procs = []
for tag in ("alpha", "bravo"):
    e = dict(env); e["SNAP_TAG"] = tag
    procs.append(subprocess.Popen([sys.executable, "-I", "/workspace/acceptance/two_writers.py"],
                                  env=e, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True))
results = []
for p in procs:
    out, err = p.communicate(timeout=120)
    assert p.returncode == 0, f"writer failed rc={p.returncode}\n{err}"
    results.append(json.loads(out))
saved = sorted(r["saved"] for r in results)
print("writers saved:", saved)
for r in results:
    names = sorted(v["name"] for v in r["seen"])
    print("writer saw versions:", names)
    assert names == ["ver-alpha", "ver-bravo"], names

# A third, fresh reopen in another capped process must see identical state.
e = dict(env); e["SNAP_TAG"] = "observer"
reopen = subprocess.run([sys.executable, "-I", "/workspace/acceptance/observer.py"],
                        env=e, capture_output=True, text=True, timeout=120)
assert reopen.returncode == 0, reopen.stderr
state = json.loads(reopen.stdout)
print("reopen state:", state)
assert state["names"] == ["ver-alpha", "ver-bravo"]
assert state["total_files"] == 4
assert state["verify_ok"] is True
print("CONCURRENT ACCEPTANCE: PASS")
