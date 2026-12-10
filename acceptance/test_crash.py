import os, resource, sys, tempfile
resource.setrlimit(resource.RLIMIT_AS, (64*1024*1024, 64*1024*1024))
from pathlib import Path
sys.path.insert(0, "/workspace")
from snapsnap import Repository
from snapsnap.log import scan_status, iter_frames, MAGIC_V2
from tests.fixtures import make_tree, walk_files

work = Path(tempfile.mkdtemp(prefix="crash-"))
repo = Repository.init(work / "repo")
src = work / "s1"
make_tree(src, {"完整/文件一.bin": b"alpha"*100, "文件二.txt": "βήτα".encode()})
v1 = repo.save(src, name="sealed-1").version_id
repo.close()

log = (work/"repo"/"log"/"append.log")
base_bytes = log.read_bytes()          # exactly one complete sealed version
base_size = len(base_bytes)

# Build a valid large frame (2000 unicode files) to use as the "torn" write.
repo = Repository(work/"repo")
big = work/"big"; big.mkdir()
for i in range(2000):
    p = big / f"目录/尾封_{i:04d}.dat"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(b"x"*300)
repo.save(big, name="torn-candidate")
frame_bytes = log.read_bytes()[base_size:]
assert frame_bytes[:4] == MAGIC_V2
repo.close()

for cut in (12, len(frame_bytes)//2, len(frame_bytes)-1):
    log.write_bytes(base_bytes + frame_bytes[:cut])   # power loss mid-seal
    good_end, clean, last_seq = scan_status(log)
    assert not clean, "torn frame must be detected"
    assert good_end == base_size and last_seq == 1, (good_end, base_size, last_seq)
    repo = Repository(work/"repo")   # opening reconciles (truncates) torn tail
    names = [v.name for v in repo.list_versions()]
    assert names == ["sealed-1"], names                 # half-written seal hidden
    out = work/f"restore-{cut}"
    r = repo.restore("sealed-1", out)
    assert r.ok and r.restored_files == 2
    assert walk_files(out) == walk_files(src)           # sealed version complete
    rec = repo.save(work/"s1", name="after-recovery")   # seq continues correctly
    assert rec.version_id == "v0000000002", rec.version_id
    repo.close()

# --- Deleted version never reappears after reopen + rebuild + gc ---
repo = Repository(work/"repo")
repo.save(work/"s1", name="doomed")
repo.delete("doomed")
repo.gc()
repo.rebuild_index()
repo.close()
repo = Repository(work/"repo")
names = [v.name for v in repo.list_versions()]
assert "doomed" not in names, names
try:
    repo.get_version("doomed")
    raise AssertionError("deleted version resurrected")
except Exception as ex:
    from snapsnap import VersionNotFoundError
    assert isinstance(ex, VersionNotFoundError), type(ex)
seqs = [h["seq"] for _k, h, _r in iter_frames(repo.paths.log_file)]
assert seqs == sorted(seqs)
assert repo.verify().ok
repo.close()
print("CRASH/SEAL/DELETE ACCEPTANCE: PASS")
