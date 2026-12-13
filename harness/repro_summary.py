"""Plain-language summary of one repro-39085.sh run. usage: repro_summary.py <run-dir> stock|fixed"""
import glob, json, os, sys

r, kind = sys.argv[1], sys.argv[2]
s = json.load(open(f"{r}/raw/summary.json"))
o = json.load(open(f"{r}/raw/output-check.json"))
c = o["counts"]
logs = "".join(open(p, errors="replace").read() for p in glob.glob(f"{r}/raw/logs/*.log"))
overlap = s.get("overlap", {}).get("replacement_initialized_before_old_copy_woke")
if s.get("verdict"):
    print(f"   job outcome: {s['verdict']}")
print(f"   old copy still running when its replacement started: {bool(overlap)}")
if kind == "fixed":
    print(f"   replacement deployments rejected by the fix: {logs.count('from a previous execution graph')}")
p = f"{r}/raw/stale-write-check.json"
if os.path.exists(p):
    w = json.load(open(p))
    if w["committed_file_modified_after_job_end"]:
        f = max(w["files"], key=lambda x: x["mtime_after_job_end_ms"])
        print(f"   STALE WRITE: committed file {f['file'][:24]}... was modified {f['mtime_after_job_end_ms']} ms "
              f"AFTER the job finished (the old copy woke {w['stale_copy_woke_after_job_end_ms']} ms after it)")
    else:
        print("   no committed file was modified after the job finished")
if o["status"] == "pass":
    note = "; the stale write rewrote identical bytes this time (replay order matched)" \
        if kind == "stock" and overlap else ""
    print("   bytes: committed output exact (60,000 rows, no corrupt lines)" + note)
else:
    print(f"   bytes: committed output CORRUPTED: {c['corrupt_lines']} garbled line(s), "
          f"{c['missing']} missing row(s), {c['duplicates']} duplicate(s)")
    for x in o["corrupt_sample"][:2]:
        print(f"      {x['file']} line {x['line']}: {x['raw'][:90]}")
