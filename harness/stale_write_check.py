"""FLINK-39085: was a COMMITTED sink file modified after the job finished?

Byte comparison can miss a stale write that rewrote identical bytes. A write still updates the
file's mtime. This compares the mtime of every finished part file (listing taken after the job
finished) with the job's end time from the REST API, and with the stale copy's FAULT_HANG_END log time.
usage: stale_write_check.py <run-dir>"""
import datetime as dt, glob, json, re, sys
from pathlib import Path

def main(r):
    r = Path(r)
    end_ms = json.loads((r / "raw/rest/C-job-finished.json").read_text())["response"]["end-time"]
    files = json.loads((r / "raw/listings/sink-after-finish.json").read_text())
    tm = "".join(open(p, errors="replace").read() for p in glob.glob(f"{r}/raw/logs/*tm-1.log"))
    m = re.search(r"^(\S+) .*FAULT_HANG_END", tm, re.M)
    wake_ms = int(dt.datetime.fromisoformat(m.group(1).replace("Z", "+00:00")).timestamp() * 1000) if m else None
    out = {"job_end_ms": end_ms, "stale_copy_woke_ms": wake_ms,
           "stale_copy_woke_after_job_end_ms": (wake_ms - end_ms) if wake_ms else None, "files": []}
    for f in files:
        name = Path(f["path"]).name
        if not re.fullmatch(r"part-[\w-]+-\d+", name):
            continue
        mt = f["mtime_ns"] // 1_000_000
        out["files"].append({"file": name, "inode": f["inode"], "mtime_after_job_end_ms": mt - end_ms})
    out["committed_file_modified_after_job_end"] = any(x["mtime_after_job_end_ms"] > 0 for x in out["files"])
    (r / "raw/stale-write-check.json").write_text(json.dumps(out, indent=2))
    return out

if __name__ == "__main__":
    o = main(sys.argv[1]); print(json.dumps(o))
    sys.exit(1 if o["committed_file_modified_after_job_end"] else 0)
