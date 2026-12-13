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
    s3 = r / "raw/listings/sink-after-finish-s3.json"
    if s3.exists():  # S3 sink: object LastModified instead of the (mirrored) local mtime
        out["files"] = []
        for obj in json.loads(s3.read_text())["objects"].get("Contents", []):
            name = obj["Key"].rsplit("/", 1)[-1]
            if re.fullmatch(r"part-[\w-]+-\d+", name):
                lm = int(dt.datetime.fromisoformat(obj["LastModified"].replace("Z", "+00:00")).timestamp() * 1000)
                out["files"].append({"file": name, "etag": obj["ETag"], "mtime_after_job_end_ms": lm - end_ms})
        before = r / "raw/listings/sink-at-finish-before-wake-s3.json"
        if before.exists():  # S3 objects cannot be modified in place, only replaced: compare ETag and size
            snap = lambda q: {o["Key"].rsplit("/", 1)[-1]: (o["ETag"], o["Size"]) for o in
                              json.loads(q.read_text())["objects"].get("Contents", [])
                              if re.fullmatch(r"part-[\w-]+-\d+", o["Key"].rsplit("/", 1)[-1])}
            b, a2 = snap(before), snap(s3)
            out["s3_committed_objects_at_finish"] = len(b)
            out["s3_committed_objects_changed_or_added_later"] = sorted(k for k in a2 if b.get(k) != a2[k])
        mp = json.loads(s3.read_text())["multipart_uploads"].get("Uploads", [])
        out["s3_open_multipart_uploads_after_finish"] = [u["Key"].rsplit("/", 1)[-1] for u in mp]
    hb, ha = r / "raw/listings/sink-at-finish-before-wake-hdfs.json", r / "raw/listings/sink-after-finish-hdfs.json"
    if hb.exists() and ha.exists():  # HDFS sink: compare committed files' size, mtime and checksum
        snap = lambda q: {f["name"]: (f["bytes"], f["mtime_ms"], f["checksum"]) for f in json.loads(q.read_text())
                          if re.fullmatch(r"part-[\w-]+-\d+", f["name"])}
        b, a2 = snap(hb), snap(ha)
        out["files"] = [{"file": k, "mtime_after_job_end_ms": a2[k][1] - end_ms} for k in a2]
        out["hdfs_committed_files_at_finish"] = len(b)
        out["hdfs_committed_files_changed_or_added_later"] = sorted(k for k in a2 if b.get(k) != a2[k])
    out["committed_file_modified_after_job_end"] = any(x["mtime_after_job_end_ms"] > 0 for x in out["files"]) \
        or bool(out.get("s3_committed_objects_changed_or_added_later")) \
        or bool(out.get("hdfs_committed_files_changed_or_added_later"))
    (r / "raw/stale-write-check.json").write_text(json.dumps(out, indent=2))
    return out

if __name__ == "__main__":
    o = main(sys.argv[1]); print(json.dumps(o))
    sys.exit(1 if o["committed_file_modified_after_job_end"] else 0)
