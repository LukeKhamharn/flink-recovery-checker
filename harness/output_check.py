"""Output-only exactly-once check that reuses oracle.py's own functions (unchanged).

For runs whose restore evidence the bundle model cannot describe (FLINK-39085: one TaskManager
survives the JobManager failover, so its single log mixes the old and the new task copies). The
committed rows are compared with the manifest exactly as oracle.evaluate does. In addition, every
committed line that is not valid JSON, and every NUL byte, is counted as corruption instead of
aborting, because file corruption is one of the outcomes under test.

usage: output_check.py <run-dir>   (reads <run>/data/manifest.jsonl and <run>/data/sink)
"""
import json, sys
from collections import defaultdict
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import oracle  # noqa: E402  (unchanged; only its pure functions are used)

def main(run):
    run = Path(run)
    audit = []
    expected = oracle.reference_rows(oracle.read_records(run / "data/manifest.jsonl", audit))
    inventory, observed, corrupt = [], defaultdict(list), []
    nul_bytes = 0
    for path in oracle.finished_files(run / "data/sink", inventory):
        data = path.read_bytes()
        nul_bytes += data.count(b"\x00")
        for n, raw in enumerate(data.decode("utf-8", "replace").splitlines(), 1):
            try:
                row = json.loads(raw)
                ok = isinstance(row, dict) and oracle.valid_id(row.get("split"), row.get("seq")) \
                    and isinstance(row.get("key"), str) and type(row.get("value")) is int
            except ValueError:
                ok = False
            if not ok:
                corrupt.append({"file": path.name, "line": n, "raw": raw[:200]})
                continue
            observed[row["split"], row["seq"]].append(row)
    diff = oracle.compare(expected, observed)
    out = {"status": "fail" if any(diff.values()) or corrupt or nul_bytes else "pass",
           "counts": {k: len(v) for k, v in diff.items()} | {"corrupt_lines": len(corrupt), "nul_bytes": nul_bytes},
           "finished_files": sum(1 for f in inventory if f["state"] == "finished"),
           "uncommitted_files": sum(1 for f in inventory if f["state"] == "uncommitted"),
           "corrupt_sample": corrupt[:10], "diff_sample": {k: v[:5] for k, v in diff.items()}}
    (run / "raw/output-check.json").write_text(json.dumps(out, indent=2, default=str))
    return out

if __name__ == "__main__":
    o = main(sys.argv[1])
    print(json.dumps({k: o[k] for k in ("status", "counts", "finished_files", "uncommitted_files")}))
    sys.exit(0 if o["status"] == "pass" else 1)
