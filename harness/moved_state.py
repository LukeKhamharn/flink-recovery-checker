"""Show that keyed state moved between subtasks across a rescaled restore.

Rows carry `sub`, the sum subtask that produced them. A finished part file is attributed to job P
if its writer UUID already appears in raw/listings/sink-before-restore.json (written by P, possibly
committed later by C's recovery), else to job C. For each key it reports P's and C's subtasks.
For a key whose C subtask differs from P's, the first C row's value minus its manifest delta is the
state C restored for that key; it must equal the running sum of every earlier manifest row of
that key (checked here directly against the frozen manifest).
Also extracts the RocksDB restore key-group ranges for C from the TaskManager log.
"""
import json, re, sys
from collections import defaultdict
from pathlib import Path


def main(run):
    run = Path(run)
    before = json.loads((run / "raw/listings/sink-before-restore.json").read_text())
    p_writers = {m.group(1) for f in before
                 if (m := re.search(r"part-([0-9a-f-]{36})-\d+", Path(f["path"]).name))}
    manifest = [json.loads(l) for l in (run / "manifest.jsonl").read_text().splitlines()]
    prefix, delta = {}, {}
    totals = defaultdict(int)
    for r in manifest:
        prefix[r["split"], r["seq"]] = totals[r["key"]]  # state before this row
        totals[r["key"]] += r["delta"]
        delta[r["split"], r["seq"]] = r["delta"]

    p_sub, c_sub, c_first = defaultdict(set), defaultdict(set), {}
    for f in sorted((run / "sink").iterdir()):
        m = re.fullmatch(r"part-([0-9a-f-]{36})-\d+", f.name)
        if not m:
            continue
        era = "P" if m.group(1) in p_writers else "C"
        for line in f.read_text().splitlines():
            r = json.loads(line)
            (p_sub if era == "P" else c_sub)[r["key"]].add(r["sub"])
            if era == "C":
                cur = c_first.get(r["key"])
                if cur is None or r["seq"] < cur["seq"]:
                    c_first[r["key"]] = r

    moved, checks = [], []
    for k in sorted(c_sub):
        if p_sub.get(k) and c_sub[k] != p_sub[k]:
            moved.append({"key": k, "P": sorted(p_sub[k]), "C": sorted(c_sub[k])})
        r = c_first.get(k)
        if r and p_sub.get(k):
            restored = r["value"] - delta[r["split"], r["seq"]]
            checks.append({"key": k, "first_C_seq": r["seq"], "restored_state": restored,
                           "expected_state": prefix[r["split"], r["seq"]],
                           "ok": restored == prefix[r["split"], r["seq"]]})

    tm = next((run / "raw/logs").glob("*-tm-2.log"))
    ranges = sorted({m.group(0) for m in re.finditer(r"StreamMap_\w+_\(\d+/\d+\) target key-group range \[\d+, \d+\]",
                                                     tm.read_text())})
    out = {"P_subtasks": sorted({s for v in p_sub.values() for s in v}),
           "C_subtasks": sorted({s for v in c_sub.values() for s in v}),
           "keys_total": len(c_sub), "keys_moved": len(moved), "moved_examples": moved[:5],
           "restored_state_checks": len(checks), "restored_state_mismatches": [c for c in checks if not c["ok"]],
           "keys_with_nonzero_restored_state": sum(1 for c in checks if c["restored_state"] != 0),
           "C_rocksdb_restore_ranges": ranges}
    (run / "raw/moved-state.json").write_text(json.dumps(out, indent=2))
    print(run.name, {k: v for k, v in out.items() if k not in ("moved_examples",)})


if __name__ == "__main__":
    for r in sys.argv[1:]:
        main(r)
