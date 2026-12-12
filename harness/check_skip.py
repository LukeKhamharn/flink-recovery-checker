"""Was K's completion notification actually skipped for the sink on some subtask?

Established iff, in the listing taken while the subtask was busy, some writer still has an
uncommitted part whose counter another writer has already committed (finished). That is direct
filesystem evidence that the commit for that checkpoint ran on one subtask but not the other.
"""
import json, re, sys
from pathlib import Path
for run in map(Path, sys.argv[1:]):
    files = [Path(f["path"]).name for f in json.loads((run / "raw/listings/sink-while-busy.json").read_text())]
    fin = {}; pend = {}
    for n in files:
        m = re.fullmatch(r"(\.?)part-([0-9a-f-]{36})-(\d+)(?:\.inprogress\..*)?", n)
        (pend if m.group(1) else fin).setdefault(m.group(2), set()).add(int(m.group(3)))
    hits = [(w, c) for w, cs in pend.items() for c in cs
            if any(c in fc for w2, fc in fin.items() if w2 != w) and c not in fin.get(w, set())]
    out = {"skip_established": bool(hits), "uncommitted_parts_committed_elsewhere": hits}
    (run / "raw/skip-check.json").write_text(json.dumps(out, indent=2))
    print(run.name, out)
