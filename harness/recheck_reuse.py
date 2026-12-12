"""Recompute SST-reuse existence correctly (run_control.py's check did not strip 'file:')."""
import json, re, sys
from pathlib import Path
for run in sys.argv[1:]:
    run = Path(run)
    rows = json.loads((run / "raw/sst-reuse.json").read_text())
    s = json.loads((run / "raw/summary.json").read_text())
    sp_dir = Path(re.sub(r"^file:/*", "/", s["savepoint"]))
    out = []
    for h in rows:
        p = Path(re.sub(r"^file:/*", "/", h["path"]))
        out.append({**{k: v for k, v in h.items() if not k.startswith("exists")},
                    "exists_at_recorded_path": p.exists(),
                    "same_name_in_savepoint_dir": (sp_dir / p.name).exists()})
    (run / "raw/sst-reuse-rechecked.json").write_text(json.dumps(out, indent=2))
    print(run.name, "handles", len(out), {h["handle"] for h in out},
          "exist_at_recorded", sum(h["exists_at_recorded_path"] for h in out),
          "in_savepoint", sum(h["same_name_in_savepoint_dir"] for h in out))
