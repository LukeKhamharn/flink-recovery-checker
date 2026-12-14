#!/bin/bash
# Step 10: FLINK-41456 review follow-up on 2.3.1.
#   side shape  = side output of a chain that is split on restore (main sink 2 -> 3); control keeps 2.
#   chain shape = the original report (source 3 -> 2); control keeps 3.
#   stock / old = first backport (#29892 commit 1 only) / new = backport PR #30350 (incl. the follow-up check)
out=evidence/step-10
OLD=patches/flink-41456/flink-41456-backport-2.3.1.jar
NEW=patches/flink-41456/flink-41456-bp30350-2.3.1.jar
CELLS=${CELLS:-"side-stock-bug side-stock-control side-old-bug side-new-bug side-new-control chain-new-bug chain-new-control"}
mkdir -p $out
for rep in 1 2 3; do
  for cell in $CELLS; do
    r=$out/$cell-$rep; [ -e $r ] && continue
    shape=${cell%%-*}; args="--shape $shape"
    case $cell in
      side-*control) args="$args --sp-after 2";;
      chain-*control) args="$args --sp-after 3";;
    esac
    case $cell in *-old-*) args="$args --patch $OLD";; *-new-*) args="$args --patch $NEW";; esac
    caffeinate -i python3 -I harness/run_41456.py 2.3.1 $r $args > $r.stdout 2>&1
    python3 -I - "$r" "$cell-$rep" <<'PY'
import json, sys
s = json.load(open(sys.argv[1] + "/raw/summary.json")); o = s.get("output", {}); so = s.get("output_side") or {}
sel = s.get("selected", {})
print(sys.argv[2], "| chk", sel.get("id"), "inflight", sel.get("map_persisted_data"),
      "| C", s.get("C_vertices") or "not started",
      "| main missing", o.get("missing"), "dups", o.get("duplicates"), "unexp", o.get("unexpected_occurrences"),
      "| side missing", so.get("missing"), "dups", so.get("duplicates"), "unexp", so.get("unexpected_occurrences"),
      "|", s.get("verdict"), "|", (s.get("C_rejected_cause") or "")[:140])
PY
  done
done
