#!/bin/bash
# FLINK-41456 comparison: stock vs backported fix, bug shape (sp 3->2, chained) vs control (3->3).
out=evidence/step-8; P=patches/flink-41456/flink-41456-backport-2.3.1.jar
for rep in 1 2 3; do
  for cell in stock-bug stock-control patched-bug patched-control; do
    r=$out/$cell-$rep; [ -e $r ] && continue
    args=""; case $cell in *control) args="--sp-after 3";; esac
    case $cell in patched*) args="$args --patch $P";; esac
    python3 -I harness/run_41456.py 2.3.1 $r $args > $r.stdout 2>&1
    python3 -I -c "import json;s=json.load(open('$r/raw/summary.json'));o=s.get('output',{});print('$cell-$rep', 'chk', s.get('selected',{}).get('id'), 'inflight', s.get('selected',{}).get('total_persisted_data'), 'map', s.get('selected',{}).get('map_persisted_data'), '| C', s.get('C_vertices') or 'not started', '| missing', o.get('missing'), 'dups', o.get('duplicates'), '|', s.get('verdict'), '|', (s.get('C_rejected_cause') or '')[:160])"
  done
done
