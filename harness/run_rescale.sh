#!/bin/bash
# usage: run_rescale.sh <outdir> <version> <from> <to> <cell>... ; cell = none | ack
# Stops at the first run whose verdict fails, whose required evidence is missing, or whose
# restored-state comparison disagrees. That run directory is kept as-is for review.
out=$1; v=$2; pb=$3; pa=$4; shift 4; mkdir -p $out
for cell in "$@"; do for rep in 1 2 3; do
  r=$out/rescale-$cell-$pb-to-$pa-$rep
  python3 -I harness/run_fault.py $v $r --kind $cell --subtask 0 --p-before $pb --p-after $pa > $r.stdout 2>&1
  python3 -I harness/build_bundle.py $r > /dev/null 2>&1
  python3 -B oracle.py $r > $r/oracle-report.json 2>/dev/null; e=$?
  python3 -I harness/moved_state.py $r > /dev/null 2>&1
  python3 -I harness/gate.py $r $cell $e $pa; g=$?
  if [ $g -ne 0 ]; then echo "STOPPED at $r (gate exit $g); run kept for review"; exit 1; fi
done; done
