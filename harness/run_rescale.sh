#!/bin/bash
# usage: run_rescale.sh <outdir> <version> <from> <to> <cell>... ; cell = baseline | none | ack | busy
# baseline = no fault, no restore, whole run at <from>. Stops at the first run that fails its gate.
out=$1; v=$2; pb=$3; pa=$4; shift 4; mkdir -p $out
for cell in "$@"; do
  reps=${REPS:-1 2 3}; [ $cell = baseline ] && reps=1
  tag=${TAG:-}
  for rep in $reps; do
  if [ $cell = baseline ]; then
    r=$out/baseline-p$pb-$rep
    python3 -I harness/run_fault.py $v $r --kind none --mode run-through --p-before $pb $EXTRA > $r.stdout 2>&1
    python3 -I harness/build_bundle.py $r > /dev/null 2>&1
    python3 -B oracle.py $r --no-restore > $r/oracle-report.json 2>/dev/null; e=$?
    python3 -I harness/gate.py $r baseline $e $pb; g=$?
  else
    r=$out/rescale$tag-$cell-$pb-to-$pa-$rep
    if [ -n "$FAILOVER" ]; then python3 -I harness/run_failover.py $v $r --kind $cell --p $pb $EXTRA > $r.stdout 2>&1
    else python3 -I harness/run_fault.py $v $r --kind $cell --subtask 0 --p-before $pb --p-after $pa $EXTRA > $r.stdout 2>&1; fi
    python3 -I harness/build_bundle.py $r > /dev/null 2>&1
    if [ -n "$FAILOVER" ]; then python3 -B oracle.py $r --no-restore > $r/oracle-report.json 2>/dev/null; e=$?
    else python3 -B oracle.py $r > $r/oracle-report.json 2>/dev/null; e=$?; fi
    python3 -I harness/moved_state.py $r > /dev/null 2>&1
    [ $cell = busy ] && python3 -I harness/check_skip.py $r > /dev/null 2>&1
    python3 -I harness/gate.py $r $cell $e $pa $pb; g=$?
  fi
  if [ $g -ne 0 ]; then echo "STOPPED at $r (gate exit $g); run kept for review"; exit 1; fi
done; done
