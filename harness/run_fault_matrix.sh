#!/bin/bash
# usage: run_fault_matrix.sh <outdir> <version> <reps>
out=$1; v=$2; reps=$3; mkdir -p $out
cells=("ack-s0|--kind ack --subtask 0" "ack-s1|--kind ack --subtask 1" "ack-runthrough|--kind ack --subtask 0 --mode run-through"
       "busy-s0|--kind busy --subtask 0 --delay 60000" "busy-s1|--kind busy --subtask 1 --delay 60000")
for rep in $(seq 1 $reps); do for cell in "${cells[@]}"; do
  name=${cell%%|*}; args=${cell#*|}; r=$out/$name-$rep
  python3 -I harness/run_fault.py $v $r $args > $r.stdout 2>&1
  python3 -I harness/build_bundle.py $r > /dev/null 2>&1
  nr=""; [[ $args == *run-through* ]] && nr=--no-restore
  python3 -B oracle.py $r $nr > $r/oracle-report.json 2>/dev/null; e=$?
  python3 -I -c "
import json;d=json.load(open('$r/oracle-report.json'));s=json.load(open('$r/raw/summary.json'));o=d['output'];g=d.get('startup',d['restore'])
print('$name-$rep','exit=$e','healed=',s.get('healed_checkpoint'),'selected=',s.get('B_checkpoint_id'),s.get('busy_fault',''),'|',g['status'],g.get('reason','')[:90],'| output',o['status'],o.get('reason','')[:90],{k:len(x) for k,x in o.get('diff',{}).items()},s.get('verdict',''))"
done; done
