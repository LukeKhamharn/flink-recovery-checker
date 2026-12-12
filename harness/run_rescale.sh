#!/bin/bash
# usage: run_rescale.sh <outdir> <version> <from> <to> <cell>... ; cell = none | ack
out=$1; v=$2; pb=$3; pa=$4; shift 4; mkdir -p $out
for cell in "$@"; do for rep in 1 2 3; do
  r=$out/rescale-$cell-$pb-to-$pa-$rep
  python3 -I harness/run_fault.py $v $r --kind $cell --subtask 0 --p-before $pb --p-after $pa > $r.stdout 2>&1
  python3 -I harness/build_bundle.py $r > /dev/null 2>&1
  python3 -B oracle.py $r > $r/oracle-report.json 2>/dev/null; e=$?
  python3 -I harness/moved_state.py $r > /dev/null 2>&1
  python3 -I -c "
import json;d=json.load(open('$r/oracle-report.json'));s=json.load(open('$r/raw/summary.json'));o=d['output']
m=json.load(open('$r/raw/moved-state.json')) if __import__('os').path.exists('$r/raw/moved-state.json') else {}
print('$r'.split('/')[-1],'exit=$e','healed=',s.get('healed_checkpoint'),'selected=',s.get('B_checkpoint_id'),'| restore',d['restore']['status'],d['restore'].get('reason','')[:80],'| output',o['status'],{k:len(x) for k,x in o.get('diff',{}).items()},'| moved',m.get('keys_moved'),'/',m.get('keys_total'),'state_mismatch',len(m.get('restored_state_mismatches',[1])),'C_subtasks',m.get('C_subtasks'),s.get('verdict',''))"
done; done
