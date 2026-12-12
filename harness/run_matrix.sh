#!/bin/bash
# usage: run_matrix.sh <outdir> "<version> <name> [--no-restore]" ...
out=$1; shift
for spec in "$@"; do
  set -- $spec; v=$1; name=$2; nr=$3
  r=$out/$name-$v
  python3 -I harness/run_control.py $v $r $nr > $r.stdout 2>&1
  python3 -I harness/build_bundle.py $r > /dev/null 2>&1
  python3 -B oracle.py $r $nr > $r/oracle-report.json 2>/dev/null; e=$?
  python3 -I -c "
import json;d=json.load(open('$r/oracle-report.json'));s=json.load(open('$r/raw/summary.json'));o=d['output']
g=d.get('startup',d['restore']);ru=s.get('B_handles_reusing_savepoint_files',[])
print('$name-$v','oracle_exit=$e','B_completed=',s.get('B_completed_checkpoints'),'reused=',len(ru),'at_recorded=',sum(h.get('exists_at_recorded_path',False) for h in ru),'|',g['status'],g.get('reason','')[:120],'| output',o['status'],o.get('reason','')[:120],{k:len(x) for k,x in o.get('diff',{}).items()},s.get('verdict',''))"
done
