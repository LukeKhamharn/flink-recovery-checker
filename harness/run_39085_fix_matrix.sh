#!/bin/bash
# FLINK-39085 fix verification. See patches/flink-39085/README.md.
out=evidence/step-9; P=${PATCH:-patches/flink-39085/flink-39085-fix-2.3.1.jar}; PFX=${PFX:-}
for rep in 1 2 3; do for cell in ${CELLS:-stock-bug-restart fixed-bug-restart fixed-bug-norestart fixed-ctl-nohang fixed-ctl-killall}; do
  r=$out/$PFX$cell-$rep; [ -e $r ] && continue
  case $cell in
    stock-bug-restart)   a="--kind hang --kill-target jm --features defaultroll,restart";;
    fixed-bug-restart)   a="--kind hang --kill-target jm --features defaultroll,restart --patch $P";;
    fixed-bug-norestart) a="--kind hang --kill-target jm --features defaultroll --patch $P";;
    fixed-ctl-nohang)    a="--kind none --kill-target jm --features defaultroll,restart --patch $P";;
    fixed-ctl-killall)   a="--kind hang --kill-target all --features defaultroll,restart --patch $P";;
  esac
  python3 -I harness/run_failover.py 2.3.1 $r --k 3 --subtask 0 --delay 45000 $a > $r.stdout 2>&1
  oc=$(python3 -I harness/output_check.py $r 2>&1 | tail -1)
  rej=$(grep -h -E 'previous attempt of the same subtask|from a previous execution graph' $r/raw/logs/*.log 2>/dev/null | wc -l | tr -d ' ')
  python3 -I -c "import json;s=json.load(open('$r/raw/summary.json'));print('$PFX$cell-$rep','overlap',s.get('overlap',{}).get('replacement_initialized_before_old_copy_woke'),'C_finished',bool(s.get('C_completed_checkpoints')),'verdict',s.get('verdict'),'rejections_logged',$rej,'|',r'''$oc''')"
done; done
