#!/bin/bash
# FLINK-39085: lingering pre-failover task copy vs. its replacement in the same slot.
# bug       = hang (45 s, ignores interrupts) + default rolling (in-progress file resumed) + only the JM killed
# ctl-nohang  = same, no hang                      (is JM failover alone enough?)
# ctl-onckpt  = hang, OnCheckpointRolling          (no in-progress file is resumed across the restore)
# ctl-killall = hang + default rolling, JM AND TM killed, spare TM (no lingering copy can exist)
out=evidence/step-9
for rep in 1 2 3; do for cell in bug ctl-nohang ctl-onckpt ctl-killall; do
  r=$out/$cell-$rep; [ -e $r ] && continue
  case $cell in
    bug)         a="--kind hang --kill-target jm --features defaultroll";;
    ctl-nohang)  a="--kind none --kill-target jm --features defaultroll";;
    ctl-onckpt)  a="--kind hang --kill-target jm";;
    ctl-killall) a="--kind hang --kill-target all --features defaultroll";;
  esac
  python3 -I harness/run_failover.py 2.3.1 $r --k 3 --subtask 0 --delay 45000 $a > $r.stdout 2>&1
  oc=$(python3 -I harness/output_check.py $r 2>&1 | tail -1)
  python3 -I -c "import json;s=json.load(open('$r/raw/summary.json'));print('$cell-$rep','selected',s.get('B_checkpoint_id'),'overlap',s.get('overlap',{}).get('replacement_initialized_before_old_copy_woke'),'C_finished',bool(s.get('C_completed_checkpoints')),'verdict',s.get('verdict'),'|',r'''$oc''')"
done; done
