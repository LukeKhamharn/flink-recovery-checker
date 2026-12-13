#!/bin/bash
# FLINK-39085 with the FileSink on S3 (LocalStack, flink-s3-fs-hadoop). Stock Flink 2.3.1, same scenario as
# stock-bug-restart, but a 60 s hang so the stale copy wakes AFTER the replacement committed (as in the local runs).
out=evidence/step-9-s3
for rep in 1 2 3; do
  r=$out/s3-stock-bug-restart-$rep; [ -e $r ] && continue
  python3 -I harness/run_failover.py 2.3.1 $r --k 3 --subtask 0 --delay 60000 --kind hang --kill-target jm \
      --features defaultroll,restart --sink-fs s3 > $r.stdout 2>&1
  oc=$(python3 -I harness/output_check.py $r 2>&1 | tail -1)
  sw=$(python3 -I harness/stale_write_check.py $r 2>&1 | python3 -I -c "import json,sys;o=json.load(sys.stdin);print('woke_after_end_ms',o['stale_copy_woke_after_job_end_ms'],'committed_changed',o.get('s3_committed_objects_changed_or_added_later'),'open_mpus',o.get('s3_open_multipart_uploads_after_finish'))" 2>&1)
  python3 -I -c "import json;s=json.load(open('$r/raw/summary.json'));print('s3-stock-bug-restart-$rep','overlap',s.get('overlap',{}).get('replacement_initialized_before_old_copy_woke'),'snapshot',s.get('s3_snapshot_taken_when'),'verdict',s.get('verdict'),'|',r'''$sw''','|',r'''$oc''')"
done
