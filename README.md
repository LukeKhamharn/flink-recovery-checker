# Flink recovery checker

A fault-injection checker for **Apache Flink's exactly-once recovery**. It runs real Flink clusters in Docker, crashes them (SIGKILLs, JobManager failovers, rescaling), and checks every committed output row against an independent oracle.

## Headline findings

**1. An open Flink ticket filed as "duplicate tasks" actually corrupts committed exactly-once output on local/POSIX filesystems. I wrote and verified a fix.** ([FLINK-39085](https://issues.apache.org/jira/browse/FLINK-39085), [full report](step-9-flink-39085.md))
- **What happens:** after a JobManager failover, a task copy stuck from before the failover keeps running next to its replacement on the same TaskManager.
- **Why it corrupts data:** the replacement resumes and commits the FileSink part file. The stuck copy then wakes up and writes at its old offset, *inside the committed file*.
- **On stock Flink 2.3.1:** in **11 of 11** runs where the copies overlapped, the stuck copy wrote into a *committed* file after the job finished. The file's modification time equals its wake-up time within 2 ms. In 9 of 11 the bytes were visibly corrupted, for example `{{"split":"B","seq":2604,...`, with rows lost and duplicated. The job reported FINISHED with no error. Controls that remove one ingredient were correct in **9/9** runs.
- **Which filesystems:** the corruption needs Flink's local/POSIX file writer: local disk, NFS, or a mounted volume. In the same scenario, S3 (3/3) and HDFS (4/4) kept committed output intact. HDFS revokes the stuck writer's lease, and S3 objects can't be modified in place. The two copies still ran side by side on every filesystem.
- **Traced by inode:** the same file was written by the stuck copy, resumed by the replacement, committed by rename, then written again by the stuck copy.
- **The fix:** the TaskManager refuses the new attempt while an attempt of the same subtask from the previous execution graph is still alive. About 25 lines. With it:
  - output is exact in 3/3 runs;
  - without a restart strategy, the job fails loudly instead of corrupting (3/3);
  - on Flink `master`, the `taskexecutor` tests pass 175/175, and a new regression test fails without the fix;
  - Flink's speculative-execution tests still pass. A first version that broke them was caught by `FileSinkSpeculativeITCase` and narrowed.

**2. Reproduced an open Critical data-loss bug end to end on released Flink 2.3.1.** ([FLINK-41456](https://issues.apache.org/jira/browse/FLINK-41456), [report](step-8-flink-41456.md))
- Restoring an unaligned checkpoint at a different parallelism silently lost **36,852–41,862 of 60,000 records** (4/4 runs), with the job FINISHED and no error.
- With the pending upstream fix backported, the restore is safely rejected (3/3).

**Validated first:** the checker catches the known bug [FLINK-39964](https://issues.apache.org/jira/browse/FLINK-39964) on 2.3.0 (3/3) and passes on the fixed 2.3.1 (3/3).

## Reproduce FLINK-39085 in one command

```sh
./repro-39085.sh        # stock 2.3.1, then 2.3.1 + fix; about 8 minutes
```

Requirements: Docker with about 8 GB of memory, Python 3, JDK 17+, Maven. Stock Flink shows the stuck copy overlapping its replacement and the committed output corrupted, with the garbled lines printed. The fixed run shows the rejected deployments and exact output.

## All results

| What | Outcome |
|---|---|
| **Validated against a known bug.** [FLINK-39964](https://issues.apache.org/jira/browse/FLINK-39964): a fresh restore from the first checkpoint after a CLAIM-mode savepoint restore | Catches it on 2.3.0 (3/3 runs). Passes on fixed 2.3.1 (3/3, all 60,000 rows correct). |
| Delayed checkpoint acknowledgment (the checkpoint expires, then heals) | Correct recovery |
| Skipped completion notification (one subtask's output stays uncommitted) | Correct: the pending file is committed on recovery, with no duplicates |
| Aligned rescale 2→3 and 3→2, with and without the fault | Correct: state moved for 31/64 keys, and all 64 restored values are exact |
| Unaligned checkpoints under backpressure (83–293 KB in-flight data), 2→2, 2→3, 3→2 | Correct |
| CLAIM restores, two fresh restores in a row, and CLAIM + unaligned + two restores combined | Correct |
| **Real crashes (SIGKILL):** TaskManager or whole cluster killed mid-snapshot, or after a checkpoint completed but before the sink committed it | Correct (12/12). With no surviving JobManager, the checkpoint is picked from disk. |
| Whole-cluster crash + rescale 2→3 + unaligned + CLAIM | Correct (6/6). In-flight data (30–60 KB) is proven from the checkpoint's own `_metadata`. |
| **JobManager HA failover (ZooKeeper):** the active JobManager and its TaskManager are SIGKILLed, and the standby recovers the same job with no resubmission. Crash timings: mid-snapshot, after completion but before the sink commit, and idle; each aligned and unaligned | Correct (18/18). The standby restored exactly the latest checkpoint the dead leader completed (gate check, negative-tested). Output is exact (oracle). |
| Newer features on: checkpoint file merging + RocksDB ingest-DB restore, rescale 2→3 / 3→2, CLAIM + two restores | Correct in every run with a verdict (29/29, including repro runs). One run stopped when the JobManager went silent. The Mac's power log shows the host went to sleep 2 s before (the same was true of a step-4f stop), so these were not Flink failures; `harness/sleep_check.py` now checks every run for this. |
| **Open bug [FLINK-41456](https://issues.apache.org/jira/browse/FLINK-41456) (Critical), reproduced end to end on released 2.3.1** | Stock: **36,852–41,862 of 60,000 records silently lost** (4/4), job FINISHED with no error. Control without chaining: exact (4/4). **With the pending fix (PR #29892) backported to 2.3.1:** the restore is safely rejected (3/3), and the control is still exact (3/3). See [`step-8-flink-41456.md`](step-8-flink-41456.md). |
| **Open bug [FLINK-39085](https://issues.apache.org/jira/browse/FLINK-39085): shown to corrupt committed exactly-once output, and fixed** | The ticket shows only duplicate task metrics after a JobManager failover. With a FileSink, the stuck old task writes into a file the new task already committed: **a committed file written after the job finished in 11/11 local-filesystem overlap runs on stock 2.3.1, with bytes visibly corrupted in 9/11** (job FINISHED, no error; S3 and HDFS were not affected). Controls: correct 9/9. **My fix** (the TaskManager rejects the new attempt while the old one from the previous execution graph is still present): correct 3/3 with a restart strategy, and the job fails loudly instead of corrupting without one (3/3). Flink's `taskexecutor` test package: 169/169 on 2.3.1 and 175/175 on `master`, with a new regression test that fails on stock. See [`step-9-flink-39085.md`](step-9-flink-39085.md). |

The checker independently reproduced an **open, Critical data-loss bug** (FLINK-41456) on released 2.3.1 and verified that its pending fix works when backported. It also showed that an open, unassigned ticket (FLINK-39085), reported as duplicate tasks, actually **corrupts committed exactly-once output**, and it verified a fix written for it. Each cell has at least 3 valid runs (238 archived run directories with a `summary.json`, excluding trial runs and aborted launches; this includes failed and stopped runs and 4 runs voided by host sleep), and every run's evidence is archived under `evidence/`.

## How a run is judged

`oracle.py` answers two questions independently:
1. **Did the fresh job restore?** The selected checkpoint, the submitted path and the path the JobManager reported restoring must agree. Every subtask must initialize, and then make progress after reaching RUNNING.
2. **Is the committed output correct?** The expected value of every row is computed from a manifest frozen before the job starts. Every finished row is compared by multiplicity, so a duplicate can't hide a missing row.

`harness/gate.py` stops a sweep at the **first** failure or evidence gap, so a broken assumption is investigated rather than averaged away.

## Things the gate caught (all harness or workload issues, documented in the step reports)

- **Parallelism 3 cut a logical split across two source readers** → events for a key arrived out of order. Fixed by pinning the source and throttle to 2 (`step-4b-stop.md`).
- **Unaligned restores replay in-flight records before the task reports RUNNING** → progress is now measured after RUNNING.
- **A JobManager logged "RUNNING" after the task had already processed records** → initialization is now taken from the TaskManager's own log.
- **Several evidence files were overwritten, and a 6-hour checkpoint interval in restored jobs** → fixed. Each fix is recorded next to the run that exposed it.

## Run the general checker


```sh
cd harness/job && mvn -q package && cd ../..
python3 -I harness/run_control.py 2.3.0 evidence/demo-affected        # FLINK-39964 control
python3 -I harness/build_bundle.py evidence/demo-affected
python3 -B oracle.py evidence/demo-affected                          # exit 1 = restore fails (expected on 2.3.0)
bash harness/run_rescale.sh evidence/demo 2.3.1 2 3 none ack          # rescale ± delayed ack, gated
```

Step-by-step reports: `step-1-review.md` … `step-9-flink-39085.md`. Specification: `flink-checkpoint-recovery-spec.md`. Fix, tests and upstream drafts: `patches/`.
