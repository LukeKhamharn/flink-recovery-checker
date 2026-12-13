# Flink recovery checker

A laptop-scale harness that checks whether **Apache Flink keeps its exactly-once promise across recovery**. A fresh job restored from a completed checkpoint must restore successfully, and its committed output must match the input exactly: no lost rows, no duplicates, no wrong values.

It runs real Flink clusters in Docker, injects faults through the job's own code (Flink itself is unmodified), records raw logs, REST responses and file listings for every run, and judges each run with an offline oracle.

## Result so far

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
| Newer features on: checkpoint file merging + RocksDB ingest-DB restore, rescale 2→3 / 3→2, CLAIM + two restores | Correct in every run with a verdict (29/29, including repro runs). One JobManager went silent mid-run (process alive, no OOM); it was not reproduced in 9 retries. The harness now captures thread dumps on any stall. |
| **Open bug [FLINK-41456](https://issues.apache.org/jira/browse/FLINK-41456) (Critical), reproduced end to end on released 2.3.1** | Stock: **36,852–41,862 of 60,000 records silently lost** (4/4), job FINISHED with no error. Control without chaining: exact (4/4). **With the pending fix (PR #29892) backported to 2.3.1:** the restore is safely rejected (3/3), and the control is still exact (3/3). See [`step-8-flink-41456.md`](step-8-flink-41456.md). |

No *new* Flink bug has been found yet. The checker independently reproduced an **open, Critical data-loss bug** (FLINK-41456) on released 2.3.1 and verified that its pending fix works when backported. Each cell has at least 3 valid runs (179 archived runs in total, including the failed and stopped ones), and every run's evidence is archived under `evidence/`.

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

## Run it

Requirements: Docker with about 8 GB of memory, Python 3, Maven, JDK 17+.

```sh
cd harness/job && mvn -q package && cd ../..
python3 -I harness/run_control.py 2.3.0 evidence/demo-affected        # FLINK-39964 control
python3 -I harness/build_bundle.py evidence/demo-affected
python3 -B oracle.py evidence/demo-affected                          # exit 1 = restore fails (expected on 2.3.0)
bash harness/run_rescale.sh evidence/demo 2.3.1 2 3 none ack          # rescale ± delayed ack, gated
```

Step-by-step reports: `step-1-review.md` … `step-4b-stop.md`. Specification: `flink-checkpoint-recovery-spec.md`.
