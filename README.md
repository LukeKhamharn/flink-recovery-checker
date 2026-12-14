# Flink Recovery Checker

A fault-injection checker for **Apache Flink's exactly-once recovery**. It runs real multi-process Flink clusters in Docker (ZooKeeper HA, separate JobManager and TaskManager containers), crashes them in controlled ways, and checks every committed output row against an independent oracle.

| Finding | Result on released Flink 2.3.1 |
|---|---|
| **[FLINK-39085](https://issues.apache.org/jira/browse/FLINK-39085)**, open and filed as "duplicate tasks". Shown here to **corrupt committed exactly-once output**, and fixed. | A stale task wrote into an already-committed file in **11/11** overlap runs, visibly corrupting it in 9/11, while the job reported FINISHED. With my TaskManager fix: exact output or a loud failure in every run. |
| **[FLINK-41456](https://issues.apache.org/jira/browse/FLINK-41456)**, open and Critical. Reproduced end to end, and its release-2.3 backport PR verified. | Rescaling from an unaligned checkpoint **silently lost 36,852–41,862 of 60,000 records** (4/4 runs). The side-output case found in review **committed up to 1,443 never-produced values** before the job failed (6/6, on stock and with the first fix). The backport PR rejects both safely (3/3 each). |
| **[FLINK-39964](https://issues.apache.org/jira/browse/FLINK-39964)**, already fixed. Used to validate the checker. | Caught on 2.3.0 (3/3), and passes on 2.3.1 (3/3). |

260 archived runs in total. Every run's logs, REST snapshots, file listings and verdicts are under [`evidence/`](evidence/). The narrative version is in [`WRITEUP.md`](WRITEUP.md).

---

## FLINK-39085: a stuck task writes into committed output after a failover

### What happens

If a task is stuck in code that ignores interrupts when the JobManager fails over, the new JobManager deploys a replacement **next to the still-running old attempt, on the same TaskManager**. On a local or POSIX filesystem, both write to the same part file:

```mermaid
sequenceDiagram
    participant JM as JobManager (active, then killed)
    participant SB as Standby JobManager
    participant Old as Old attempt (graph 1)
    participant New as New attempt (graph 2)
    participant F as Part file (one inode)

    Old->>F: writing the in-progress file, offset ~124 KB
    Note over Old: stuck in user code that ignores interrupts
    Note over JM: SIGKILL
    SB->>SB: wins leadership (ZooKeeper), restores checkpoint 3
    SB->>New: deploy into the same slot on the same TaskManager
    Note over Old,New: accepted: a different ExecutionAttemptID, so nothing<br/>notices that the same subtask is still running
    New->>F: resume: truncate to the checkpointed offset, append ~800 KB
    New->>F: commit (rename to part-…-0, same inode)
    Note over SB: job FINISHED, no error
    Old->>F: wakes up, writes its held record at its OLD offset
    Note over F: committed file corrupted
```

### The evidence (run `evidence/step-9/stock-bug-restart-1`)

The harness lists the sink directory, with inodes and mtimes, at each stage of the run:

| Moment | Source | What it shows |
|---|---|---|
| Old attempt hanging | sink listing | `.part-7a2ec4a9-…-0.inprogress.0d0ff21b…`, inode 41246915 |
| Replacement running | sink listing | the same in-progress file, inode 41246915 |
| Job FINISHED | REST `end-time` | **T** |
| Old attempt wakes | TaskManager log | T + 1137 ms |
| Final listing | sink listing | committed `part-7a2ec4a9-…-0`, inode 41246915, mtime **T + 1138 ms** |

The committed file was modified 1.1 s after Flink said the job had finished, 1 ms after the stuck attempt woke up. Line 2251 of the committed file is garbled:

```
{"split":"A","seq":2678,"key":"A-k22","value":-6,"sub":{"split":"A","seq":2672,"key":"A-k16","value":-3,"sub":0}
```

A row written at the stale offset has overwritten the end of row 2678. The oracle reports 2 corrupt lines and 2 rows missing from output that was supposed to be exactly-once.

### Isolating the cause

| Configuration | Runs | Committed file written after FINISHED | Output |
|---|---|---|---|
| **Stock: hang + JobManager failover + default rolling policy** | 11 | **11/11** | corrupted 9/11 (in 2 the replay put an identical row at that offset) |
| Control: no hang | 3 | 0/3 | exact |
| Control: OnCheckpointRollingPolicy (attempts still overlap) | 3 | 0/3 | exact |
| Control: kill the whole cluster, so no TaskManager survives | 3 | 0/3 | exact |

**Filesystems.** I ran the same scenario with the same 60 s hang on three sink filesystems. The two attempts overlapped on every one, but only the local writer has nothing that fences off the old attempt:

| Sink filesystem | Corrupted | Why |
|---|---|---|
| Local disk / NFS / mounted volume | **3/3** | `LocalRecoverableFsDataOutputStream`: the old file handle keeps writing at its position |
| HDFS 3.4.1 | 0/4 | The resume calls `recoverLease()`, so the NameNode revokes the old writer's lease (logged in every run) |
| S3 (LocalStack) | 0/3 | Data is buffered locally and uploaded only on persist/commit, so the stale write never reaches the committed object |

### The fix

[`patches/flink-39085/fix-39085-master.diff`](patches/flink-39085/fix-39085-master.diff). When a task arrives, the TaskManager first checks whether an attempt of the **same subtask from a different execution graph** (that is, from before the failover) is still in its slot table. If so, it rejects the task before setting anything up for it:

```java
// TaskExecutor.submitTask, before any resources are created for the new attempt
final Optional<ExecutionAttemptID> previousAttempt =
        taskSlotTable.getAttemptOfSameSubtaskFromOtherExecutionGraph(jobId, executionAttemptID);
if (previousAttempt.isPresent()) {
    throw new TaskSubmissionException(/* "... has not terminated yet." */);
}

// TaskSlotTableImpl: a task leaves this table only once its thread has terminated
public Optional<ExecutionAttemptID> getAttemptOfSameSubtaskFromOtherExecutionGraph(
        JobID jobId, ExecutionAttemptID executionAttemptId) {
    for (TaskSlotMapping<T> mapping : taskSlotMappings.values()) {
        final ExecutionAttemptID other = mapping.getTask().getExecutionId();
        if (mapping.getTask().getJobID().equals(jobId)
                && other.getExecutionVertexId().equals(executionAttemptId.getExecutionVertexId())
                && !other.getExecutionGraphId().equals(executionAttemptId.getExecutionGraphId())) {
            return Optional.of(other);
        }
    }
    return Optional.empty();
}
```

Two design points came from testing:
- **The execution-graph condition.** Speculative execution deliberately runs two attempts of the same subtask at once, inside the *same* execution graph. My first version rejected any second attempt of a subtask, and Flink's `FileSinkSpeculativeITCase` failed with it.
- **Where the check runs.** My second version rejected inside `TaskSlotTableImpl.addTask`. That is too late: by then `submitTask` has already created the attempt's metric group, which only a running task ever closes. With 16–17 rejections per failover, each would have left a phantom task's metrics registered. The final version checks first.

### Verification

| Check | Result |
|---|---|
| End to end, with a restart strategy | exact output 3/3; the replacement is rejected 16–17 times per run until the old attempt exits |
| End to end, without a restart strategy | the job **fails loudly** 3/3 instead of committing corrupt output |
| Controls with the fix | exact 6/6 |
| `taskexecutor` test package on Flink `master` | **177/177**, including a TaskExecutor-level test with a task that swallows interrupts. Without the check, that test fails. |
| `FileSinkSpeculativeITCase` | passes |
| `SpeculativeExecutionITCase` | 13/13 |
| Negative control: a v1-style check without the graph condition | `FileSinkSpeculativeITCase` **fails**, as expected |
| `flink-runtime` `mvn verify` | **passes**: 10,470 unit and 451 integration tests, 0 failures (439 skipped by the suite), Spotless check included |

Not yet run: Flink's CI across all modules. That happens on the upstream PR.

### Reproduce it in one command

```sh
./repro-39085.sh        # stock 2.3.1, then 2.3.1 + fix; about 8 minutes
```

You need Docker with about 8 GB of memory, Python 3, JDK 17+ and Maven. The script builds the job, runs both clusters and prints a plain-language verdict: the overlap, rejected deployments, whether a committed file was written after FINISHED, and any garbled lines. I verified it from a fresh `git clone`.

Full report: [`docs/step-9-flink-39085.md`](docs/step-9-flink-39085.md). Reviewer Q&A: [`patches/flink-39085/EXPLAINER.md`](patches/flink-39085/EXPLAINER.md).

---

## FLINK-41456: silent data loss when rescaling from an unaligned checkpoint

When a job restores from an **unaligned** checkpoint at a different parallelism, a rebalance edge that carried in-flight data can become a chained forward edge. Flink has a guard that rejects this restore, but it sits after an early return that only looks at a chain's first and last operator. If the operator that owns the in-flight data ends up in the middle of the new chain, the guard is skipped and the data is dropped.

The reporter found and diagnosed this bug, and the pending PR (apache/flink#29892) is theirs. What this project added:
- a reproduction on a **released** version (2.3.1), on a real multi-process cluster, with an exactly-once FileSink;
- the user-visible size of the loss: **36,852–41,862 of 60,000 records** (4/4), with the job FINISHED and no error. The control was exact (4/4);
- evidence that the fix still works backported to the 2.3 line: the restore is rejected 3/3, and the control is still exact 3/3.

**Review follow-up (step 10).** In review, a PMC member found a case the first fix missed: a chain with a **side output** that is split on restore. The in-flight data of the side edge is stored on the chain's tail, which then no longer produces that edge. The author fixed it and opened backports. On released 2.3.1, I reproduced the case and tested the release-2.3 backport PR (apache/flink#30350):

| 2.3.1 build | Restore | Result |
|---|---|---|
| stock | accepted | the job failed 2–9 s later, but first **committed 905–1,425 values that were never produced** (`Long.MIN_VALUE`) to exactly-once output, then reported a "broken serialization" error that points at user code (3/3 + trial) |
| first fix only | accepted | same, 881–1,443 such values (3/3) |
| backport PR #30350 | **rejected** with the new check's message | 3/3; the original shape is still rejected (3/3) |
| controls (no topology change) | accepted | exactly once (3/3 per build) |

Reports: [`docs/step-8-flink-41456.md`](docs/step-8-flink-41456.md), [`docs/step-10-flink-41456-backport.md`](docs/step-10-flink-41456-backport.md).

---

## How the checker works

```mermaid
flowchart LR
    H["harness/run_*.py"] -->|docker| C["Flink cluster<br/>ZooKeeper · JobManager + standby · TaskManagers<br/>optional S3 (LocalStack) or HDFS sink"]
    H -->|inject| F["Faults<br/>SIGKILL of TM / JM / all · JM failover<br/>hang in user code · rescale · delayed ack<br/>skipped commit notification"]
    F --> C
    C --> E["Evidence per run<br/>REST snapshots · container logs<br/>sink listings (inode, mtime, sha256)<br/>checkpoint _metadata"]
    E --> O["oracle.py"]
    O --> G["gate.py"]
    G -->|first failure| S["stop and investigate"]
```

`oracle.py` answers two questions independently:
1. **Did the job restore from the right checkpoint?** The checkpoint the harness selected, the path it submitted and the path the JobManager reports restoring must agree. Every subtask must initialize, then make progress after reaching RUNNING.
2. **Is the committed output exactly correct?** The expected value of every row is computed from a manifest frozen before the job starts. Rows are compared as a multiset, so a duplicate can't hide a missing row.

On top of that:
- **`gate.py` stops a sweep at the first failure or evidence gap**, so a broken assumption is investigated instead of averaged away.
- **Every finding has controls** that remove one ingredient at a time, and every fix has a negative control.
- **Failed and voided runs are kept.** `harness/sleep_check.py` compares macOS power-log sleep windows with each run's container-log span. It voided 4 runs, and it also explained two earlier "JobManager went silent" stalls as host sleep rather than Flink bugs.
- **`harness/stale_write_check.py`** compares each committed file's mtime with the job's end time. For S3 it compares ETags and open multipart uploads; for HDFS, sizes and mtimes. It catches a stale write even when the bytes it rewrites happen to be identical.

### Things the gate caught (harness and workload bugs, not Flink bugs)

- At parallelism 3, a logical split was cut across two source readers, so a key's events arrived out of order. Fixed by pinning the source and throttle to 2 ([`docs/step-4b-stop.md`](docs/step-4b-stop.md)).
- Unaligned restores replay in-flight records before the task reports RUNNING, so progress is now measured after RUNNING.
- A JobManager logged RUNNING after the task had already processed records, so initialization is now taken from the TaskManager's own log.
- Overwritten evidence files, and a 6-hour checkpoint interval in restored jobs. Each fix is recorded next to the run that exposed it.

---

## All results

| Scenario | Outcome |
|---|---|
| **Validation against the known bug [FLINK-39964](https://issues.apache.org/jira/browse/FLINK-39964)**: a fresh restore from the first checkpoint after a CLAIM-mode savepoint restore | Caught on 2.3.0 (3/3). Passes on the fixed 2.3.1 (3/3, all 60,000 rows correct). |
| Delayed checkpoint acknowledgment (the checkpoint expires, then heals) | Correct recovery |
| Skipped completion notification (one subtask's output stays uncommitted) | Correct: the pending file is committed on recovery, with no duplicates |
| Aligned rescale 2→3 and 3→2, with and without the fault | Correct: state moved for 31/64 keys, and all 64 restored values are exact |
| Unaligned checkpoints under backpressure (83–293 KB in-flight data): 2→2, 2→3, 3→2 | Correct |
| CLAIM restores, two fresh restores in a row, and CLAIM + unaligned + two restores | Correct |
| **SIGKILL** of the TaskManager or the whole cluster, mid-snapshot or between checkpoint completion and the sink commit | Correct (12/12). With no surviving JobManager, the checkpoint is picked from disk. |
| Whole-cluster crash + rescale 2→3 + unaligned + CLAIM | Correct (6/6). In-flight data (30–60 KB) is proven from the checkpoint's own `_metadata`. |
| **JobManager HA failover (ZooKeeper)**: the active JobManager and its TaskManager are SIGKILLed mid-snapshot, after completion but before the commit, or idle; aligned and unaligned | Correct (18/18). The standby restored exactly the latest checkpoint the dead leader completed. |
| Checkpoint file merging + RocksDB ingest-DB restore, rescale 2→3 / 3→2, CLAIM + two restores | Correct in every run with a verdict (29/29). One run stopped when the host went to sleep. |
| **[FLINK-41456](https://issues.apache.org/jira/browse/FLINK-41456)**, unaligned restore with rescale into a chain | **36,852–41,862 of 60,000 records lost** (4/4); with the backported fix, rejected (3/3) |
| FLINK-41456 review follow-up: side output of a chain split on restore | stock and first fix: **881–1,443 never-produced values committed**, then the job fails (6/6); backport PR #30350: rejected (3/3); controls exact |
| **[FLINK-39085](https://issues.apache.org/jira/browse/FLINK-39085)**, JobManager failover with a stuck task | **committed file written after FINISHED 11/11, corrupted 9/11** (local FS; S3 and HDFS unaffected); with the fix, exact 3/3 or a loud failure 3/3 |

Each cell has at least 3 valid runs. The 260 archived run directories with a `summary.json` exclude trial runs and aborted launches, and include failed and stopped runs, the 4 runs voided by host sleep and the 2 runs voided by a harness bug (step 10).

## Scope and limitations

- Both bugs were reported by others. The new parts here are:
  - for FLINK-39085: showing that it corrupts committed output, the mechanism, the filesystem scope, and the fix;
  - for FLINK-41456: a reproduction on a released version, the backport checks, and the finding that the review's side-output case commits never-produced values on 2.3.1.
- The FLINK-39085 hang is simulated in user code, as in the original report. Real-world causes include blocking I/O, native calls, and client libraries that swallow interrupts.
- Everything runs on one Docker host, so network partitions and clock skew are not covered.
- The fix has not yet been reviewed upstream.

## Repository layout

```
repro-39085.sh        one-command reproduction: stock vs fixed
oracle.py             independent verdict: restore correctness + exact output
harness/              cluster orchestration, fault injection, evidence checks
  run_failover.py       ZooKeeper HA cluster, JobManager failover, hang/kill faults, local/S3/HDFS sinks
  run_fault.py          SIGKILL and checkpoint-protocol faults
  run_41456.py          unaligned-restore rescale reproduction (--shape chain | side)
  gate.py               stops a sweep at the first failure
  stale_write_check.py  detects writes to committed files after FINISHED
  sleep_check.py        voids runs that overlapped host sleep
  job/                  the Flink jobs (Java): RecoveryJob, ChainedExchangeJob, SideOutputChainJob
patches/              fixes, unit tests, upstream drafts
  flink-39085/          the fix (2.3.1 + master), tests, explainer, PR draft
  flink-41456/          backports of the upstream fix (first commit; release-2.3 PR #30350)
docs/                 step-by-step reports and the original specification
evidence/             every run: logs, REST snapshots, listings, verdicts
```

### Run the general checker

```sh
cd harness/job && mvn -q package && cd ../..
python3 -I harness/run_control.py 2.3.0 evidence/demo-affected        # FLINK-39964 control
python3 -I harness/build_bundle.py evidence/demo-affected
python3 -B oracle.py evidence/demo-affected                          # exit 1 = restore fails (expected on 2.3.0)
bash harness/run_rescale.sh evidence/demo 2.3.1 2 3 none ack          # rescale ± delayed ack, gated
```

The step reports run from [`docs/step-1-review.md`](docs/step-1-review.md) to [`docs/step-10-flink-41456-backport.md`](docs/step-10-flink-41456-backport.md). The specification is [`docs/flink-checkpoint-recovery-spec.md`](docs/flink-checkpoint-recovery-spec.md).
