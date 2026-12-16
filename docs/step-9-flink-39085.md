# Step 9: FLINK-39085 corrupts committed exactly-once FileSink output; a fix and its verification

## Summary
[FLINK-39085](https://issues.apache.org/jira/browse/FLINK-39085) (open since 2026-02-13, unassigned,
no comments) reports that after a JobManager failover, a TaskManager can run a **new attempt of a
subtask next to the old attempt of the same subtask**, if the old one is stuck in cancellation. The
reason is that `TaskSlotTable.addTask` only compares `ExecutionAttemptID`s, which change with the
new execution graph. The ticket asks whether this is acceptable, and shows the duplication only
through metrics.

**This step shows it is not acceptable. With Flink's default row-format rolling policy, the stale
attempt writes into a part file after the replacement has resumed and committed it, so the
committed exactly-once output of a job that finished normally is corrupted.** On stock 2.3.1:
- in **11 of 11** runs where the two attempts overlapped, the stale attempt wrote into a
  **committed** file after the job had finished. The file's mtime equals the stale attempt's wake-up
  time within 2 ms (`harness/stale_write_check.py`);
- in 9 of 11, this visibly corrupted the committed output. In the other 2, the replay order put the
  identical row at the stale offset, so identical bytes were rewritten (explained below);
- all 9 controls stayed correct, and no committed file was modified in any of them.

The 11 runs are the trial, bug-1..3, stock-bug-restart-1..3, the fresh-clone run of
`repro-39085.sh`, and local60-stock-bug-restart-1..3. The trial predates mtime recording; its
corruption shows in the bytes.

In the stock and fixed fresh-clone runs, `/REDACTED_WORKSPACE` replaces the local checkout
path in the archived logs and snapshots. The run IDs, timestamps, file names and measurements
are unchanged.

**This is specific to the local/POSIX filesystem writer.** With the same scenario and the same 60 s
hang, the FileSink on S3 and on HDFS was not affected (see "Which filesystems are affected").

A small fix makes the TaskManager reject the replacement while the stale attempt is still present.
With it (final version v3, see "The fix"):
- the overlap does not happen;
- the job recovers correctly when it has a restart strategy, and fails loudly (never corrupts) when
  it does not;
- Flink's `taskexecutor` test package on `master` passes (177/177), including a TaskExecutor-level
  regression test that fails without the fix.

## How the corruption happens (traced by inode in every corrupted run)
1. Sum subtask 0 (chained with the FileSink writer) hangs after checkpoint K=3 in user code that
   ignores interrupts (45 s, like a blocking client call). It holds the in-progress part file open
   at offset ~124 KB.
2. The harness SIGKILLs the active JobManager. The standby wins leadership through ZooKeeper,
   recovers the job, and restores checkpoint 3. The TaskManager survives and re-offers its slots.
3. The TaskManager marks the old attempt FAILED, but its thread is still stuck. The replacement
   attempt is deployed into **the same slot** (same allocation id): a different
   `ExecutionAttemptID`, but the same `ExecutionVertexID`.
4. The replacement **resumes the same in-progress file** (same inode; the recoverable writer
   truncates to the checkpointed offset and appends). It writes ~800 KB more and, at end of input,
   **commits** it (rename to `part-…-0`, same inode).
5. The stale attempt wakes up (in the trial run: 134 ms after the JobManager reported the job FINISHED) and emits
   the record it was holding. The chained sink writer writes that row at **its old offset**, inside
   the already-committed file.

If the replacement replayed the records after checkpoint 3 in exactly the same order, the same row
sits at that offset, and the stale write rewrites identical bytes (stock-bug-restart-2). Otherwise
it lands mid-line or over a row of different length. A line is garbled and its neighbors are lost,
for example `{"spl{"split":"A","seq":2596,...}` followed by `lit":"A","seq":2614,...}`.

## Results (`evidence/step-9-results.txt`, `step-9-fix-results.txt`, `step-9-fix-v2-results.txt`)

| Cell | Runs | Two attempts overlapped | Committed output |
|---|---|---|---|
| **Stock: hang + default rolling + only the JobManager killed** (trial, bug-1..3) | 4 | 4/4 | **corrupted 4/4** (1–2 garbled lines, 1–2 rows lost, 1 duplicate in one run) |
| **Stock, same + restart strategy** (stock-bug-restart-1..3) | 3 | 3/3 | **corrupted 2/3**; run 2 rewrote identical bytes |
| `repro-39085.sh` from a fresh `git clone` (stock, then fix v2) | 1 + 1 | stock yes; fixed no (17 rejections) | stock: committed file written 1.4 s after FINISHED, identical bytes; fixed: correct |
| Control: no hang (ctl-nohang) | 3 | no | correct 3/3 |
| Control: hang, `OnCheckpointRollingPolicy` (no in-progress file survives a checkpoint) (ctl-onckpt) | 3 | **3/3** | correct 3/3. The overlap alone is not enough; the resumed file is the shared resource. |
| Control: hang, JobManager **and** TaskManager killed, spare TaskManager (ctl-killall) | 3 | no stale attempt exists | correct 3/3 |
| **Fix v1 + restart strategy** | 3 | **no** (17 rejected deployments each, then a clean restore) | correct 3/3 |
| **Fix v1, no restart strategy** | 3 | no | job **FAILED** with the rejection message; 0 corrupt lines |
| Fix v1, controls (no hang; JobManager + TaskManager killed) | 6 | no | correct 6/6 |
| **Fix v2 (final) + restart strategy** | 3 | **no** (17 rejected deployments each, then a clean restore) | correct 3/3 |
| **Fix v2, no restart strategy** | 3 | no | job **FAILED** with the rejection message (4 rejections); 0 corrupt lines |
| Fix v2, controls (no hang; JobManager + TaskManager killed) | 6 | no | correct 6/6 |
| **Fix v3 (final) + restart strategy** (`step-9-fix-v3-results.txt`) | 3 | **no** (16–17 rejected deployments each) | correct 3/3; no committed file modified after FINISHED |
| **Fix v3, no restart strategy** | 3 | no | job **FAILED** with the rejection message (4 rejections); 0 corrupt lines |
| Fix v3, controls (no hang; JobManager + TaskManager killed) | 6 | no | correct 6/6 |

The trigger needs all of these:
- ZooKeeper HA, with the TaskManager surviving a JobManager failover;
- a task that does not react to cancellation for longer than the failover takes (and shorter than
  `task.cancellation.timeout`, default 180 s, after which the watchdog kills the TaskManager);
- FileSink row format with a rolling policy that keeps part files in progress across checkpoints
  (`DefaultRollingPolicy` is the row-format default);
- a filesystem whose writer does not fence the stale copy: the local/POSIX writer (tested through a
  Docker bind mount on macOS). On HDFS and S3, the same scenario left committed output intact (see
  below).

## The fix
### Final: v3 (`patches/flink-39085/fix-39085-master.diff`; on 2.3.1: `fix-39085-v3-2.3.1.diff`)
- `TaskExecutor.submitTask` first asks the slot table for an attempt of the same job and
  `ExecutionVertexID` from a different `ExecutionGraphID`
  (`TaskSlotTable.getAttemptOfSameSubtaskFromOtherExecutionGraph`, over all tasks on the
  TaskManager). If there is one, it rejects the task with "Could not submit task … because attempt …
  of the same subtask from a previous execution graph has not terminated yet."
- Why v3 replaced v2: v2 made the same decision inside `TaskSlotTableImpl.addTask`, but `submitTask`
  calls `addTask` only after creating the attempt's `TaskMetricGroup` (with a back-pressure gauge)
  and, with file merging enabled, a `FileMergingSnapshotManager` registration. Only a running task
  closes its metric group, so every rejected attempt left one registered until the job released its
  last slot on the TaskManager. With 16–17 rejections per failover that is a real leak. v3 checks
  before creating anything. The end-to-end behavior is the same.
- Tests (on `master`): a `TaskExecutorSubmissionTest` test runs an attempt that swallows interrupts,
  cancels it, and submits the same subtask from a new execution graph: rejected; after the old
  attempt has terminated and left the table, the new one runs. Without the check it fails at once.
  Plus a speculative-execution test at the same level and three `TaskSlotTableImplTest` tests for the
  lookup. My first version of the TaskExecutor test hung instead of failing when the check was
  removed (closing the environment waited for the stuck task); it now releases the task in `finally`.

### v2 (`patches/flink-39085/fix-39085-v2-2.3.1.diff`, 31 changed lines), superseded by v3
- `TaskSlotTableImpl.addTask` returns false if the TaskManager still holds a task of the **same
  job** and **same `ExecutionVertexID`** from a **different `ExecutionGraphID`**. A stale attempt
  leaves the table only when its thread has terminated, so an attempt stuck in cancellation is still
  visible. Concurrent attempts within one execution graph (speculative execution) are unaffected.
- `ExecutionAttemptID.getExecutionGraphId()` getter.
- `TaskExecutor.submitTask` rejection message names this case.

v1 (rejecting any attempt of the same subtask) was refined into v2 after noticing it would also
block speculative execution. Both behave identically in the end-to-end scenario, since the stale
attempt is from another execution graph.

### Unit tests (`patches/flink-39085/unit-test-harness`, Flink 2.3.1's own compiled tests, JDK 21)
- New in `TaskSlotTableImplTest`:
  - `testRejectsAttemptOfSameSubtaskFromPreviousExecutionGraph` fails on stock and passes with the
    fix;
  - `testAllowsConcurrentAttemptsOfSameSubtaskInSameExecutionGraph` (speculative execution) and
    `testAllowsAttemptOfOtherSubtaskFromOtherExecutionGraph` pass on both.
- `TaskExecutorSubmissionTest`: 4 tests submitted two different tasks whose ids shared vertex
  `0…0`, subtask 0, and differed only in a random execution graph id, a combination a real
  JobManager cannot produce. Each now gets its own `JobVertexID` (8 call sites).
- Whole `org.apache.flink.runtime.taskexecutor` package: **169/169 with the fix**. Stock: 168/169,
  where the only failure is the new regression test.

## Which filesystems are affected (`evidence/step-9-s3/`, `evidence/step-9-hdfs/`)
Same scenario as stock-bug-restart, with a 60 s hang so the stale copy wakes well after the job
finished (15–17 s in every run below). Only the FileSink's filesystem differs.

| Filesystem | Runs | Copies overlapped | Committed file written after FINISHED | Committed output |
|---|---|---|---|---|
| Local/POSIX (`local60-stock-bug-restart-1..3`) | 3 | 3/3 | **3/3** (mtime = wake-up time) | **corrupted 3/3** |
| S3: LocalStack 4, `flink-s3-fs-hadoop` (`s3-stock-bug-restart-1..3`) | 3 | 3/3 | 0/3 (ETag and size unchanged) | exact 3/3 |
| HDFS: Apache Hadoop 3.4.1, 1 NameNode + 1 DataNode (`hdfs-stock-bug-restart-1..3`, trial) | 4 | 4/4 | 0/4 (size and mtime unchanged) | exact 4/4 |

Why the filesystems differ, from Flink's recoverable writers (master):
- **Local** (`LocalRecoverableFsDataOutputStream`):
  - the original attempt opened the in-progress file with `WRITE`, so its channel keeps its own
    position;
  - the replacement reopens the same file with `APPEND` and `truncate()`s it, and nothing fences
    the old channel;
  - the old attempt's write lands at its stale position, inside what has since been committed.
- **HDFS** (`HadoopRecoverableFsDataOutputStream`): on resume, Flink calls `recoverLease()`, so the
  NameNode revokes the old writer's lease. The NameNode log shows "Recovering [Lease. Holder:
  DFSClient_…]" in every HDFS run, and the stale copy cannot write to the file any more.
- **S3** (`S3RecoverableFsDataOutputStream`): data is buffered in a local temp file and only
  uploaded at checkpoints, commits or 5 MB part boundaries. The stale copy's late record stayed
  local. A completed S3 object cannot be modified, only replaced.
  - Not tested: a stale copy that writes ≥ 5 MB after waking, which would try to upload a part to
    an already-completed multipart upload.

So the corruption needs a FileSink on a local or shared POSIX path: local disk, NFS, or a
Kubernetes/EFS-style volume mount. The concurrent attempts themselves happen regardless of
filesystem (3/3 overlap on S3, 4/4 on HDFS); whether they cause damage depends on whether the
shared resource fences the stale writer. The fix removes the concurrency itself.

### Harness issues in this step (kept in `evidence/step-9-hdfs/aborted/`)
- The Hadoop client-lib copy ran as a non-root user and could not write the Docker volume.
- `hdfs` CLI calls are slow in the emulated amd64 container: checkpoint 3 was subsumed before the
  harness read it. Listings now use one WebHDFS request.
- Flink's S3 writer leaves incomplete-part temp objects (`_part-…_tmp_…`) next to the output. The
  mirror moves them to `data/s3-temp-objects/`; they are not committed files.

### Host sleep (4 v2 runs voided and rerun)
`harness/sleep_check.py` compares each run's container-log span with the Mac's power log. Four v2
runs overlapped an idle sleep, which suspends the Docker VM. One printed "pass" without testing
anything: the hang ended before the replacement arrived. All four are kept in
`evidence/step-9/invalid-host-sleep/` and were rerun under `caffeinate -i`. The v2 rows above count
only the valid runs. No other step-9 run overlapped a sleep.

## Honest scope
- The duplication itself was reported by someone else. What is new here:
  - the demonstration that it corrupts committed exactly-once output, the exact mechanism, and the
    controls that isolate it;
  - a fix with tests, verified end to end.
- The hang is simulated in user code, as in the original report. Real-world causes include blocking
  I/O, native calls, or client libraries that swallow interrupts.
- On Flink `master` (commit in `patches/flink-39085/fix-39085-master.base`), v3
  (`evidence/step-9-master/v3-*.log`):
  - `taskexecutor` test package: 177/177; without the check in `submitTask`, the new TaskExecutor
    test fails;
  - `FileSinkSpeculativeITCase` 1/1 and `SpeculativeExecutionITCase` 13/13;
  - `flink-runtime` `mvn verify` passes: 10,470 unit tests and 451 integration tests, 0 failures or
    errors (433 + 6 skipped by the suite), with the Spotless check (`v3-flink-runtime-verify.log`).
- v2 on the previous `master` snapshot (`fix-39085-v2-master.base`):
  - `taskexecutor` test package: 175/175 with the fix; stock 174/175, where the only failure is the
    new regression test;
  - `FileSinkSpeculativeITCase` passes. Its log shows the speculative attempt accepted on the same
    TaskManager while the original was still running;
  - with a v1-style check (no execution-graph condition), that test **fails**, which confirms the
    v1 → v2 refinement was needed;
  - `SpeculativeExecutionITCase`: 13/13.
  Flink's CI across all modules has not been run; that happens on the PR.
