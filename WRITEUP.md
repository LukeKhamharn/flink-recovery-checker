# When "duplicate tasks" means corrupted data: FLINK-39085

*How a fault-injection checker for Apache Flink turned an open, unassigned ticket into a reproducible data-corruption bug, and how I tested a fix for it.*

## The promise being tested

Flink promises **exactly-once** results: if a job crashes and recovers from a checkpoint, its
committed output should look as if nothing had happened, with no lost rows, no duplicates, and no
garbage. I built a checker to test that promise under real failures:
- real Flink 2.3.1 clusters in Docker;
- faults: SIGKILLs, ZooKeeper JobManager failover, rescaling, unaligned checkpoints;
- an offline oracle that recomputes every expected output row from an input manifest frozen before
  the job starts, then compares the committed files row by row.

Most scenarios passed, which is what you'd hope for. Two did not.

## The ticket

[FLINK-39085](https://issues.apache.org/jira/browse/FLINK-39085), open since February:
- After a JobManager failover, a TaskManager can end up running **two copies of the same subtask**:
  the old one, stuck while being cancelled, and the new one deployed by the recovered JobManager.
- The report shows this through duplicated metrics and asks whether it is a problem. Nobody had
  answered.

The reason it happens is small. A TaskManager decides "I already run this task" by comparing
`ExecutionAttemptID`s. After a failover, the new JobManager builds a new execution graph, so every
id is new, even for a subtask whose old copy is still stuck on that TaskManager.

## Making it hurt

Duplicate metrics are harmless. I wanted to know whether the two copies could damage committed
output. For that, they need a shared resource. The FileSink is a good candidate:
- with Flink's default row-format rolling policy, a part file stays *in progress* across
  checkpoints;
- on restore, the new copy **resumes the same file**: it truncates it to the checkpointed length and
  appends.

So the scenario was:
1. One subtask blocks right after checkpoint 3 in code that ignores interrupts, like a blocking
   client call.
2. SIGKILL the active JobManager. The standby takes over through ZooKeeper; the TaskManager
   survives.
3. Let the job finish, then check the committed files.

**Result on stock Flink 2.3.1:**
- In **all 11 runs** where the two copies overlapped, the stuck copy wrote into a *committed* file
  after the job had finished. The file's modification time matches the moment the stuck copy woke
  up, to within 2 ms.
- In 9 of the 11, that write visibly corrupted the output.
- The job reported FINISHED and nothing was logged as an error.

A committed file contained lines like:

```
{{"split":"B","seq":2604,"key":"B-k12","value":1,"sub":0}
```

## Figuring out exactly what happened

I recorded the inode, size and timestamp of every sink file at several points, and followed one file
through its life:
- During the hang: an in-progress file of about 124 KB, held open by the stuck copy.
- After recovery: the **same inode**, now about 800 KB. The replacement resumed it and kept writing.
- At end of input: the **same inode**, renamed to its final committed name.
- Then the stuck copy woke up, in one run **134 ms after the job reported FINISHED**. It emitted
  the record it had been holding, and its writer wrote it at its own stale offset, **inside the
  already-committed file**.

That also explained the two runs whose bytes were intact. The replacement had replayed records in
exactly the same order, so the same row already sat at that offset, and the stale write rewrote
identical bytes. The write still happened, and the file's modification time proves it. Whether it
corrupts your data is luck.

Controls ruled out the other explanations; each removes one ingredient:

| Control | Result |
|---|---|
| No hang | correct 3/3 |
| A rolling policy that never resumes in-progress files | correct 3/3, *even though the two copies still overlapped* |
| Kill the TaskManager too, so no stale copy can survive | correct 3/3 |

## The fix

The TaskManager is the one place that can see both copies. So when a task arrives, the TaskManager
now rejects it if an attempt of the **same subtask from a different execution graph** is still in
its slot table. A task leaves the table only when its thread has actually exited, so a stuck copy stays
visible.
- With a restart strategy, the JobManager keeps retrying the deployment (16–17 rejections per run)
  until the old copy is gone, then recovers normally. Output was exact in 3/3 runs.
- Without a restart strategy, the job fails loudly (3/3) instead of silently corrupting data.

**My first version was wrong.** It rejected *any* second attempt of the same subtask. That breaks
**speculative execution**, where Flink deliberately runs two attempts of a slow subtask side by
side. Flink's own `FileSinkSpeculativeITCase` failed with it. Narrowing the check to "a different
execution graph" fixed that.

**My second version had a quieter problem.** It made the decision deep inside the slot table, after
the TaskManager had already created the new attempt's metric group. Only a running task closes its
metric group, so each rejection, 16–17 per failover, would have left a phantom task's metrics
registered. I found it while writing a TaskManager-level test, and moved the check to the very
start of task submission, before anything is created.

That test also caught a bug in itself: with the fix removed, it hung instead of failing, because
shutting down the test environment waited for the stuck task. It now always releases the task.

On Flink `master`:
- the `taskexecutor` test package passes 177/177;
- the new TaskManager-level test fails without the fix;
- both speculative-execution integration tests pass.

## A detour worth mentioning

Twice during the project, a JobManager seemed to "go silent" mid-run, and I recorded both as
unexplained. Later, four test runs failed in a way that made no sense, and one of them printed a
meaningless "pass". Comparing run timestamps with the Mac's power log explained all of them: the
laptop had gone to sleep, which suspends the Docker VM. Now every run is checked against the power
log, and the matrices run under `caffeinate`. The lesson I took: a checker has to check its own
environment too.

## Does it happen on S3 and HDFS?

Most production FileSinks write to S3 or HDFS, not a local disk, so I ran the same scenario against
LocalStack S3 and a real HDFS 3.4.1 cluster. I also made the hang longer, so the stuck copy woke
15–17 s after the job finished, and reran the local filesystem with that same timing.

| Filesystem | Committed output |
|---|---|
| Local / POSIX | corrupted 3/3 |
| S3 | intact 3/3 |
| HDFS | intact 4/4 |

The two copies overlapped every time. What differs is whether the storage **fences** the stale
writer:
- **HDFS:** when the replacement resumes the file, Flink asks the NameNode to revoke the old writer's
  lease. The NameNode log shows it happening in every run.
- **S3:** the late data stays in a local buffer and is never uploaded. Committed S3 objects can't be
  modified in place anyway.
- **Local:** the replacement reopens the file in append mode and truncates it, but the old copy's
  file channel stays open at its old position. Nothing stops it from writing.

So the corruption is real, but specific to local or shared POSIX paths (local disk, NFS, mounted
volumes). The bug underneath, two live copies of one subtask, affects everyone. Whether it does
damage depends on what those copies share. That's why the fix belongs in the TaskManager rather than
in one filesystem.

## Status and limits

- **Corruption shown on a local filesystem** (a Docker bind mount); S3 and HDFS were tested and were
  not corrupted in this scenario.
- **The hang is simulated in user code,** as in the original ticket.
- **Upstream:** the evidence and the fix are going to the Flink Jira ticket, with a pull request to
  follow.

Code, raw evidence for every run, and a one-command reproduction:
https://github.com/LukeKhamharn/flink-recovery-checker (`./repro-39085.sh`).
