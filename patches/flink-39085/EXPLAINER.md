# FLINK-39085: what you need to be able to explain

Flink's contribution rules say the PR author must be able to explain the design, code and tests and
answer review. Read this before posting. Every claim links to evidence in this repo.

## The bug in one paragraph
- Every run of a task has an id, `ExecutionAttemptID` = (execution graph id, subtask id, attempt
  number). After a JobManager failover, the new JobManager builds a **new execution graph**, so every
  task gets new ids.
- A TaskManager decides whether it is "already running this task" by comparing ids
  (`TaskSlotTableImpl.addTask` → `TaskSlot.add`). If the old copy of a subtask is stuck (user code
  ignoring interrupts), the TaskManager sees a different id and starts the new copy next to it.
- Both copies then use the same external resources. For FileSink:
  - the new copy resumes the old in-progress file, writes, and commits it;
  - the old copy wakes up later and writes at its old offset **inside the committed file**.

## The fix
- `addTask` refuses a task if the TaskManager still holds a task of the same job, with the same
  `ExecutionVertexID` (same operator + subtask index), from a **different** execution graph.
- Why "different execution graph": **speculative execution** deliberately runs two attempts of one
  subtask at once, possibly on the same TaskManager. Those share an execution graph.
  - My first version (v1) rejected any second attempt. It broke Flink's `FileSinkSpeculativeITCase`
    (`evidence/step-9-master/FileSinkSpeculativeITCase-v1-like.log`).
  - The final version (v2) passes it. The log shows the speculative attempt `#1` accepted on the
    same TaskManager while `#0` was still running.
- Why the old copy is still visible: a task is removed from the slot table only when its thread has
  actually ended (`Task.doRun` calls `notifyFinalState()` in its `finally` block, on the task's own thread, and that is what leads to `TaskExecutor.unregisterTaskAndNotifyFinalState` → `removeTask`). FAILED/CANCELING status alone
  does not remove it.
- What the JobManager sees: a failed deployment ("TaskManager already contains a task for id …, or a
  not yet terminated attempt …").
  - With a restart strategy, it retries; in my runs, deployment succeeded after 17 rejections, once
    the old copy ended.
  - Without one, the job fails, which is loud and correct, instead of silently corrupting data.

## Likely review questions
- **"Is the scan over all tasks slow?"** It runs once per task submission and loops over the tasks
  on that one TaskManager (usually tens). Not on the per-record path.
- **"Why not fix the FileSink instead?"** The sink is only where it became visible. Any sink or
  operator with external side effects (Kafka transactions, JDBC) can be hit by two live copies of a
  subtask. The TaskManager is the one place that knows both copies exist.
- **"Does this affect S3/HDFS users?"** Not the corruption, in my tests. HDFS revokes the old
  writer's lease when the new one resumes, and S3 buffers the late write locally and never uploads
  it (S3 3/3, HDFS 4/4 intact). It affects local/POSIX paths (local disk, NFS, mounted volumes):
  corrupted 3/3 with the same timing. The two concurrent copies happen on every filesystem, and
  other sinks or side effects without fencing could be hit too. That's why the fix is in the
  TaskManager.
- **"Can a task stuck forever block recovery forever?"** No. `task.cancellation.timeout` (default
  180 s) kills the TaskManager when a task does not cancel. The job then recovers on other
  TaskManagers. Before the fix, the stuck copy kept running next to the new one for up to that long.
- **"Why did tests in TaskExecutorSubmissionTest change?"** They submitted two different tasks
  whose ids differed only in a random execution graph id, with the same vertex 0 and subtask 0. A
  real JobManager never produces that. Each task now gets its own `JobVertexID`.
- **"Did you test on master?"** Yes, commit in `fix-39085-master.base`:
  - the `taskexecutor` package: 175/175 with the fix; 174/175 without it, where the only failure is
    the new regression test;
  - `FileSinkSpeculativeITCase` passes;
  - the end-to-end Docker runs were on 2.3.1, where the code is identical.

## Interview version (30 seconds)
"I built a fault-injection checker for Flink's exactly-once recovery. It showed that an open,
unassigned ticket, reported as just 'duplicate tasks after JobManager failover', actually corrupts
data the sink had already committed. In every run where the two copies overlapped (11 of 11), a stuck
old task wrote into a file its replacement had already committed. In 9 of 11, that visibly corrupted
the data. S3 and HDFS were safe, because they fence the stale writer; local and NFS-style paths
aren't. I traced it by inode through the file's whole life. I wrote a ~25-line
fix in the TaskManager. My first version broke speculative execution, which Flink's own test
caught, so I narrowed it to attempts from a previous execution graph. The result: no corruption in
any fixed run, and Flink's test suite passes."
