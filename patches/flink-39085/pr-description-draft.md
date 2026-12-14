DRAFT, for Lucas. Open this only after being assigned FLINK-39085 on Jira. Not posted.
Code: `fix-39085-master.diff` (v3) on `master` at `fix-39085-master.base`. Rebase before opening.

Commit message (one commit):

    [FLINK-39085][runtime] Reject a task while an attempt of its subtask from a previous execution graph is running

    After a JobManager failover, a TaskExecutor that survived could start the new attempt of a
    subtask while the attempt of the same subtask from the previous execution graph was still
    running, e.g. stuck in cancellation. Both then wrote to the same resumed FileSink part file.

    TaskExecutor#submitTask now rejects such a task before setting anything up for it, so the
    deployment fails and is retried by the restart strategy once the old attempt has terminated.
    Attempts within the same execution graph (speculative execution) are not affected.

PR title:

    [FLINK-39085][runtime] Reject a task while an attempt of its subtask from a previous execution graph is running

PR body:

## What is the purpose of the change

After a JobManager failover, a surviving TaskExecutor can run a new attempt of a subtask next to the
attempt from the previous execution graph, if that one is stuck in cancellation (FLINK-39085).
`TaskExecutor#submitTask` only rejects a duplicate `ExecutionAttemptID`, and the ids differ between
execution graphs.

With a row-format FileSink on a local/POSIX path and the default rolling policy, this corrupts
committed output: the new attempt resumes and commits the in-progress part file, and when the old
attempt wakes up, it writes at its stale offset inside the committed file. Reproduction and data are
in the JIRA comment.

## Brief change log

- `TaskExecutor#submitTask` rejects a task while the slot table holds a task of the same job and
  `ExecutionVertexID` from a different `ExecutionGraphID`. A task leaves the table only once its
  thread has terminated. The check runs before the task's metric group and other per-attempt
  resources are created, so a rejected attempt leaves nothing behind.
- `TaskSlotTable#getAttemptOfSameSubtaskFromOtherExecutionGraph`.
- `ExecutionAttemptID#getExecutionGraphId()`.

## Verifying this change

- `TaskExecutorSubmissionTest#testRejectsTaskWhileAttemptOfSameSubtaskFromPreviousExecutionGraphHasNotTerminated`:
  an attempt that swallows interrupts is cancelled, a new attempt of its subtask from a new execution
  graph is rejected, and once the old attempt is gone the new one runs. It fails without the change.
- `TaskExecutorSubmissionTest#testAcceptsConcurrentAttemptsOfSameSubtaskFromSameExecutionGraph`.
- `TaskSlotTableImplTest`: three tests for the lookup.
- Existing `TaskExecutorSubmissionTest` tests that built two task ids differing only in a random
  execution graph id (same vertex, subtask 0) now use distinct `JobVertexID`s.
- Existing speculative execution tests pass: `FileSinkSpeculativeITCase` (one TaskManager, so the
  speculative attempt is deployed next to the original) and `SpeculativeExecutionITCase`.
- `mvn verify` of `flink-runtime` passes locally.
- Manually verified on 2.3.1 (Docker, ZooKeeper HA, one TaskManager; the active JobManager killed
  while one subtask ignores interrupts for 45 s):
  - without the change, the old attempt wrote into a committed part file in 11/11 runs on a local
    path (visible corruption in 9/11); on S3 and HDFS the attempts also overlapped, but those
    filesystems fenced the stale writer;
  - with it, the deployment is rejected until the old attempt ends, and output is exact (3/3);
  - without a restart strategy, the job fails instead (3/3).

## Does this pull request potentially affect one of the following parts:

- Dependencies (does it add or upgrade a dependency): no
- The public API, i.e., is any changed class annotated with `@Public(Evolving)`: no
- The serializers: no
- The runtime per-record code paths (performance sensitive): no (task submission only; the check
  scans the TaskExecutor's own tasks)
- Anything that affects deployment or recovery: JobManager (and its components), Checkpointing,
  Kubernetes/Yarn, ZooKeeper: yes (after a failover, deploying a subtask can be delayed until its
  old attempt terminates)
- The S3 file system connector: no

## Documentation

- Does this pull request introduce a new feature? no
- If yes, how is the feature documented? not applicable
