# Candidate fix for FLINK-39085 (tested on Flink 2.3.1)

`fix-39085-2.3.1.diff` (against tag `release-2.3.1`):
- `TaskSlotTableImpl.addTask` refuses a task when the TaskManager still holds a task of the same job
  with the same `ExecutionVertexID` (job vertex + subtask index), whatever its attempt number or
  execution graph. The previous attempt is removed from the table only when its thread has
  terminated, so a copy stuck in cancellation is still visible.
- `TaskExecutor.submitTask` puts that case in its rejection message.

The JobManager sees a failed deployment. With a restart strategy, it retries until the stale attempt
is gone. Without one, the job fails loudly. In neither case do the two attempts run concurrently.

`flink-39085-fix-2.3.1.jar` holds the two recompiled classes and their inner classes (javac
--release 17, against the image's flink-dist-2.3.1.jar), for `harness/run_failover.py --patch`.
