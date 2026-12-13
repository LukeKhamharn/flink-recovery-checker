# Fix for FLINK-39085 (tested on Flink 2.3.1)

## Final: v2, `fix-39085-v2-2.3.1.diff` (against tag `release-2.3.1`, 31 changed lines)
- `TaskSlotTableImpl.addTask` refuses a task when the TaskManager still holds a task of the same job
  with the same `ExecutionVertexID` (job vertex + subtask index) from a **different execution
  graph**. The previous attempt is removed from the table only when its thread has terminated, so a
  copy stuck in cancellation is still visible. Concurrent attempts within one execution graph
  (speculative execution) are not affected.
- `ExecutionAttemptID.getExecutionGraphId()` getter.
- `TaskExecutor.submitTask` puts that case in its rejection message.

The JobManager sees a failed deployment. With a restart strategy, it retries until the stale attempt
is gone. Without one, the job fails loudly. In neither case do the two attempts run concurrently.

`flink-39085-fix-v2-2.3.1.jar` holds the recompiled classes (javac --release 17, against the image's
flink-dist-2.3.1.jar). It is mounted by `harness/run_failover.py --patch`. For the end-to-end runs,
see `evidence/step-9-fix-v2-results.txt` and `evidence/step-9-fix-v2-rerun-results.txt`.

## Tests
- `tests-TaskSlotTableImplTest.diff` adds 3 tests:
  - the stale attempt from another execution graph is rejected, and is accepted after removal;
  - speculative attempts are allowed;
  - another subtask is allowed.
- `tests-TaskExecutorSubmissionTest.diff`: 4 tests used two task ids that shared vertex `0…0`,
  subtask 0, and differed only in a random execution graph id. They now get distinct `JobVertexID`s.
- `unit-test-harness/` runs Flink's own `taskexecutor` test package against the patched classes:
  169/169 with the fix. Stock: 168/169, where the only failure is the new regression test.

## Superseded: v1, `fix-39085-2.3.1.diff` and `flink-39085-fix-2.3.1.jar`
Rejected any other attempt of the same subtask, whatever its execution graph. That would also block
speculative execution. Its end-to-end results (`evidence/step-9-fix-results.txt`) match v2's.
