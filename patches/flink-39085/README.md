# Fix for FLINK-39085

## Final: v3
`fix-39085-master.diff` against Flink `master` at `fix-39085-master.base` (8 files: 4 main, 4 test).
`fix-39085-v3-2.3.1.diff` is the same main-code change against tag `release-2.3.1` (48 added lines),
and `flink-39085-fix-v3-2.3.1.jar` holds its recompiled classes for the end-to-end runs.

- `TaskExecutor#submitTask` rejects a task while the TaskManager still holds an attempt of the same
  subtask (same job, same `ExecutionVertexID`) from a **different execution graph**. A task is
  removed from the slot table only once its thread has terminated, so an attempt stuck in
  cancellation is still visible. The check runs first, before anything is set up for the new attempt.
- `TaskSlotTable#getAttemptOfSameSubtaskFromOtherExecutionGraph` does the lookup over all tasks of
  the TaskManager (`TaskSlotTableImpl`; the two test implementations delegate or return empty).
- `ExecutionAttemptID#getExecutionGraphId()` getter.
- Attempts within one execution graph (speculative execution) are not affected.

The JobManager sees a failed deployment. With a restart strategy it retries until the stale attempt
is gone; without one, the job fails loudly. In neither case do the two attempts run concurrently.

### Why v3 replaced v2
v2 made the same decision inside `TaskSlotTableImpl#addTask`. But `submitTask` calls `addTask` only
after it has set up the new attempt: its `TaskMetricGroup` (with a back-pressure gauge) and, when
file merging is enabled, a `FileMergingSnapshotManager` registration. A task's metric group is closed
only by the task itself, so for each rejected attempt it stayed registered, and visible to metric
reporters, until the job released its last slot on that TaskManager. The old duplicate-id rejection
in that place was practically unreachable; FLINK-39085's rejection happens on every retry (16–17
times per failover in the end-to-end runs). v3 decides before any of that is created.

## Tests (in `fix-39085-master.diff`)
- `TaskExecutorSubmissionTest`:
  - `testRejectsTaskWhileAttemptOfSameSubtaskFromPreviousExecutionGraphHasNotTerminated`: a running
    attempt that swallows interrupts is cancelled; a new attempt of the same subtask from a new
    execution graph is rejected; once the old attempt has terminated and left the table, the new
    attempt is accepted and runs. **Fails without the check** (the new attempt is acknowledged).
  - `testAcceptsConcurrentAttemptsOfSameSubtaskFromSameExecutionGraph` (speculative execution).
  - 8 existing calls that built two task ids differing only in a random execution graph id now use
    distinct `JobVertexID`s.
- `TaskSlotTableImplTest`: the lookup finds the other-graph attempt and stops finding it after
  removal; it ignores the same graph and other subtasks.

## Results
- `taskexecutor` test package on `master` with v3: 177/177. Without the check in `submitTask`, the new
  rejection test fails (in 0.03 s, not a hang).
- `FileSinkSpeculativeITCase` 1/1 and `SpeculativeExecutionITCase` 13/13 with v3.
- End to end on 2.3.1 (`evidence/step-9-fix-v3-results.txt`): exact output 3/3 with a restart
  strategy (16–17 rejections each, no overlap), the job fails loudly 3/3 without one, controls exact
  6/6, and no committed file modified after the job finished.
- `flink-runtime` `mvn verify` with v3: 10,470 unit and 451 integration tests, 0 failures or errors,
  Spotless check included (`evidence/step-9-master/v3-flink-runtime-verify.log`).

## Superseded
- v2 (`fix-39085-v2-2.3.1.diff`, `fix-39085-v2-master.diff`, `flink-39085-fix-v2-2.3.1.jar`,
  `tests-*.diff`, `unit-test-harness/`): the check in `TaskSlotTableImpl#addTask`. Same end-to-end
  results as v3 (`evidence/step-9-fix-v2-results.txt`, `step-9-fix-v2-rerun-results.txt`).
  The 2.3.1 unit-test harness ran Flink 2.3.1's compiled tests against v2: 169/169. It does not apply
  to v3, whose interface method the compiled 2.3.1 test implementations of `TaskSlotTable` lack.
- v1 (`fix-39085-2.3.1.diff`, `flink-39085-fix-2.3.1.jar`): rejected any other attempt of the same
  subtask, whatever its execution graph, which would also block speculative execution.
