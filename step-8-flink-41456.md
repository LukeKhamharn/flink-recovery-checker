# Step 8: FLINK-41456 reproduced end to end on Flink 2.3.1, and the pending fix verified

## The issue
[FLINK-41456](https://issues.apache.org/jira/browse/FLINK-41456) (Critical, open): a job restored from
an **unaligned** checkpoint with a parallelism change can **silently lose its in-flight data**. This
happens when an exchange that carried in-flight data (a rebalance) becomes a forward edge that is
chained away. Flink has a guard that rejects exactly this restore, but the guard sits after an early
return that only looks at a task's first and last operator. If the operator owning the in-flight
data ends up in the middle of the new chained task, the guard is skipped.

The issue was found and diagnosed by its reporter (Guotao Ding). They opened PR apache/flink#29892,
which moves the guard above the early returns. On 2026-12-12 a committer reported that the
reproduction loses records on `master` 10 of 10 times and is rejected with the PR. The ticket lists
no fix versions.

**What this step adds:** evidence on a **released** version (2.3.1), on a real multi-process cluster
(separate JobManager and TaskManager containers, a fresh cluster for the restore, filesystem
checkpoints), with an **exactly-once FileSink**. It also shows the user-visible size of the loss,
and that the fix still works when backported to the 2.3 line.

## Setup
- `harness/job/.../ChainedExchangeJob.java`: `source(sp) -> map(2, 1 ms/record) -> FileSink(2)`.
  The source->map edge has no explicit partitioner. Checkpoints are unaligned (aligned timeout 0),
  exactly-once, and retained on cancellation, with the hashmap backend and restart strategy none.
- `harness/run_41456.py`:
  1. P runs at `sp=3`.
  2. The harness waits for a completed checkpoint whose **map vertex** has in-flight data
     (`persisted_data > 0`, from REST), cancels P, and selects the latest completed checkpoint.
  3. C is restored on a **fresh cluster** at `sp=2` (bug shape) or `sp=3` (control).
  4. When C finishes, every committed (finished) part file is read. Every number `0..59999` must
     appear exactly once.
- Preconditions are recorded for every run: the selected checkpoint is `UNALIGNED_CHECKPOINT`, the
  map vertex has in-flight bytes, P has two vertices, and in the bug shape C has one chained vertex
  `Source: source -> map -> sink`.
- The fix: `patches/flink-41456/backport-2.3.1.diff` is PR #29892's main-code change applied to
  `release-2.3.1`. It is compiled into a one-class overlay jar mounted as `lib/00-patch.jar`, and the
  stock image is otherwise unchanged.

## Results (`evidence/step-8-results.txt`, raw evidence under `evidence/step-8/`)

| Cell | Runs | In-flight data in the selected checkpoint | C's task layout | Committed output |
|---|---|---|---|---|
| Stock 2.3.1, restore `sp=2` (bug shape) | 4 (trial + 3) | 774–879 KB total; 10–39 KB on map | 1 chained task | **39,145 / 36,852 / 40,485 / 41,862 records missing** (61–70%); 0 duplicates; job FINISHED; no ERROR and no state- or recovery-related WARN on the restore cluster (only the metric-name and delegation-token notices present in every run) |
| Stock 2.3.1, restore `sp=3` (control) | 4 (trial + 3) | 836–886 KB | unchanged (2 tasks) | 60,000 / 60,000 exactly once |
| 2.3.1 + backported fix, `sp=2` | 3 | 782–874 KB | not started | **Restore rejected**: `IllegalStateException: Cannot recover from unaligned checkpoint when topology changes, such that data exchanges with persisted data are now chained.` |
| 2.3.1 + backported fix, `sp=3` (control) | 3 | 760–860 KB | unchanged | 60,000 / 60,000 exactly once (the fix does not break legitimate restores) |

Where the data goes is visible in the logs. In stock run 1, C's map subtasks start at records
13,291 and 35,572. The source readers resumed *after* everything they had already handed to the
network, and that handed-over data, which the checkpoint holds as channel state, was never replayed.

An earlier attempt with the in-flight exchange *after* a keyed operator (`sum(2) -> relay(3)`,
restored at 2) was **rejected** by stock 2.3.1 with the same error. In that shape the new chained
task's first operator has its own input-channel state, so the guard is reached. This matches the
root cause in the ticket: only a chain that starts at a source skips the guard.

## Honest scope
- This is **not** a new bug, and the fix is not mine. The contribution is independent end-to-end
  confirmation on the released 2.3 line, a measurement of the impact, and verification of the
  backported fix.
- The rejection is the PR's intended behavior. A restore that remaps this in-flight data (instead of
  refusing) would be a different, larger change.
