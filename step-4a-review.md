# Step 4a review: aligned 2→3 rescale, fault-free and with one delayed acknowledgment

**Result.** On Flink 2.3.1, all 6 runs passed. In each one:
- the fresh job restored at parallelism 3 from a parallelism-2 checkpoint;
- keyed state demonstrably moved between subtasks;
- every committed row matched the frozen manifest: 60,000 rows, 0 missing, 0 duplicates, 0 unexpected, 0 wrong values.

**No new bug.** Stopped here for review, as requested.

## Setup

These are the step 3 runs with one change: job P runs at parallelism 2, and the fresh job C is submitted at parallelism 3 (`--p-before 2 --p-after 3`). Everything else is held fixed:
- the same job graph and UIDs, max parallelism 128, RocksDB incremental, aligned checkpoints;
- the same 1.5 s interval and 3 s timeout in P;
- the same frozen manifest.

The TaskManager has 4 slots. Restore mode is the default (NO_CLAIM). C is a fresh cluster with no HA state, as before.

| Cell | P before cancel | Selected checkpoint |
|---|---|---|
| `none` (control) | No fault. The harness waits for a completed checkpoint ≥ 5, then cancels. | Latest completed at cancel: **6** in all 3 runs |
| `ack` | Sum subtask 0 sleeps 8 s in `snapshotState(3)`. Checkpoint 3 expires (JobManager log). The harness waits for a checkpoint *triggered after* the delay ended to complete, then cancels. | **10** in all 3 runs |

## Evidence that keyed state moved

`harness/moved_state.py` writes `raw/moved-state.json` for each run. Each output row now carries `sub`, the sum subtask that produced it. `oracle.py` ignores the extra field: it compares only split, seq, key and value. A row is attributed to P if its writer UUID was already in the sink before the restore (`raw/listings/sink-before-restore.json`), and to C otherwise.

- **C's RocksDB restore ranges** (TaskManager log): `(1/3) [0, 42]`, `(2/3) [43, 85]`, `(3/3) [86, 127]`. P's ranges were [0, 63] and [64, 127].
- **31 of 64 keys** were produced by a different subtask after the restore than before, in all 6 runs. The count is the same every time because key-group assignment is deterministic.
- **Restored state per key:** for all 64 keys, the first value C emitted minus that row's delta equals the running sum of every earlier manifest row for that key. 0 mismatches. **Correction:** an earlier version of this report said 59 of 64 keys had nonzero restored state in every run. That was generalized from one trial run. The actual counts are: none runs **57, 59, 15**; ack runs **58, 59, 59** (`raw/moved-state.json` → `keys_with_nonzero_restored_state`). In none-3, the expected running sum at the restore point happened to be 0 for 49 keys, and the restored state matched that. The claim that holds in all 6 runs is that **every one of the 64 keys** restored exactly the expected running sum, including the 31 keys that moved.

## Results (`evidence/step-4a/`, `results.txt`)

| Run | Fault happened | Selected | Restore | Output | Keys moved | State mismatches |
|---|---|---|---|---|---|---|
| rescale-none-2-to-3-1 | n/a | 6 | pass | pass, 0 diffs | 31/64 | 0 |
| rescale-none-2-to-3-2 | n/a | 6 | pass | pass | 31/64 | 0 |
| rescale-none-2-to-3-3 | n/a | 6 | pass | pass | 31/64 | 0 |
| rescale-ack-2-to-3-1 | 8 s delay on checkpoint 3, which expired | 10 | pass | pass | 31/64 | 0 |
| rescale-ack-2-to-3-2 | 8 s delay on checkpoint 3, which expired | 10 | pass | pass | 31/64 | 0 |
| rescale-ack-2-to-3-3 | 8 s delay on checkpoint 3, which expired | 10 | pass | pass | 31/64 | 0 |

The fault evidence for each ack run is the pair of `FAULT_DELAY_ACK_BEGIN/END` lines, 8.0 s apart, in the TaskManager log, plus `Checkpoint 3 of job … expired before completing` in the JobManager log.

## Observations and limits

- The rescale happens only at **restore**, from a checkpoint taken after the fault had healed. The fault and the rescale don't overlap in time. Overlapping them is a separate cell.
- Only 2→3 has been tested. 3→2, unaligned checkpoints, CLAIM mode with a rescale, and two restores in a row are untested.
- The `sub` field was added to the output rows in this step. Step 2 and 3 runs don't have it.
- `sink_commit_complete` and `restore_metadata_opened` are still stand-ins, as described in step 2a.

## Reproduce

```sh
bash harness/run_rescale.sh evidence/<dir> 2.3.1 2 3 none ack
```
