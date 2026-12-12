# Step 3 review: one delayed acknowledgment or skipped completion notification, then recovery

**Result.** Flink 2.3.1 (stock image, `flink:2.3.1-java17`) handled every fault cell correctly. In every valid run:
- the fresh-job restore passed, or startup passed in the run-through cell;
- the committed output matched the frozen manifest exactly: 60,000 rows, 0 missing, 0 duplicates, 0 unexpected, 0 wrong values.

**No new bug was found** in these cells. That is a valid result under the spec, but it is not a finding.

## How each fault is injected and proven

Only our job code is changed. Flink itself is not modified. Faults are anchored to a checkpoint ID and a subtask, not to wall-clock sleeps.

| Fault | Injection | Evidence that it happened |
|---|---|---|
| **Delayed acknowledgment** (`ack`) | The sum subtask *s* sleeps 8 s inside `snapshotState` for checkpoint K=3. The checkpoint timeout is 3 s, tolerable failures is 100, and the checkpoint interval is 1.5 s. | TaskManager log: `FAULT_DELAY_ACK_BEGIN/END checkpoint=3 subtask=s`. JobManager log: `Checkpoint 3 … expired before completing`, and checkpoint 4 also expired because the task thread was still blocked. Both subtasks logged `NOTIFY_ABORTED` for 3 and 4. **Correction:** checkpoint 5 was *triggered before* the delay ended (06:30:28.678, versus `FAULT_DELAY_ACK_END` at 06:30:30.692) and completed after it, so it is not a healed checkpoint. The harness's healed rule requires a checkpoint *triggered* after it observed the delay end, and it selected checkpoint 10. The fresh job restored from 10. |
| **Skipped completion notification** (`busy`) | Right after subtask *s* snapshots K=3, its task thread blocks on the next record. K's completion notification queues behind it. The harness waits for the JobManager's `Completed checkpoint 3`, lists the sink, and cancels the job before the notification is processed. | Filesystem: in the listing taken while blocked, the blocked subtask's part for checkpoint 3 is still `.inprogress`, while the other writer's part with the same counter is finished (`raw/skip-check.json`, from `harness/check_skip.py`). The run is **counted only if this holds**. |

## Results (`evidence/step-3/matrix/`)

| Cell | What happens after the fault | Valid runs | Restore / startup | Output |
|---|---|---|---|---|
| ack-s0 | Heal, cancel, fresh job restores from the latest completed checkpoint (10) | 3 / 3 | pass ×3 | pass ×3 |
| ack-s1 | Same, fault on subtask 1 | 3 / 3 | pass ×3 | pass ×3 |
| ack-runthrough | Heal, the job runs to the end with no restore | 3 / 3 (runs 4–6) | startup pass ×3 | pass ×3 |
| busy-s0 | Notification skipped on subtask 0, then a fresh job restores from K=3 | 3 of 5 attempts where the skip was established (runs 1, 4, 5; runs 2 and 3 were not established) | pass ×3 | pass ×3 |
| busy-s1 | Same on subtask 1 | 3 / 3 | pass ×3 | pass ×3 |

In the busy-s0 cell, the restored job **committed the files that were left pending** for checkpoint 3 and produced no duplicates. That is exactly the recovery behavior the FileSink contract promises.

## Not counted, and why

- **ack-runthrough-1 to 3: harness bug.** The script didn't save the task roster, so no bundle could be built and the verdict was inconclusive. Fixed in `run_fault.py` and rerun as 4–6.
- **busy-s0-2, busy-s0-3: fault not established.** Both writers had already committed checkpoint 3 before the block took effect, so the notification wasn't skipped. Their oracle verdicts were pass, but they tested nothing. The race between the next record and the notification is inherent to this injection method.
- **evidence/step-3/notify-restore-1: invalid injection, kept as a harness finding.** Blocking inside our operator's `notifyCheckpointComplete` did **not** delay the sink, because both writers had committed checkpoint 3 before our operator was notified. With this chain, a job-code hook in `notifyCheckpointComplete` can't skip the sink's notification. That is why the `busy` method exists.
- **delay-restore-1, busy-restore-1:** single trial runs made before the matrix. They pass and are kept, but not counted.

## Evidence flaw, corrected (found in independent review)

In every archived `busy` run, `raw/listings/sink-while-busy.json` was **overwritten after cancellation**. An edit had pasted the busy block a second time, after the cancel. So the file archived under that name is the post-cancel listing, not the one taken while the subtask was blocked. `check_skip.py` read that post-cancel listing. The skip classification still holds for these runs, on two independent grounds:
- **Callback logs:** in the 6 counted runs, the peer subtask logged `NOTIFY_COMPLETE checkpoint=3` and the blocked subtask did not; it logged `FAULT_BUSY_INTERRUPTED`. In the 2 excluded runs, both subtasks logged the callback.
- **File hashes:** the uncommitted part, matched by name and SHA-256, appears finished only after recovery (independent review).

The archived runs are left untouched. `run_fault.py` now keeps `sink-while-busy.json` (taken during the block) and `sink-after-cancel.json` as separate files, and records per-subtask callback logging in `summary.json` → `busy_fault`. Direct observation of a dropped Flink RPC remains **unverified**: the notification was never processed, but whether it was ever delivered over the network was not traced.

## Limits

- The faults use only **one operator chain shape**: `source -> throttle` | `sum -> FileSink writer -> committer`, parallelism 2, aligned checkpoints, RocksDB incremental. Rescaling, unaligned checkpoints, savepoint ownership modes and repeated restores have not been tested yet. Those are step 4.
- `sink_commit_complete` and `restore_metadata_opened` are still stand-ins, as described in step 2a.
- The `busy` injection depends on a race. Its effect is checked per run from the filesystem, never assumed.

## Reproduce

```sh
bash harness/run_fault_matrix.sh evidence/<dir> 2.3.1 3
python3 -I harness/check_skip.py evidence/<dir>/busy-*[0-9]
```
