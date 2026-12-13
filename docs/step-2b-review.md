# Step 2b review: corrected controls (first checkpoint after CLAIM, baselines, frozen manifest)

This step addresses the gaps raised in `step-2-independent-review.md`. The step 2 runs in `evidence/step-2/` are kept unchanged and relabeled as **checkpoint-5 (second checkpoint) evidence**. Step 2's report wrongly called checkpoint 5 B's "first" checkpoint. Flink had already completed checkpoint 4 automatically about 0.2 s after B started.

## What changed

| Gap | Fix |
|---|---|
| C restored from B's second checkpoint | The harness no longer triggers a checkpoint in B. It waits for the **first checkpoint Flink completes**, cancels B, and then asserts that B's completed list is exactly `[that id]`. If it isn't, the run is marked INVALID CONTROL. In all 6 runs B's completed list was `[4]` (`raw/summary.json` → `B_completed_checkpoints`). |
| No no-restore baseline | `run_control.py --no-restore` runs the full workload once on a fresh cluster. `oracle.py --no-restore` checks it. |
| Manifest rebuilt after the run | The harness writes `data/manifest.jsonl` and records its SHA-256 **before** any job starts. The job reads its split, seq, key and delta values from that file (`harness/job/.../Manifest.java`), and the bundle copies the same file. |
| `split_drained` overstated | The basis now says it means "a sum subtask processed the split's last manifest row", and that the final output comparison is authoritative. The job is bounded and FINISHED before the sink is read. |
| JobManager-side "initialized" raced task progress | In c1-2.3.1, the TaskManager processed records 1 ms before the JobManager logged `INITIALIZING → RUNNING`. The JobManager learns about that switch by RPC afterwards. `subtask_initialized` now comes from the TaskManager's own `Task` log line, in the same process as the progress marker, and events are ordered by timestamp and then by log line. All 8 bundles were rebuilt with that rule. The oracle was not changed. Before this change, c1-2.3.1 read **inconclusive**. That raw result is in `evidence/step-2b/results.txt`. |

## Results (`evidence/step-2b/`)

| Run | Version | B completed | Reused SSTs | Present at recorded path | Restore / startup | Committed output |
|---|---|---|---|---|---|---|
| base-2.3.0 | 2.3.0 | n/a | n/a | n/a | startup pass | **pass**, 60,000 rows, 0 diffs |
| base-2.3.1 | 2.3.1 | n/a | n/a | n/a | startup pass | **pass**, 0 diffs |
| c1-2.3.0 | 2.3.0 | [4] | 6 | **0** | **fail** | not evaluated |
| c2-2.3.0 | 2.3.0 | [4] | 6 | **0** | **fail** | not evaluated |
| c3-2.3.0 | 2.3.0 | [4] | 6 | **0** | **fail** | not evaluated |
| c1-2.3.1 | 2.3.1 | [4] | 6 | 6 | pass | **pass**, 0 diffs |
| c2-2.3.1 | 2.3.1 | [4] | 6 | 6 | pass | **pass**, 0 diffs |
| c3-2.3.1 | 2.3.1 | [4] | 6 | 6 | pass | **pass**, 0 diffs |

The week-3 gate in the spec is met:
- The affected signature appeared in 3/3 valid clean runs on 2.3.0.
- The fixed build restored and passed the committed-output oracle in 3/3 runs.
- Each run archives the exact checkpoint it used.

## Still open

- **The visible 2.3.0 exception is still the secondary error** "registry is already closed". The missing files are shown by the metadata and the folder contents, not by a `FileNotFoundException`. Which failure happened first is unverified.
- **`sink_commit_complete` is a stand-in.** It relies on the job reaching FINISHED after the end-of-input checkpoint. There is no per-checkpoint commit receipt from Flink.
- **`restore_metadata_opened` is what the JobManager reported**, not a syscall trace.
- **The harness bug in `exists_at_recorded_path` is fixed in `run_control.py`.** The step 2 runs still need `raw/sst-reuse-rechecked.json`.

## Reproduce

```sh
cd ~/flink-checkpoint-spike
bash harness/run_matrix.sh evidence/<new-dir> "2.3.0 base --no-restore" "2.3.1 c1"
```
