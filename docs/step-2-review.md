# Step 2 review: FLINK-39964 controls on real Flink 2.3.0 and 2.3.1

**Result.** Both controls passed 3 of 3 clean runs. On 2.3.0 the fresh job fails to restore the first checkpoint taken after a CLAIM restore. On 2.3.1 the same sequence restores. The recovered job's committed output then matches the manifest exactly: 60,000 rows, 0 missing, 0 duplicates, 0 unexpected, 0 wrong values. Runs used Docker on this Mac, images `flink:2.3.0-java17` and `flink:2.3.1-java17`, with digests in each `raw/summary.json`. No `fixture:///` paths were used. Every path is a real `file:/Users/...` path, mounted at the same absolute location in every container.

Stopped here for review. Nothing beyond step 2 was started.

## What each run does

`harness/run_control.py <version> <fresh dir>`:

1. **Cluster 1, job A.** RocksDB, incremental checkpoints, auto-compaction off, small-file inlining off, file merging off, restart strategy `none`. These are the settings of the upstream regression test `ResumeCheckpointAfterClaimedNativeSavepointITCase`. The harness triggers checkpoints until the checkpoint metadata references shared SST files, then stops A with a **NATIVE** savepoint.
2. **Job B.** Submitted from the savepoint with `-cm claim`. The harness triggers B's first checkpoint (always ID 5), cancels B (retained on cancellation) and stops cluster 1. Both containers exited with code 143, which is SIGTERM.
3. **Fresh cluster 2, job C.** New JobManager and TaskManager containers with no HA. C is submitted with `-s <B's chk-5 path>`.
4. Raw JobManager/TaskManager logs, every REST request and response, file listings with SHA-256, and a metadata dump are saved under `raw/`. `harness/build_bundle.py` derives `observations.jsonl`, `manifest.jsonl` and `sink/`, citing a source line for each record. `oracle.py` from step 1 is unchanged and reads the result.

## Results

| Run | Version | SST handles in B's chk-5 | Handle class | Files at recorded path | Same files in savepoint dir | Restore | Committed output |
|---|---|---|---|---|---|---|---|
| [try-3](evidence/step-2/try-3-2.3.0/oracle-report.json) | 2.3.0 | 6 | `RelativeFileStateHandle` | **0 of 6** | 6 of 6 | **fail** | not evaluated |
| [try-7](evidence/step-2/try-7-2.3.0/oracle-report.json) | 2.3.0 | 6 | `RelativeFileStateHandle` | **0 of 6** | 6 of 6 | **fail** | not evaluated |
| [try-11](evidence/step-2/try-11-2.3.0/oracle-report.json) | 2.3.0 | 6 | `RelativeFileStateHandle` | **0 of 6** | 6 of 6 | **fail** | not evaluated |
| [try-6](evidence/step-2/try-6-2.3.1/oracle-report.json) | 2.3.1 | 6 | `FileStateHandle` | 6 of 6 | 6 of 6 | pass | **pass**, final checkpoint 7 |
| [try-9](evidence/step-2/try-9-2.3.1/oracle-report.json) | 2.3.1 | 6 | `FileStateHandle` | 6 of 6 | 6 of 6 | pass | **pass** |
| [try-13](evidence/step-2/try-13-2.3.1/oracle-report.json) | 2.3.1 | 6 | `FileStateHandle` | 6 of 6 | 6 of 6 | pass | **pass** |

The four file columns come from `raw/sst-reuse-rechecked.json`. They were produced by `harness/recheck_reuse.py`, which reads the metadata dump in `raw/metadata/B-chk-5.jsonl`.

## Raw evidence for the 2.3.0 failure (try-3)

**Path recorded in B's checkpoint.** `raw/metadata/B-chk-5.jsonl` was produced by Flink's own `Checkpoints.loadCheckpointMetadata`. Shared SST `000010.sst` is recorded as:

```
file:/Users/lucas/flink-checkpoint-spike/evidence/step-2/try-3-2.3.0/data/checkpoints/39444ccb…/chk-5/1de3181c-6bcd-4d5c-80f6-642d9f5b715b   (RelativeFileStateHandle)
```

**Where the file actually is.** Nothing exists at that path. A file with the same name exists in `data/savepoints/savepoint-0692cf-2ff6891f75d5/`. On 2.3.1, the same reused files are recorded as absolute `FileStateHandle`s pointing into the savepoint directory. That matches the upstream fix, whose test asserts that reused files are recorded "by their absolute location".

**Path C opened.** JobManager log, `raw/logs/…-jm-2.log`:

```
Starting job 7a718183… from savepoint file:/…/checkpoints/39444ccb…/chk-5 …
Restoring job 7a718183… from Savepoint 5 @ 0 for 7a718183… located at file:/…/checkpoints/39444ccb…/chk-5.
```

**Failure.** TaskManager log, `raw/logs/…-tm-2.log`:

```
RocksDBIncrementalRestoreOperation - Start downloading remote state to local directory in operator StreamMap_239c…_(2/2) …
RocksDBKeyedStateBackendBuilder - Failed to build RocksDB state backend
  java.io.IOException: … Cannot register Closeable, registry is already closed.  at RocksDBStateDownloader.downloadDataForStateHandle
Task - sum -> sink: Writer -> sink: Committer (1/2)#0 … switched from INITIALIZING to FAILED
  Caused by: FlinkException: Could not restore keyed state backend for StreamMap_239c…_(1/2) from any of the 1 provided restore options.
```

The job then went to FAILED ("Recovery is suppressed by NoRestartBackoffTimeStrategy").

## Things to check in your review

1. **The logged exception is not "file not found".** In all three 2.3.0 runs, the visible cause is "Cannot register Closeable, registry is already closed" from the SST downloader. No `FileNotFoundException` appears anywhere in the logs. My reading is that one download thread fails on the missing file, closes the shared registry, and the other threads report the secondary error that gets logged, so the original I/O error is swallowed. The missing-file mechanism is therefore shown by the **metadata and the filesystem** (0 of 6 recorded paths exist, and all 6 files sit in the savepoint folder), not by the exception text. Whether this matches the stack trace reported in FLINK-39964 is **unverified**; I did not read the Jira report's trace. Decide whether this signature counts as "the expected 2.3.0 failure".
2. **The final checkpoint was Flink's own.** In the 2.3.1 runs, C reached end of input and Flink took a final checkpoint (7) by itself before the harness's manual trigger could fire. The JobManager log orders it after the last `SPLIT_LAST_SEEN` marker (try-6: 05:53:50.397 then "Triggering checkpoint 7" at 05:53:50.401). The REST counts for try-6 also show `failed: 1` checkpoint that I can't attribute; see `raw/rest/C-checkpoints-final.json`.
3. **Records that are stand-ins, as flagged in step 2a:**
   - `sink_commit_complete` relies on the job reaching FINISHED after the end-of-input checkpoint, plus the sink listing.
   - `restore_metadata_opened` is what the JobManager reported, not a syscall trace.
   - `split_drained` and `post_restore_progress` come from markers in our own job code.
4. **A bug in my own harness, corrected.** `run_control.py` wrote `exists_at_recorded_path` without stripping the `file:` prefix, so it always said False. Those fields in `raw/sst-reuse.json` are wrong. Use `raw/sst-reuse-rechecked.json`, which the table above is built from.
5. **Failed setup attempts are kept, not counted.** try-1 (missing main class), try-2 (REST 404 on checkpoint details), try-4 (image not pulled) and try-5 (final trigger raced job completion, logs not kept) were harness bugs fixed before the counted runs. They are not control results. try-3 onward used the same procedure, except that the final-checkpoint handling changed between try-5 and try-6. That step runs after the restore verdict, so it does not affect it.
6. **Workload.** N = 60,000 events in splits A and B, 32 keys per split, 1 ms throttle per record. Restore progress markers show C resumed mid-stream, for example at `B10472`, so C replayed from the checkpoint and did not start over.

## Reproduce

```sh
cd ~/flink-checkpoint-spike
python3 -I harness/run_control.py 2.3.0 evidence/step-2/<new-dir>
python3 -I harness/build_bundle.py evidence/step-2/<new-dir>
python3 -I harness/recheck_reuse.py evidence/step-2/<new-dir>
python3 -B oracle.py evidence/step-2/<new-dir>     # exit 1 = fail (expected on 2.3.0), 0 = pass
```

Each run takes about 1 minute and needs Docker running. The job is built with `mvn -q package` in `harness/job`.
