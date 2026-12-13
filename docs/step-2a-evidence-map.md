# Step 2a: evidence map for checking recovered job output on real Flink 2.3.x runs

Status: **map only.** No code was written and Flink was not run for this step. Every method below is planned, and each one stays **unverified on a real run** until step 2 records it. Wording of log messages and names of REST fields come from Flink's documented behavior and source as I understand it. The first 2.3.0 run must confirm them, and the harness must store the exact raw line or response it matched. Nothing here relies on `fixture:///` paths. Every path is a real `file://` path on the shared checkpoint volume.

Purpose: turn a real Flink run into the `observations.jsonl`, `manifest.jsonl` and `sink/` bundle that `oracle.py` already reads. The oracle then answers two questions separately:
- Did the fresh job restore from the selected checkpoint?
- Is the recovered job's committed output correct?

## Legend

The **Observable** column uses these labels:

| Label | Meaning |
|---|---|
| **Native** | Produced by stock Flink 2.3.x through its REST API, its JobManager/TaskManager logs, or files it writes |
| **Job code** | Requires instrumentation inside *our* test job, such as a source, operator or sink wrapper we write. Flink itself is unmodified. |
| **Harness** | Produced by our driver script, with no help from Flink |
| **Proxy** | No direct signal exists. The record is inferred from indirect evidence, and that inference is stated. |
| **Needs Flink change** | Cannot be observed exactly without modifying Flink or its connector |

Identity fields:
- `job` is the Flink JobID, a 32-hex string. The CLI prints it on submission and the REST API returns it.
- `manager` is the JobManager *deployment*: the Docker container name plus its start timestamp. It is not a Flink concept. The harness assigns it, and it guarantees that a "fresh JobManager" means a new container with empty HA and local state directories.

## Records in `observations.jsonl`

| # | Oracle record (fields) | Where `oracle.py` uses it | How a real 2.3.x run produces it | Observable |
|---|---|---|---|---|
| 1 | `provenance` | Ignored by the oracle | Harness writes the Flink version, image digest, JDK, effective `config.yaml`, job JAR SHA-256 and seed. Real runs must not say "synthetic". | Harness |
| 2 | `selected_checkpoint_completed` (`job`, `manager`, `checkpoint`, `path`) | `restore_verdict` | Three sources must agree. **REST:** `GET /jobs/<B>/checkpoints/details/<N>` with `status = COMPLETED` and `external_path`. **JM log:** the CheckpointCoordinator "Completed checkpoint N for job …" line. **Disk:** `<external_path>/_metadata` exists, recorded with size and SHA-256. `path` is the absolute `…/chk-N/_metadata`. | Native |
| 3 | `producer_terminated` (`job`, `manager`) | `restore_verdict` (ordering) | `POST /jobs/<B>?mode=cancel` (retention is set to RETAIN_ON_CANCELLATION), then `GET /jobs/<B>` returns `CANCELED`, then the harness stops B's JobManager and TaskManager containers and records `docker wait` exit codes. | Native + Harness |
| 4 | `restore_submitted` (`job`, `manager`, `path`, `expected_tasks`) | `restore_verdict`, `progress_verdict` | **Harness:** records the exact `flink run -s <path> -restoreMode <mode>` command and the "Job has been submitted with JobID …" output, sent to a *new* JobManager container. **REST:** `expected_tasks` comes from `GET /jobs/<C>`, taking each vertex name × parallelism (for example `sum/0`, `sum/1`). Stable operator UIDs keep the names identical across versions. | Native + Harness |
| 5 | `restore_metadata_opened` (`job`, `manager`, `path`) | `restore_verdict` | **REST:** `GET /jobs/<C>/checkpoints` → `latest.restored` gives `id`, `external_path` and `is_savepoint`. **JM log:** the "Starting job … from savepoint <path>" / "Restoring job … from Checkpoint N … location <path>" line (wording to confirm). ⚠ Both are Flink *reporting* which metadata it restored. Neither is a syscall-level file open. An OS-level trace (`strace` on `_metadata` inside the JM container) is optional corroboration. Without it, this record means "JobManager reported restoring from path", and the evidence file will say so. | Native (reported, not syscall) |
| 6 | `subtask_initialized` (`task`) | `progress_verdict` | **JM log:** for each subtask, Execution logs "`<vertex>` (i/p) … switched from INITIALIZING to RUNNING". Leaving INITIALIZING means state restore finished. **REST:** `GET /jobs/<C>/vertices/<vid>` → `subtasks[].status` cross-check. Polling alone can miss transitions, so the log line is primary. | Native |
| 7 | `post_restore_progress` (`task`, `marker`) | `progress_verdict` | After C is running, the harness releases one probe record. Our keyed `sum` operator writes a structured line (`PROBE_SEEN marker=… subtask=…`) to the TaskManager log when it processes the probe. `numRecordsIn` deltas from REST are corroboration only, because a metric doesn't prove which state the operator restored from. | Job code |
| 8 | `terminal_restore_error` (`cause`) | `progress_verdict` | Restart strategy is set to `none`, so a restore failure is terminal. **REST:** `GET /jobs/<C>` state `FAILED` plus `GET /jobs/<C>/exceptions` (root exception and stack). **Logs:** the TaskManager stack trace and the JM "switched from INITIALIZING to FAILED" line. For FLINK-39964 the expected cause is a missing SST file (a `FileNotFoundException` or equivalent), whose path resolves under the *checkpoint* directory although the file exists under the *savepoint* directory. The harness records both paths and a `stat` of each. | Native |
| 9 | `clean_start_submitted` / `startup_progress` / `terminal_startup_error` | `clean_start_verdict` (baseline, `--no-restore`) | Same as records 4, 7 and 8 without `-s`. The baseline proves the job and oracle agree with no recovery involved. | Native + Job code + Harness |
| 10 | `split_drained` (`split`) | `final_checkpoint` | Flink has no notion of "split A fully consumed downstream". Our source emits an end marker per split after the split's last event, and the `sum` operator logs `SPLIT_DRAINED split=…` once it has processed that marker. It is logged downstream of the source on purpose, so it means "every event in the split reached the stateful operator". | Job code |
| 11 | `final_checkpoint_triggered` (`checkpoint`) | `final_checkpoint` | After all drain lines appear, the harness calls `POST /jobs/<C>/checkpoints` (manual trigger, available in Flink 2.x) and resolves the returned trigger to a checkpoint ID. Corroborated by the JM log "Triggering checkpoint N …". To keep the ordering rule honest, periodic checkpoints during the final phase use a long interval, and any periodic checkpoint triggered before the last drain line is ignored, as the oracle already does. | Native |
| 12 | `final_checkpoint_completed` (`checkpoint`) | `final_checkpoint` | `GET /jobs/<C>/checkpoints/details/<N>` with `status = COMPLETED`, plus the JM "Completed checkpoint N" log line. | Native |
| 13 | `sink_commit_complete` (`checkpoint`) | `final_checkpoint` | **This is the gap.** The FileSink commits (renames pending files to finished part files) when the TaskManager receives `notifyCheckpointComplete(N)`. Flink documents that this notification is best effort and can be skipped, so record 12 does **not** prove record 13. Stock Flink has no per-checkpoint commit event at INFO level, and the committer's DEBUG logs may not name the checkpoint (unverified). **Planned proxy:** (a) the harness lists the sink directory before trigger N and after completion N; (b) every in-progress or pending file present at trigger N has become a finished `part-*` file; (c) no `.inprogress` or `.pending` file remains for the drained data; (d) the listing is unchanged after one further completed checkpoint. The record is then written with `"basis": "filesystem-proxy"`. An exact record would need our own wrapper around the FileSink committer, which is job code but replaces a connector component, or a Flink/connector change. | **Proxy** (exact = needs connector change) |
| 14 | `reader_visibility_confirmed` (`checkpoint`) | `final_checkpoint` | A separate reader process, not Flink, lists the sink directory after record 13. It records each finished file's path, size and SHA-256 and copies the files into the bundle's `sink/`. The oracle reads only that copy. | Harness |

## Files the oracle reads besides observations

| Input | Requirement in `oracle.py` | Real-run source | Observable |
|---|---|---|---|
| `manifest.jsonl` | Rows `{split, seq, key, delta}`. Sequences increase within a split, and each key belongs to one split. | Harness generates it from the seed before job A starts. The source job reads the same file, and its SHA-256 goes in `provenance`. | Harness |
| `sink/` | Finished files match `part-[\w-]+-\d+`. Uncommitted files match `.part-…​.inprogress…` or `.pending…`. Anything else is an error. Each row is a JSON object `{split, seq, key, value}`. | FileSink with the default `part` prefix and empty suffix, a JSON-lines row encoder, and `OnCheckpointRollingPolicy`. Default names look like `part-<uuid>-<subtask>-<counter>` and `.part-<uuid>-<subtask>-<counter>.inprogress.<uuid>`, which should match both patterns; confirm on the first run. Bucket subdirectories are fine because the oracle recurses. **Risk:** any other file Flink or the filesystem writes in the sink (for example a `.crc` or `_SUCCESS`) makes the oracle report inconclusive. If that happens, step 2 reports it instead of loosening the regex silently. | Native + Job code |

## Evidence required by the step 2 controls that the oracle does not read

The FLINK-39964 control must be validated before any verdict counts.

| Evidence | How to observe | Observable |
|---|---|---|
| Shared SST files exist after job A's native savepoint | List `<savepoint>/` recursively and record names, sizes and SHA-256. Settings that make reuse observable, such as RocksDB compaction and small-file inlining (`state.storage.fs.memory-threshold`), are recorded as effective config. | Native (disk) |
| Job B's first incremental checkpoint **reuses** savepoint SSTs, which is the CLAIM-mode bug trigger | Load `chk-N/_metadata` with a small reader built on Flink's public `Checkpoints.loadCheckpointMetadata` (or the State Processor API) from the 2.3.x JARs. List each shared-state handle's file path and compare it with the savepoint listing. A handle that points into the savepoint directory is proof of reuse. This uses Flink as a library and does not modify it. Fallback: the TaskManager/RocksDB DEBUG logs for uploaded vs reused files, if the reader is not feasible. | Native, via a library reader we write (unverified that it loads cleanly) |
| Ownership mode actually applied | JM log at submission (restore mode CLAIM or NO_CLAIM), and `GET /jobs/<B>/checkpoints` → `latest.restored`. | Native |
| The fresh job C opened the published path, and which SST path failed | Records 5 and 8, plus `stat` of the expected SST path under both the checkpoint and savepoint directories. | Native + Harness |
| Clean JobManager state for C | The harness starts C's JobManager in a new container with empty HA and local directories, and records the directory listings before start. | Harness |

## Records that cannot be observed exactly on stock Flink

1. **`sink_commit_complete` (#13).** Stock Flink has no per-checkpoint commit signal. The plan uses a filesystem proxy labeled as one. An exact signal needs a wrapped committer or a connector change.
2. **`restore_metadata_opened` (#5) at syscall level.** Flink *reports* the restored path through REST and logs, but proving the actual file open needs an OS trace. Without the trace, the record is kept as "reported by JobManager".
3. **`split_drained` (#10) and `post_restore_progress` (#7).** These exist only because our job emits them. They are observable without changing Flink, but they are not Flink evidence.
4. **SST reuse.** This depends on a metadata reader that has not been built or tried yet. If it can't load 2.3.0 metadata, the affected control cannot be called valid, and step 2 stops and reports that.

## Environment notes for step 2

- The local JDK is 25. Flink 2.3 supports specific Java LTS versions, and whether 25 is one of them is unverified. Plan: run Flink in Docker (official `flink:2.3.0` and `flink:2.3.1` images, Java 17 or 21 variant; tags to confirm) and pin image digests in `provenance`.
- The JobManager and TaskManager containers share one bind-mounted volume at the same absolute path for checkpoints, savepoints and the sink. A path mismatch makes the run **invalid setup**, not a failure.
- Step 2 order: write the harness → run 2.3.0 affected control → **stop if the missing-SST failure does not appear**, without changing the control → otherwise run 2.3.1 → stop for review.

**Stopping here for your review.**
