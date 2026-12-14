# Step 10: FLINK-41456 review follow-up, verified end to end on Flink 2.3.1

## Why this step
In review of apache/flink#29892, a PMC member pointed out a case the first fix missed: a chain with a
**side output**. The in-flight data of all outputs of a chain is stored on the chain's tail. If a
restore splits the chain, the tail may no longer produce the side output's partition, and that data is
dropped. The author reproduced it on `master` (a unit-level MiniCluster job: restore succeeded,
139 of 50,000 side-output records missing), added a check (`checkForUnproducedResultPartitions`), and
updated the backport PRs. The release-2.3 backport is apache/flink#30350 (head `3786ede9`).

Step 8 had verified only the first commit of #29892, backported to 2.3.1. This step:
1. reproduces the side-output case on released 2.3.1 on a real multi-process cluster;
2. checks that the first backport does not cover it;
3. verifies the main-code change of #30350 on 2.3.1, for both the side-output case and the original
   case, with controls.

## Setup
- `harness/job/.../SideOutputChainJob.java`:
  `source(2) -> map(2) -> FileSink(sinkP)`, with `map` also emitting every record to a side output:
  `-> side-map(1, 1 ms/record) -> FileSink(1)`. Unaligned checkpoints, `aligned-checkpoint-timeout: 0`,
  hashmap backend, restart strategy none. While `sinkP = 2` the main path is one chain
  (`Source -> map -> sink: Writer -> sink: Committer`); the side edge is a rebalance, backpressured by
  the slow side branch, so the chain's output buffers for it are persisted.
- `harness/run_41456.py --shape side`: P runs with `sinkP = 2`. The harness waits for a completed
  checkpoint with in-flight data on the source chain vertex (492–553 KB in every run), cancels P, and
  restores C on a fresh cluster with `sinkP = 3`, which splits the chain between `map` and `sink`.
  Control: restore with `sinkP = 2` (no topology change).
- Contract: every number `0..59999` is committed exactly once to `sink/` **and** to `sink-side/`.
- Patches are class overlays mounted as `/opt/flink/lib/00-patch.jar`, as in step 8:
  - old: `flink-41456-backport-2.3.1.jar` (step 8; the first commit of #29892 only);
  - new: `flink-41456-bp30350-2.3.1.jar`, built from `backport-pr30350-2.3.1.diff`: the main-code
    change of #30350 to `StateAssignmentOperation.java`, applied cleanly to tag `release-2.3.1` and
    compiled with `javac --release 17` against the image's `flink-dist-2.3.1.jar`. Tests and docs of
    the PR are not included.

## Results (`evidence/step-10-results.txt`, `evidence/step-10/`)

| Cell | Runs | Restore | Outcome |
|---|---|---|---|
| **Stock 2.3.1, side output, chain split** | 3 (+1 trial) | **accepted** | C **FAILED** 2–9 s after the side task started; before that, **905–1,425 values that were never produced (`-9223372036854775808`) were committed** to the side sink |
| Stock 2.3.1, side output, control (no split) | 3 | accepted | exact: 60,000 + 60,000 records, exactly once |
| **Old backport (first commit only), side output, chain split** | 3 | **accepted** | same as stock: C FAILED, **881–1,443 never-produced values committed** |
| **New backport (#30350), side output, chain split** | 3 | **rejected** | `IllegalStateException: Cannot recover from unaligned checkpoint when topology changes, such that data exchanges with persisted data are no longer produced by the vertex that holds their state.` |
| New backport (#30350), side output, control | 3 | accepted | exact (both sinks) |
| New backport (#30350), original FLINK-41456 shape (source 3 → 2) | 3 | **rejected** | `... such that data exchanges with persisted data are now chained.` (the original check still fires) |
| New backport (#30350), original shape, control (3 → 3) | 3 | accepted | exact |

No run overlapped a host sleep (`harness/sleep_check.py`).

### What the stock failure looks like
In every stock and old-backport run, the side task's committed output has the same structure:
1. first valid values (362–6,453 per run);
2. then, from some point on, **every** record decodes to the same value, `-9223372036854775808`
   (`Long.MIN_VALUE`), with no valid value after it, and these are written and **committed** by C's
   checkpoints (881–1,443 per run in the 6 matrix runs, 1,425 in the trial);
3. then the task fails with
   `IOException: Serializer consumed more bytes than the record had. This indicates broken serialization. If you are using custom serialization types (Value or Writable), check their serialization methods. ...`
   caused by `IndexOutOfBoundsException`.

A sample from each affected run (the values around the first bad one, with file and line) is kept in
`evidence/step-10/<run>/raw/side-sink-sample.txt`; the part files themselves are not in git.

This fits the side edge losing its framing: the downstream task restored its input buffers, but the
upstream output buffers for that edge (stored on the old chain's tail, now a vertex that does not
produce the side edge) were dropped. A record split across that buffer boundary never gets its
remainder, and the deserializer reads the next live buffer at the wrong offset. I have not traced the
exact byte path that yields `Long.MIN_VALUE`.

So on 2.3.1 this case is worse than missing records: **values that never existed are committed to
exactly-once output**, and the job then fails with an error message that points the user at their own
serializers. On `master` the author saw a silent loss instead; which one happens depends on whether a
record spans the lost buffer boundary (with 1 ms/record backpressure and small records, it did in 4/4
runs here).

## Harness issue in this step (kept in `evidence/step-10/invalid-harness/`)
The first control run was not a control: `--sp-after 2` was silently replaced by the side-shape
default 3, because the override could not tell "not given" from "given as 2". The run's C vertices
showed `sink ... 3`. The matrix was stopped, the run and an interrupted run were quarantined, the
defaults were fixed (None, filled per shape) and checked for all four argument combinations, and the
matrix was resumed. `evidence/step-10-results.txt` keeps the invalid line, annotated.

## Scope
- The side-output case was found by the PMC reviewer and reproduced on `master` by the PR author. What
  is new here: it reproduces on a **released** version on a real cluster, there it **commits values
  that were never produced** before failing, the first backport does not prevent it, and the
  release-2.3 backport (#30350) does, while still rejecting the original shape and accepting valid
  restores.
- Only the main-code change was tested, as a class overlay on 2.3.1; the PR's unit tests and Flink's
  CI are the PR's.
- One job shape (one side output, `Long` records). The other half of the reviewer's comment ("or second
  branch") was not tested separately.
