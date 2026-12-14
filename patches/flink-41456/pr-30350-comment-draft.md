DRAFT, for Lucas to review and post on apache/flink#30350 (the release-2.3 backport) under his own
GitHub account. Not posted. Before posting, check that the PR head is still `3786ede9` (if it moved,
say which head was tested).

---

I tested the main-code change of this backport end to end on the released **2.3.1**
(`flink:2.3.1-java17`, the changed `StateAssignmentOperation` as a class overlay), on a real cluster:
separate JobManager and TaskManager containers, a fresh cluster for the restore, filesystem
checkpoints and an exactly-once `FileSink`.

**Side-output case from the review.** `source(2) -> map(2) -> FileSink(2)` in one chain; `map` also
emits every record to a side output `-> map(1, 1 ms/record) -> FileSink(1)`. Unaligned checkpoint with
~0.5 MB of in-flight data on the chain, then a restore with the main sink at parallelism 3, so the
chain splits between `map` and the sink.

| 2.3.1 build | Restore | Result |
|---|---|---|
| stock | accepted | the job failed 2–9 s later, but first committed 905–1,425 values that were never produced (`Long.MIN_VALUE`) to the side sink (3/3 runs, plus a trial) |
| + first commit of #29892 only | accepted | same, 881–1,443 such values (3/3) |
| + this PR | **rejected**: "...no longer produced by the vertex that holds their state." | (3/3) |
| control, sink stays at 2 (stock and this PR) | accepted | both sinks exactly once (3/3 each) |

**Original shape** (source 3 → 2) with this PR: rejected with "...are now chained." (3/3). The
control (3 → 3) was exact (3/3).

In case it helps anyone who searches for the error: on 2.3.1 this case didn't show up as missing
records. In every stock run, the side task committed valid values, then only `Long.MIN_VALUE` until it
failed with `IOException: Serializer consumed more bytes than the record had. This indicates broken
serialization...`, which points users at their own serializers. I haven't traced the exact byte path.

Scripts, the backport diff and raw logs:
https://github.com/LukeKhamharn/flink-recovery-checker/blob/main/docs/step-10-flink-41456-backport.md
