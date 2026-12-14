DRAFT, for Lucas to review and post on FLINK-41456 under his own account. Not posted.

---

I reproduced this end to end on the released **2.3.1** (`flink:2.3.1-java17` image), outside the
MiniCluster:
- separate JobManager and TaskManager containers;
- a fresh cluster for the restore;
- filesystem checkpoints;
- an exactly-once `FileSink`.

Job: `source(3) -> map(2) -> FileSink(2)`, with no explicit partitioner on source->map, unaligned
checkpoints and `aligned-checkpoint-timeout: 0`. I cancel after a completed checkpoint that has
in-flight data on the map vertex, then restore with `source(2)`, so all three operators chain into
one task.

- **Stock 2.3.1:** 4 of 4 runs finished normally and silently lost 36,852–41,862 of 60,000 records
  (61–70%), with 0 duplicates. There was no ERROR, and no state- or recovery-related WARN.
- **Control, restore with `source(3)` (no chaining):** 4 of 4 runs committed all 60,000 records
  exactly once.
- **2.3.1 + the main-code change of #29892 backported** (the two `checkForUnsupportedToplogyChanges`
  calls moved above the FLINK-31963 early returns): 3 of 3 restores were rejected with the existing
  `IllegalStateException`. The control still restored and committed 60,000 records exactly once in
  3 of 3 runs.

So the issue affects the 2.3 release line as well.

Update after the review follow-up: I also tested the main-code change of the release-2.3 backport
(#30350, which includes the side-output check) on 2.3.1, and posted the results on that PR. In short:
the reviewer's side-output case is accepted on stock 2.3.1 and with the first commit alone, and
commits never-produced values before the job fails; with #30350 it is rejected (3/3). The original
shape is still rejected (3/3), and the controls are exact.

Scripts, the backport diff and raw logs:
https://github.com/LukeKhamharn/flink-recovery-checker (see `docs/step-8-flink-41456.md` and `docs/step-10-flink-41456-backport.md`)
