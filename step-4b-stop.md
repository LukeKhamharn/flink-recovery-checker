# Step 4b: stopped at the first failure. Diagnosis: workload defect, not Flink

The runner stopped at `evidence/step-4b/rescale-none-3-to-2-1`, the first run (aligned 3→2, no fault), as designed. The oracle reported 52,505 wrong values, with 0 missing, 0 duplicates and 0 unexpected. `moved_state.py` reported restored-state mismatches. The run is kept untouched. No ack runs were attempted.

## Why this is a harness defect

- **16,808 of the wrong rows were produced by job P itself**, at parallelism 3, before any restore. The other 35,697 came from C. The first wrong row is `A1` (key A-k1, expected 2, observed 5), produced in P's first seconds.
- **The source split the input wrongly for this workload.** `env.fromSequence(0, 59999)` at parallelism 3 creates 3 contiguous ranges. P's first-record markers show source-fed sum subtasks starting at A-seq 20000, 20001 and 20004, so logical split A (events 0–29,999) was being read from two ranges at once. Events for one key therefore reached the keyed sum out of manifest order. The spec requires each key to stay on one logical split with its sequence preserved; at parallelism 2 the ranges coincide with splits A and B, and at 3 they don't. The expected running sums assume manifest order, so the values are "wrong" for workload reasons.
- **No baseline at parallelism 3 existed** to catch this before the restore. That's a gap in the step 4 plan.

Step 4a (2→3) is unaffected: P ran at parallelism 2 (2 ranges = splits A and B), and C restored those 2 source splits from state, so per-key order was preserved. Its output and restored-state checks pass.

## Proposed fix (not applied; awaiting review)

1. Pin the **source** parallelism to 2 in every run, so there is always one source split per logical split. Only the keyed `sum → sink` chain rescales, which is the stateful operator this step exercises.
2. Before any 3→2 restore, run a no-restore baseline at the starting parallelism (P=3) through the gate.
3. Then rerun 3→2 (no fault, then delayed ack), and rerun 2→3 for comparability, because C's source parallelism changes from 3 to 2.
