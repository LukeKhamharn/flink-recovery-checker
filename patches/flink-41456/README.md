# FLINK-41456 backport to Flink 2.3.1 (for verification only)

`backport-2.3.1.diff` applies the main-code change of apache/flink PR #29892 (by dingguotao) to
`StateAssignmentOperation.java` from tag `release-2.3.1`: the `checkForUnsupportedToplogyChanges`
calls move above the FLINK-31963 early returns. Nothing else changes.

`flink-41456-backport-2.3.1.jar` holds only the recompiled class (javac --release 17, against the
image's own flink-dist-2.3.1.jar). `harness/run_41456.py --patch` mounts it as
`/opt/flink/lib/00-patch.jar`; `bin/config.sh` puts flink-dist last on the classpath, so the
patched class shadows the stock one. The stock image is otherwise unchanged.

## Release-2.3 backport PR #30350 (step 10)

`backport-pr30350-2.3.1.diff` is the main-code change of apache/flink#30350 (head `3786ede9`, by
dingguotao) to `StateAssignmentOperation.java`, applied cleanly to tag `release-2.3.1`. It includes the
review follow-up check `checkForUnproducedResultPartitions` (side outputs of a chain that is split on
restore). `flink-41456-bp30350-2.3.1.jar` holds the recompiled class, built the same way as above.
Results: `docs/step-10-flink-41456-backport.md`.
