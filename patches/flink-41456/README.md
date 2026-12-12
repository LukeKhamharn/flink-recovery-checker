# FLINK-41456 backport to Flink 2.3.1 (for verification only)

`backport-2.3.1.diff` applies the main-code change of apache/flink PR #29892 (by dingguotao) to
`StateAssignmentOperation.java` from tag `release-2.3.1`: the `checkForUnsupportedToplogyChanges`
calls move above the FLINK-31963 early returns. Nothing else changes.

`flink-41456-backport-2.3.1.jar` holds only the recompiled class (javac --release 17, against the
image's own flink-dist-2.3.1.jar). `harness/run_41456.py --patch` mounts it as
`/opt/flink/lib/00-patch.jar`; `bin/config.sh` puts flink-dist last on the classpath, so the
patched class shadows the stock one. The stock image is otherwise unchanged.
