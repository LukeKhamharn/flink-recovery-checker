# Step 1 review — checkpoint recovery oracle

The 14 self-tests matched the expectations declared in [selftest.py](selftest.py) on the first invocation. The command was `python3 -B selftest.py evidence/step-1`, run from this directory. It exited with code 0. The [result log](evidence/step-1/results.jsonl) contains the outcome and mismatch list for every fixture. The runner stops on the first unexpected result and requires a new evidence directory for another run.

## Reading a result

The [oracle](oracle.py) is an offline Python reader. An immutable input manifest supplies the expected result. For split A, key x receives +3 and then −2, producing 3 and 1. For split B, key y receives +7, producing 7. The checker compares each ID, its multiplicity, key, and value across all finished files. File order and retry counters have no effect on that comparison.

For recovery, the input observations must identify the old job and its completed checkpoint, old-job termination, a fresh job and JobManager, and the same metadata path in the selection, submission and reported open. The roster must initialize and a stateful task must report progress. A terminal restore error and missing restore evidence have different outcomes. For committed output, the reader requires split drain events followed by a final checkpoint trigger, completion, sink commit and visibility for the same checkpoint. Completion alone cannot justify a data verdict. A clean-start baseline uses the same comparison with its own startup record.

Each evidence link below opens the full JSON report. Its `file_reads` include the actual local path, SHA-256, byte count, and every raw line read by Python. `sink_inventory` records finished and uncommitted filenames. Physical attempts and Flink lifecycle observations in these bundles are **synthetic**. The `fixture:///` names are references in those records. Real Flink metadata opens, SST reuse, process logs and both release controls remain **unverified**. The oracle consumes observations from a future harness and cannot establish their provenance on its own.

## Results

The two verdicts in the middle column are restore and committed output, in that order. A0 abbreviates the pair (A, 0).

| Fixture and raw evidence | Restore / output | Observation |
|---|---|---|
| [clean](evidence/step-1/clean/oracle-report.json) | pass / pass | Checkpoint 7 at the recorded fixture URI precedes the new job. All three subtasks initialize and `sum/0` emits `probe-1`. Final checkpoint 8 has commit and visibility records. The finished files contain A1=1, B0=7, A0=3. |
| [clean-start-baseline](evidence/step-1/clean-start-baseline/oracle-report.json) | not applicable / pass | The first job event is `clean_start_submitted`. The same three records are visible at checkpoint 8. |
| [permitted-replay](evidence/step-1/permitted-replay/oracle-report.json) | pass / pass | The physical execution log records A0 twice, once aborted and once committed. The inventory shows `.part-writerB-1.inprogress.aborted`. Only the two finished parts are read, containing one committed A0. |
| [duplicate-and-missing](evidence/step-1/duplicate-and-missing/oracle-report.json) | pass / fail | The late part contains (A,0,x,3) twice. The early part contains (A,1,x,1). Missing (B,0,y,7). Both the manifest and committed ledger have three rows. |
| [wrong-value](evidence/step-1/wrong-value/oracle-report.json) | pass / fail | The early part contains (A,1,x,9). The manifest implies (A,1,x,1) from 3 + (−2). |
| [wrong-key](evidence/step-1/wrong-key/oracle-report.json) | pass / fail | The early part contains (A,1,z,1). The manifest assigns that ID to x. |
| [extra-id](evidence/step-1/extra-id/oracle-report.json) | pass / fail | The late part includes (B,9,y,8). The only B event in the manifest is B0. |
| [terminal-restore](evidence/step-1/terminal-restore/oracle-report.json) | fail / not evaluated | The trace ends with `terminal_restore_error` for C on jm-C and cause `SyntheticStateInitializationError`. The only file read was observations.jsonl. |
| [wrong-restore-path](evidence/step-1/wrong-restore-path/oracle-report.json) | inconclusive / not evaluated | The submitted path ends in /warehouse/B/chk-7/_metadata. The fixture's observed open is fixture:///wrong/_metadata. |
| [no-progress](evidence/step-1/no-progress/oracle-report.json) | inconclusive / not evaluated | All three subtasks initialized. The trace contains no post_restore_progress event. |
| [missing-subtask](evidence/step-1/missing-subtask/oracle-report.json) | inconclusive / not evaluated | The roster includes sink/0. Only source/0 and sum/0 initialized before the marker. |
| [missing-split-drain](evidence/step-1/missing-split-drain/oracle-report.json) | pass / inconclusive | The only split_drained event names A. The manifest also contains split B. |
| [visibility-unverified](evidence/step-1/visibility-unverified/oracle-report.json) | pass / inconclusive | The last event is sink_commit_complete for checkpoint 8. The reader visibility receipt is absent. |
| [wrong-commit-checkpoint](evidence/step-1/wrong-commit-checkpoint/oracle-report.json) | pass / inconclusive | The final checkpoint completed at 8, the sink commit names 9, and the reader visibility record names 8. |

To inspect one saved bundle again, run `python3 -B oracle.py evidence/step-1/duplicate-and-missing`. The command prints the raw evidence and exits 1 for the deliberately wrong ledger. Exit 0 means the expected checks succeeded. Exit 2 means evidence was insufficient. For the clean-start bundle, use `--no-restore`.

