# Invalid runs (harness bug, kept for the record)

- `side-stock-control-1`: meant as the control (main sink parallelism kept at 2), but the harness
  replaced `--sp-after 2` with the side-shape default 3, because 2 is also the chain shape's default
  and the override could not tell "not given" from "given as 2". C shows `sink ... 3`, so this is a
  second bug-shape run, not a control. Its result (restore accepted, C FAILED, 1,267 unexpected
  values committed) matches the bug runs but is not counted.
- `side-old-bug-1`: interrupted when the matrix was stopped to fix the above; no verdict.

Fix: `--sp-before/--sp-after` now default to None and are filled in per shape.
