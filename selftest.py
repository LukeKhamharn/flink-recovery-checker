"""Materialize synthetic oracle controls. Stop at the first unexpected observation."""

import argparse
import json
from pathlib import Path

from oracle import evaluate


MANIFEST = [
    {"split": "A", "seq": 0, "key": "x", "delta": 3},
    {"split": "B", "seq": 0, "key": "y", "delta": 7},
    {"split": "A", "seq": 1, "key": "x", "delta": -2},
]
# Hand-calculated answers, independent of the oracle implementation.
A0 = {"split": "A", "seq": 0, "key": "x", "value": 3}
B0 = {"split": "B", "seq": 0, "key": "y", "value": 7}
A1 = {"split": "A", "seq": 1, "key": "x", "value": 1}
BAD = {**A1, "value": 9}
EXTRA = {"split": "B", "seq": 9, "key": "y", "value": 8}
MISROUTED = {**A1, "key": "z"}
META = "fixture:///warehouse/B/chk-7/_metadata"
TASKS = ["source/0", "sum/0", "sink/0"]


def diff(missing=(), duplicates=(), unexpected=(), wrong=()):
    return {"missing": list(missing), "duplicates": list(duplicates),
            "unexpected": list(unexpected), "wrong": list(wrong)}


# name, rows in the second part file, restore verdict, output verdict, complete expected diff
CASES = [
    ("clean", [B0, A0], "pass", "pass", diff()),
    ("clean-start-baseline", [B0, A0], "not_applicable", "pass", diff()),
    ("permitted-replay", [B0, A0], "pass", "pass", diff()),
    ("duplicate-and-missing", [A0, A0], "pass", "fail",
     diff(missing=[B0], duplicates=[{"id": ["A", 0], "count": 2}])),
    ("wrong-value", [B0, A0], "pass", "fail", diff(wrong=[{"expected": A1, "observed": BAD}])),
    ("wrong-key", [B0, A0], "pass", "fail", diff(wrong=[{"expected": A1, "observed": MISROUTED}])),
    ("extra-id", [B0, A0, EXTRA], "pass", "fail", diff(unexpected=[EXTRA])),
    ("terminal-restore", [], "fail", "not_evaluated", None),
    ("wrong-restore-path", [B0, A0], "inconclusive", "not_evaluated", None),
    ("no-progress", [B0, A0], "inconclusive", "not_evaluated", None),
    ("missing-subtask", [B0, A0], "inconclusive", "not_evaluated", None),
    ("missing-split-drain", [B0, A0], "pass", "inconclusive", None),
    ("visibility-unverified", [B0, A0], "pass", "inconclusive", None),
    ("wrong-commit-checkpoint", [B0, A0], "pass", "inconclusive", None),
]


def event(name, **fields):
    return {"event": name, "job": "C", "manager": "jm-C", **fields}


def observations(case):
    opening = [
        {"event": "provenance", "source": "synthetic self-test; no Flink process"},
        event("selected_checkpoint_completed", job="B", manager="jm-B", checkpoint=7, path=META),
        event("producer_terminated", job="B", manager="jm-B"),
        event("restore_submitted", path=META, expected_tasks=TASKS),
        event("restore_metadata_opened", path="fixture:///wrong/_metadata" if case == "wrong-restore-path" else META),
    ]
    if case == "terminal-restore":
        return opening + [event("terminal_restore_error", cause="SyntheticStateInitializationError")]
    if case == "clean-start-baseline":
        opening = [opening[0], event("clean_start_submitted", expected_tasks=TASKS)]
    initialized = TASKS[:-1] if case == "missing-subtask" else TASKS
    trace = opening + [event("subtask_initialized", task=t) for t in initialized]
    if case != "no-progress":
        kind = "startup_progress" if case == "clean-start-baseline" else "post_restore_progress"
        trace.append(event(kind, task="sum/0", marker="probe-1"))
    if case == "permitted-replay":
        trace.extend([event("physical_execution", id=["A", 0], attempt=1, transaction="aborted"),
                      event("physical_execution", id=["A", 0], attempt=2, transaction="committed")])
    trace.append(event("split_drained", split="A"))
    if case != "missing-split-drain":
        trace.append(event("split_drained", split="B"))
    trace.extend([event("final_checkpoint_triggered", checkpoint=8),
                  event("final_checkpoint_completed", checkpoint=8),
                  event("sink_commit_complete", checkpoint=9 if case == "wrong-commit-checkpoint" else 8)])
    if case != "visibility-unverified":
        trace.append(event("reader_visibility_confirmed", checkpoint=8))
    return trace


def write_records(path, records):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(row) + "\n" for row in records), encoding="utf-8")


def test_case(root, definition):
    name, second_part, want_restore, want_output, want_diff = definition
    case = root / name
    trace = observations(name)
    write_records(case / "observations.jsonl", trace)
    write_records(case / "manifest.jsonl", MANIFEST)
    # Multiple buckets and reversed input order keep the fixture sensitive to sorting assumptions.
    first_row = {"wrong-value": BAD, "wrong-key": MISROUTED}.get(name, A1)
    first = case / "sink" / "early" / "part-writerA-0"
    second = case / "sink" / "late" / "part-writerB-0"
    write_records(first, [first_row])
    write_records(second, second_part)
    pending = case / "sink" / "late" / ".part-writerB-1.inprogress.aborted"
    if name == "permitted-replay":
        write_records(pending, [A0])

    result = evaluate(case, no_restore=name == "clean-start-baseline")
    (case / "oracle-report.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    observed_restore = result["restore"]["status"]
    observed_output = result["output"]["status"]
    paths_read = {entry["path"] for entry in result["file_reads"] if "bytes_read" in entry}
    expected_paths = {str(case / "observations.jsonl")}
    if want_restore in ("pass", "not_applicable"):
        expected_paths.add(str(case / "manifest.jsonl"))
    if want_diff is not None:
        expected_paths.update((str(first), str(second)))
    checks = [
        (observed_restore, want_restore),
        (observed_output, want_output),
        (result["output"].get("diff"), want_diff),
        (sorted(paths_read), sorted(expected_paths)),
    ]
    if want_restore in ("pass", "not_applicable"):
        checks.append((result.get("expected_rows"), [A0, B0, A1]))
    if name == "clean-start-baseline":
        checks.append((result.get("startup", {}).get("status"), "pass"))
    if name == "permitted-replay":
        uncommitted = [e["path"] for e in result["sink_inventory"] if e["state"] == "uncommitted"]
        checks.append((uncommitted, [str(pending)]))
    mismatches = [{"actual": a, "expected": b} for a, b in checks if a != b]
    return {"case": name, "restore": observed_restore, "output": observed_output,
            "report": str(case / "oracle-report.json"), "mismatches": mismatches}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("new_evidence_directory", type=Path)
    root = parser.parse_args().new_evidence_directory.resolve()
    root.mkdir(parents=True, exist_ok=False)
    with (root / "results.jsonl").open("x", encoding="utf-8") as log:
        for definition in CASES:
            result = test_case(root, definition)
            raw = json.dumps(result)
            print(raw, flush=True)
            print(raw, file=log, flush=True)
            if result["mismatches"]:
                raise SystemExit(1)
