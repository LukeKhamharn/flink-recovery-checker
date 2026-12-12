"""Read a closed local evidence bundle for one fresh-job restore."""

import argparse
import hashlib
import json
import re
from collections import Counter, defaultdict
from pathlib import Path


class EvidenceError(ValueError):
    """The available evidence cannot support a verdict."""


def read_records(path, audit):
    entry = {"path": str(path)}
    audit.append(entry)
    data = path.read_bytes()
    entry["bytes_read"] = len(data)
    entry["sha256"] = hashlib.sha256(data).hexdigest()
    lines = data.decode("utf-8").splitlines()
    entry["raw_lines"] = lines
    records = []
    for line, raw in enumerate(lines, 1):
        try:
            record = json.loads(raw)
        except ValueError as error:
            raise EvidenceError(f"{path}:{line}: {error}") from error
        if not isinstance(record, dict):
            raise EvidenceError(f"{path}:{line}: expected a JSON object")
        records.append(record)
    return records


def reference_rows(records):
    totals = Counter()
    last_sequence = {}
    owners = {}
    expected = {}
    for row in records:
        split, seq, key, delta = (row.get(k) for k in ("split", "seq", "key", "delta"))
        if not valid_id(split, seq) or not isinstance(key, str) or type(delta) is not int:
            raise EvidenceError(f"Invalid manifest row: {row}")
        if seq <= last_sequence.get(split, -1) or owners.setdefault(key, split) != split:
            raise EvidenceError(f"Manifest violates split order or key ownership: {row}")
        last_sequence[split] = seq
        totals[key] += delta
        expected[split, seq] = {"split": split, "seq": seq, "key": key, "value": totals[key]}
    if not expected:
        raise EvidenceError("The spike requires a nonempty manifest")
    return expected


def valid_id(split, seq):
    return isinstance(split, str) and bool(split) and type(seq) is int and seq >= 0


def unique_event(events, kind):
    hits = [(i, event) for i, event in enumerate(events) if event.get("event") == kind]
    if len(hits) != 1:
        raise EvidenceError(f"Expected one {kind} record, observed {len(hits)}")
    return hits[0]


def restore_verdict(events):
    published_i, published = unique_event(events, "selected_checkpoint_completed")
    stopped_i, stopped = unique_event(events, "producer_terminated")
    submitted_i, submitted = unique_event(events, "restore_submitted")
    opened_i, opened = unique_event(events, "restore_metadata_opened")
    job = submitted.get("job")
    manager = submitted.get("manager")
    old_job = published.get("job")
    path = published.get("path")
    if not all(isinstance(x, str) and x for x in (job, old_job, manager, published.get("manager"), path)):
        raise EvidenceError("Missing job, JobManager or checkpoint metadata path")
    if not published_i < stopped_i < submitted_i < opened_i:
        raise EvidenceError("Checkpoint selection, termination, submission and metadata open are out of order")
    if (type(published.get("checkpoint")) is not int or published["checkpoint"] < 0
            or stopped.get("job") != old_job or stopped.get("manager") != published["manager"]
            or job == old_job or manager == published["manager"]):
        raise EvidenceError("A completed checkpoint and fresh deployment could not be established")
    if opened.get("job") != job or opened.get("manager") != manager or path != submitted.get("path") or path != opened.get("path"):
        raise EvidenceError("The published, submitted and observed metadata open do not match")

    verdict, deployment = progress_verdict(events, submitted, opened_i)
    verdict["metadata_path"] = path
    return verdict, deployment


def clean_start_verdict(events):
    index, submitted = unique_event(events, "clean_start_submitted")
    if submitted.get("path") or any(e.get("event") in ("restore_metadata_opened", "restore_submitted") for e in events):
        raise EvidenceError("Clean start contains restore evidence")
    return progress_verdict(events, submitted, index)


def progress_verdict(events, submitted, start_index):
    job, manager = submitted.get("job"), submitted.get("manager")
    if not all(isinstance(x, str) and x for x in (job, manager)):
        raise EvidenceError("Missing job or JobManager identity")
    tasks = submitted.get("expected_tasks")
    if not isinstance(tasks, list) or not tasks or not all(isinstance(t, str) and t for t in tasks) or len(set(tasks)) != len(tasks):
        raise EvidenceError("Missing or invalid expected subtask roster")
    progress_kind = "post_restore_progress" if submitted["event"] == "restore_submitted" else "startup_progress"
    initialized = set()
    for i in range(start_index + 1, len(events)):
        event = events[i]
        if event.get("job") != job or event.get("manager") != manager:
            continue
        kind = event.get("event")
        if kind in ("terminal_restore_error", "terminal_startup_error") and event.get("cause"):
            return {"status": "fail", "terminal_event": event}, None
        if kind == "subtask_initialized" and event.get("task") in tasks:
            initialized.add(event["task"])
        if kind == progress_kind and event.get("task") in tasks and initialized == set(tasks):
            return {"status": "pass", "progress_event": event}, (job, manager, i)
    raise EvidenceError(f"Missing initialization or progress evidence; initialized={sorted(initialized)}")


def final_checkpoint(events, deployment, splits):
    job, manager, progress_i = deployment
    drained = set()
    eligible = set()
    completed = set()
    committed = set()
    for event in events[progress_i + 1:]:
        if event.get("job") != job or event.get("manager") != manager:
            continue
        kind = event.get("event")
        if kind == "split_drained" and isinstance(event.get("split"), str) and event["split"] in splits:
            drained.add(event["split"])
        checkpoint = event.get("checkpoint")
        if type(checkpoint) is not int or checkpoint < 0:
            continue
        if kind == "final_checkpoint_triggered" and drained == splits:
            # Only a checkpoint triggered after all downstream split markers may close the ledger.
            eligible.add(checkpoint)
        elif kind == "final_checkpoint_completed" and checkpoint in eligible:
            completed.add(checkpoint)
        elif kind == "sink_commit_complete" and checkpoint in completed:
            committed.add(checkpoint)
        elif kind == "reader_visibility_confirmed" and checkpoint in committed:
            return checkpoint
    raise EvidenceError(f"No final checkpoint with drain, commit and visibility evidence; drained={sorted(drained)}")


def finished_files(directory, inventory):
    for path in sorted(directory.iterdir()):
        if path.is_symlink():
            raise EvidenceError(f"Unsupported symlink in sink: {path}")
        if path.is_dir():
            yield from finished_files(path, inventory)
        elif path.is_file() and re.fullmatch(r"part-[\w-]+-\d+", path.name):
            inventory.append({"path": str(path), "state": "finished"})
            yield path
        elif path.is_file() and re.fullmatch(r"\.part-[\w-]+-\d+\.(?:inprogress|pending)(?:\..+)?", path.name):
            inventory.append({"path": str(path), "state": "uncommitted"})
        else:
            raise EvidenceError(f"Unrecognized sink entry: {path}")


def compare(expected, observed):
    missing, duplicate, unexpected, wrong = [], [], [], []
    for event_id in sorted(expected.keys() | observed.keys()):
        wanted = expected.get(event_id)
        actual = observed.get(event_id, [])
        if wanted is not None and not actual:
            missing.append(wanted)
        if len(actual) > 1:
            duplicate.append({"id": list(event_id), "count": len(actual)})
        for row in actual:
            if wanted is None:
                unexpected.append(row)
            elif (row["key"], row["value"]) != (wanted["key"], wanted["value"]):
                wrong.append({"expected": wanted, "observed": row})
    return {"missing": missing, "duplicates": duplicate, "unexpected": unexpected, "wrong": wrong}


def evaluate(directory, *, no_restore=False):
    directory = Path(directory).resolve()
    report = {"bundle": str(directory), "file_reads": [], "sink_inventory": [],
              "restore": {"status": "inconclusive"}, "output": {"status": "not_evaluated"}}
    gate = "startup" if no_restore else "restore"
    if no_restore:
        report["restore"] = {"status": "not_applicable"}
        report["startup"] = {"status": "inconclusive"}
    errors = (OSError, ValueError)
    try:
        events = read_records(directory / "observations.jsonl", report["file_reads"])
        evaluate_start = clean_start_verdict if no_restore else restore_verdict
        report[gate], deployment = evaluate_start(events)
    except errors as error:
        report[gate]["reason"] = str(error)
        return report
    if deployment is None:
        return report
    try:
        manifest = read_records(directory / "manifest.jsonl", report["file_reads"])
        expected = reference_rows(manifest)
        report["expected_rows"] = list(expected.values())
        checkpoint = final_checkpoint(events, deployment, {split for split, _ in expected})
        observed = defaultdict(list)
        for path in finished_files(directory / "sink", report["sink_inventory"]):
            for line, row in enumerate(read_records(path, report["file_reads"]), 1):
                split, seq = row.get("split"), row.get("seq")
                if not valid_id(split, seq) or not isinstance(row.get("key"), str) or type(row.get("value")) is not int:
                    raise EvidenceError(f"{path}:{line}: invalid committed row {row}")
                observed[split, seq].append(row)
        diff = compare(expected, observed)
        report["output"] = {"status": "fail" if any(diff.values()) else "pass",
                            "final_checkpoint": checkpoint, "diff": diff}
    except errors as error:
        report["output"] = {"status": "inconclusive", "reason": str(error)}
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("--no-restore", action="store_true", help="evaluate a clean-start baseline")
    args = parser.parse_args()
    result = evaluate(args.bundle, no_restore=args.no_restore)
    print(json.dumps(result, indent=2))
    statuses = {result["startup" if args.no_restore else "restore"]["status"], result["output"]["status"]}
    raise SystemExit(1 if "fail" in statuses else 0 if statuses == {"pass"} else 2)
