"""Turn one run_control.py run directory into the bundle oracle.py reads.

Writes <run>/observations.jsonl, <run>/manifest.jsonl and <run>/sink (a copy of the finished sink).
Every observation carries `ts` (from the log line or REST field it came from) and `source`
(file + line, or REST file + field) so each record can be traced to raw evidence.
Records are sorted by timestamp. Nothing is synthesized: if a source line is missing, the record is
omitted and oracle.py reports the gap.
"""

import json
import re
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

N, KEYS = 60000, 32
TS = re.compile(r"^\S+ (\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3}) ")


def ms(line):
    m = TS.match(line)
    if not m:
        return None
    t = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S,%f").replace(tzinfo=timezone.utc)
    return int(t.timestamp() * 1000)


def to_path(p):
    p = re.sub(r"^file:/*", "/", p).rstrip("/")
    return p if p.endswith("/_metadata") else p + "/_metadata"


def grep(path, pattern):
    for i, line in enumerate(path.read_text().splitlines(), 1):
        m = re.search(pattern, line)
        if m:
            yield i, line, m


def first(path, pattern):
    return next(grep(path, pattern), None)


def main(run):
    run = Path(run).resolve()
    raw = run / "raw"
    s = json.loads((raw / "summary.json").read_text())
    logs = {p.name: p for p in (raw / "logs").iterdir()}
    failover = bool(s.get("failover"))
    # HA failover recovers the SAME job ID, which the oracle's restore model (a new job restoring a
    # checkpoint) does not describe. Such runs are bundled for the oracle's output verdict via its
    # --no-restore path; restore correctness is checked by gate.py from the JobManager logs.
    baseline = s.get("mode") == "baseline" or failover
    jm1 = next((v for k, v in logs.items() if "-jm-1" in k), None)
    jm2 = next(v for k, v in logs.items() if "-jm-2" in k)
    tm2 = next(v for k, v in logs.items() if "-tm-2" in k)
    m2 = jm2.name[:-4]
    job_c = s["job_c"]
    ev = []

    def add(rec, path, hit, **extra):
        i, line, _ = hit
        ev.append({**rec, "ts": ms(line), "source": f"raw/logs/{path.name}:{i}", **extra})

    ev.append({"event": "provenance", "ts": 0, "source": "raw/summary.json",
               "flink": s["version"], "image": s.get("image_digest"), "jar_sha256": s.get("jar_sha256"),
               "note": "real Flink run in Docker; derived by harness/build_bundle.py"})

    job = json.loads((raw / "rest/C-job-after-start.json").read_text())["response"]
    tasks = [f"{v['name']}/{i}" for v in job["vertices"] for i in range(v["parallelism"])]
    if baseline:
        h = first(jm2, rf"Trying to recover job with job id {job_c}" if failover else rf"Received job submission .*{job_c}")
        add({"event": "clean_start_submitted", "job": job_c, "manager": m2, "expected_tasks": tasks,
             "command": s["C_submit"], **({"basis": "standby JobManager recovering the job after HA failover (no submission)"}
                                          if failover else {})}, jm2, h)
    else:
        m1 = jm1.name[:-4]
        job_b, cid_b = s["job_b"], s["B_checkpoint_id"]
        h = first(jm1, rf"Completed checkpoint {cid_b} for job {job_b}")
        add({"event": "selected_checkpoint_completed", "job": job_b, "manager": m1, "checkpoint": cid_b,
             "path": to_path(s["B_checkpoint"]), "raw_path": s["B_checkpoint"]}, jm1, h)
        kill = s.get("kill")
        if kill and kill["target"] == "all":
            # No JobManager survived to log the end of P: the harness's own SIGKILL record is the evidence.
            ev.append({"event": "producer_terminated", "job": job_b, "manager": m1, "ts": kill["ts_ms"],
                       "source": "raw/summary.json:kill", "basis": "harness sent SIGKILL to " + ", ".join(kill["containers"]),
                       "container_exit": "see raw/containers/*.final-state.json"})
        else:
            pat = rf"\({job_b}\) switched from state (FAILING to FAILED|RUNNING to FAILED)" if kill else \
                  rf"\({job_b}\) switched from state CANCELLING to CANCELED"
            h = first(jm1, pat)
            add({"event": "producer_terminated", "job": job_b, "manager": m1,
                 "container_exit": "see raw/summary.json steps"}, jm1, h)

        h = first(jm2, rf"Trying to recover job with job id {job_c}" if s.get("failover") else rf"Received job submission .*{job_c}")
        submitted_path = re.search(r"-s (\S+?)\)?$" if failover else r"-s (\S+)", s["C_submit"]).group(1)
        add({"event": "restore_submitted", "job": job_c, "manager": m2, "path": to_path(submitted_path),
             "raw_path": submitted_path, "expected_tasks": tasks, "command": s["C_submit"]}, jm2, h)
        h = first(jm2, rf"Restoring job {job_c} from \S+ \d+ .* located at (\S+)\.?$")
        if h:
            add({"event": "restore_metadata_opened", "job": job_c, "manager": m2,
                 "path": to_path(h[2].group(1).rstrip(".")), "raw_path": h[2].group(1),
                 "basis": "JobManager log reports the restored metadata location; not a syscall trace"}, jm2, h)

    names = sorted({v["name"] for v in job["vertices"]}, key=len, reverse=True)
    # From the TaskManager's own Task log: the JobManager logs the same transition only after an RPC,
    # which can land after the task has already processed records (seen in step-2b c1-2.3.1).
    for hit in grep(tm2, r"\] - (.+) \((\d+)/(\d+)\)#\d+ \(\S+\) switched from INITIALIZING to RUNNING"):
        name = next((n for n in names if hit[2].group(1).endswith(n)), None)
        if name:
            add({"event": "subtask_initialized", "job": job_c, "manager": m2,
                 "task": f"{name}/{int(hit[2].group(2)) - 1}"}, tm2, hit)
    h = first(tm2, r"switched from INITIALIZING to FAILED with failure cause")
    if h:
        lines = tm2.read_text().splitlines()
        causes = [l.split("Caused by: ", 1)[1] for l in lines[h[0]:h[0] + 60] if "Caused by: " in l]
        add({"event": "terminal_startup_error" if baseline else "terminal_restore_error", "job": job_c, "manager": m2,
             "cause": causes[-1] if causes else "unknown", "cause_chain": causes}, tm2, h)

    sum_vertex = next(n for n in names if n.startswith("sum"))
    kind = "startup_progress" if baseline else "post_restore_progress"
    flag = "false" if baseline and not failover else "true"
    # Progress counts only once the subtask's own Task log says RUNNING. With unaligned checkpoints
    # Flink replays recovered in-flight records while the task is still INITIALIZING, so the
    # first-record marker can precede RUNNING; it is kept as progress_during_initialization.
    running_line = {}
    for hit in grep(tm2, r"\] - (sum.*?) \((\d+)/\d+\)#\d+ \(\S+\) switched from INITIALIZING to RUNNING"):
        running_line[int(hit[2].group(2)) - 1] = hit[0]
    seen = set()
    for hit in grep(tm2, rf"EVIDENCE (PROGRESS|TICK) subtask=(\d+) restored={flag} .*?(?:first_split|split)=(\w+) (?:first_seq|seq)=(\d+)"):
        sub = int(hit[2].group(2))
        if sub in running_line and hit[0] > running_line[sub]:
            if sub not in seen:
                seen.add(sub)
                add({"event": kind, "job": job_c, "manager": m2, "task": f"{sum_vertex}/{sub}",
                     "marker": f"{hit[2].group(1)} after RUNNING: {hit[2].group(3)}{hit[2].group(4)}"}, tm2, hit)
        elif hit[2].group(1) == "PROGRESS":
            add({"event": "progress_during_initialization", "job": job_c, "manager": m2, "task": f"{sum_vertex}/{sub}",
                 "marker": f"{hit[2].group(3)}{hit[2].group(4)}"}, tm2, hit)

    for hit in grep(tm2, r"EVIDENCE SPLIT_LAST_SEEN subtask=(\d+) split=(\w+) seq=(\d+)"):
        add({"event": "split_drained", "job": job_c, "manager": m2, "split": hit[2].group(2),
             "basis": "job code: a sum subtask processed the split's last manifest row; final output comparison is authoritative"}, tm2, hit)

    for cid, trig_ts, _ in s.get("C_completed_checkpoints", []):
        t = first(jm2, rf"Triggering checkpoint {cid} ")
        c = first(jm2, rf"Completed checkpoint {cid} for job {job_c}")
        add({"event": "final_checkpoint_triggered", "job": job_c, "manager": m2, "checkpoint": cid}, jm2, t)
        add({"event": "final_checkpoint_completed", "job": job_c, "manager": m2, "checkpoint": cid}, jm2, c)

    fin = first(jm2, rf"\({job_c}\) switched from state RUNNING to FINISHED")
    after = raw / "listings/sink-after-finish.json"
    if fin and after.exists() and s.get("C_completed_checkpoints"):
        # The sink's final commit belongs to the last checkpoint that COMPLETED BEFORE the job reported
        # FINISHED. A periodic checkpoint triggered right behind the end-of-input one can be finalized
        # only after the tasks finished (step 7, repro r9: chk 18 logged complete 45 ms after FINISHED);
        # it carries no new commit.
        done_at = {c[0]: first(jm2, rf"Completed checkpoint {c[0]} for job {job_c}") for c in s["C_completed_checkpoints"]}
        before = [cid for cid, h in done_at.items() if h and h[0] < fin[0]]
        after_fin = sorted(cid for cid, h in done_at.items() if h and h[0] > fin[0])
        last = max(before) if before else max(done_at)
        files = json.loads(after.read_text())
        add({"event": "sink_commit_complete", "job": job_c, "manager": m2, "checkpoint": last,
             "basis": "filesystem-proxy: job FINISHED after this end-of-input checkpoint; Flink's "
                      "finishing protocol waits for its completion notification. No per-commit Flink signal.",
             "completed_after_finished": after_fin,
             "finished_files": sum(1 for f in files if Path(f["path"]).name.startswith("part-")),
             "uncommitted_files": sum(1 for f in files if Path(f["path"]).name.startswith(".part-"))}, jm2, fin)
        ev.append({"event": "reader_visibility_confirmed", "job": job_c, "manager": m2, "checkpoint": last,
                   "ts": int(after.stat().st_mtime * 1000), "source": "raw/listings/sink-after-finish.json",
                   "basis": "harness listed and hashed sink after FINISHED; bundle sink/ is a copy"})

    def order(e):  # timestamp, then line order within the same log file
        src = e["source"].rsplit(":", 1)
        return (e["ts"] or 0, src[0], int(src[1]) if len(src) == 2 and src[1].isdigit() else 0)
    ev.sort(key=order)
    # The oracle wants final_checkpoint_triggered only after drain; keep Flink's real order.
    (run / "observations.jsonl").write_text("".join(json.dumps(e) + "\n" for e in ev))

    frozen = run / "data/manifest.jsonl"
    if frozen.exists():  # frozen before submission; the job read this exact file
        shutil.copyfile(frozen, run / "manifest.jsonl")
    else:  # runs before the frozen-manifest change: regenerated from the workload formula
        half = N // 2
        with open(run / "manifest.jsonl", "w") as f:
            for i in range(N):
                split, seq = ("A", i) if i < half else ("B", i - half)
                f.write(json.dumps({"split": split, "seq": seq, "key": f"{split}-k{seq % KEYS}",
                                    "delta": ((i * 7) % 11) - 5}) + "\n")
    if (run / "data/sink").exists():
        shutil.copytree(run / "data/sink", run / "sink", dirs_exist_ok=True)
    print(f"{len(ev)} observations -> {run / 'observations.jsonl'}")


if __name__ == "__main__":
    main(sys.argv[1])
