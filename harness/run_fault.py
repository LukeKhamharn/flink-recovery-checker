"""Step 3: one delayed checkpoint acknowledgment, then heal, then (optionally) a fresh-job restore.

Job P runs with periodic checkpoints. The sum subtask <subtask> sleeps <delay> ms inside
snapshotState for checkpoint <K> (job code, stock Flink), so its acknowledgment arrives after the
checkpoint timeout and K expires. The harness verifies from logs that K was delayed and expired,
waits until a later checkpoint triggered *after* the delay ended has completed, then:
  --mode restore  : cancels P, and on a fresh cluster restores job C from P's latest completed
                    checkpoint and runs it to the end (oracle restore + output verdicts).
  --mode run-through: lets P run to the end with no restore (oracle --no-restore).
"""
import argparse, json, re, sys, time, hashlib
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_control as rc

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("version"); ap.add_argument("out", type=Path)
    ap.add_argument("--mode", choices=["restore", "run-through"], default="restore")
    ap.add_argument("--k", type=int, default=3); ap.add_argument("--subtask", type=int, default=0)
    ap.add_argument("--delay", type=int, default=8000)
    ap.add_argument("--kind", choices=["none", "ack", "notify", "busy"], default="ack")
    ap.add_argument("--p-before", type=int, default=2); ap.add_argument("--p-after", type=int, default=2)
    ap.add_argument("--unaligned", action="store_true"); ap.add_argument("--sum-delay-us", type=int, default=0)
    ap.add_argument("--kill", choices=["tm", "all"], default=None,
                    help="crash P with SIGKILL instead of cancelling: tm = TaskManager only; all = JobManager and TaskManager")
    ap.add_argument("--relay-before", type=int, default=0, help="relay stage parallelism in P (0 = no relay)")
    ap.add_argument("--relay-after", type=int, default=0, help="relay stage parallelism in C")
    ap.add_argument("--relay-delay-us", type=int, default=0, help="per-record delay in the relay stage")
    ap.add_argument("--features", default="", help="comma list: filemerge, ingest (newer Flink features)")
    ap.add_argument("--claim", action="store_true", help="restore with -cm claim")
    ap.add_argument("--restores", type=int, choices=[1, 2], default=1,
                    help="2 = P -> I -> C: an intermediate fresh restore I, checkpointed and cancelled, then C")
    ap.add_argument("--p-mid", type=int, default=None, help="parallelism of the intermediate job I")
    ap.add_argument("--interval", type=int, default=1500); ap.add_argument("--timeout", type=int, default=3000)
    a = ap.parse_args()
    if a.out.exists(): sys.exit("fresh directory required")
    run = rc.Run(a.version, a.out); run.data.mkdir(parents=True); run.raw.mkdir()
    rc.write_manifest(run.data / "manifest.jsonl")
    s = {"version": a.version, "image": run.image, "scenario": f"delayed-{a.kind}", "fault": vars(a) | {"out": str(a.out)},
         "mode": "baseline" if a.mode == "run-through" else "control",
         "manifest_sha256": hashlib.sha256((run.data / "manifest.jsonl").read_bytes()).hexdigest()}
    fault_args = [a.interval, a.timeout, a.k if a.kind != "none" else -1, a.subtask, a.delay, a.kind, a.p_before, str(a.unaligned).lower(), a.sum_delay_us, a.features or "none", a.relay_before, a.relay_delay_us]
    restore_args = [5000, 600000,  # realistic interval: a final checkpoint that loses a benign finish race is retried (step 4f)
                    -1, -1, 0, "none", a.p_after, str(a.unaligned).lower(), a.sum_delay_us, a.features or "none",
                    a.relay_after, a.relay_delay_us]
    run.sh("docker", "network", "create", run.net); containers = []
    try:
        s["image_digest"] = run.sh("docker", "image", "inspect", run.image, "--format", "{{index .RepoDigests 0}}").stdout.strip()
        s["jar_sha256"] = hashlib.sha256(rc.JAR.read_bytes()).hexdigest()
        port = 18082 if a.mode == "run-through" else 18081
        name = "2" if a.mode == "run-through" else ("0" if a.restores == 2 else "1")
        jm, tm = run.start_cluster(name, port); containers += [jm, tm]
        job, cmd = run.submit(jm, extra=fault_args)
        run.log(f"P {job} submitted with fault {fault_args}")
        run.wait("P running", lambda: run.all_running(port, job) == "RUNNING", timeout=120)
        run.rest(port, "GET", f"/jobs/{job}", save_as="P-job-after-start")
        if a.mode == "run-through":  # P is the evaluated job: the bundle reads its roster here
            run.rest(port, "GET", f"/jobs/{job}", save_as="C-job-after-start")
        tmlog = lambda: rc.tm_text(run, tm)
        jmlog = lambda: run.sh("docker", "logs", jm, check=False).stdout
        if a.kind == "busy":
            # Block subtask <s>'s task thread right after it snapshots K, so K's completion
            # notification queues behind it; cancel before it is processed. Proof that the sink did
            # not commit K on that subtask comes from the sink listing, not from timing.
            run.wait("busy", lambda: f"FAULT_BUSY_BEGIN after_checkpoint={a.k} subtask={a.subtask}" in tmlog(), timeout=120, every=0.2)
            run.wait("K completed", lambda: re.search(rf"Completed checkpoint {a.k} for job {job}", jmlog()), timeout=30, every=0.2)
            time.sleep(1.0)
            run.listing(run.data / "sink", "sink-while-busy")
            run.log(f"fault observed: subtask {a.subtask} busy after snapshotting {a.k}; JobManager completed {a.k}")
            s["healed_checkpoint"] = None
            a.mode = "restore"
        elif a.kind == "notify":
            # Cancel while subtask <s> is still inside notifyCheckpointComplete(K): the rest of its
            # operator chain may not have processed K's completion. No later checkpoint can complete
            # meanwhile (the subtask's task thread is blocked), so K stays the latest completed.
            run.wait("notify blocked", lambda: f"FAULT_DELAY_NOTIFY_BEGIN checkpoint={a.k} subtask={a.subtask}" in tmlog(), timeout=120, every=0.2)
            run.listing(run.data / "sink", "sink-while-notify-blocked")
            run.log(f"fault observed: subtask {a.subtask} blocked inside notifyCheckpointComplete({a.k})")
            s["healed_checkpoint"] = None
            a.mode = "restore"
        elif a.kind == "none":
            # Same timeline as the ack cells without the fault: wait for a completed checkpoint >= 5.
            c = run.wait("checkpoint >= 5", lambda: next((h for h in run.rest(port, "GET", f"/jobs/{job}/checkpoints").get("history", [])
                         if h["status"] == "COMPLETED" and h["id"] >= 5), None), timeout=120, every=0.5)
            run.log(f"no fault; checkpoint {c['id']} completed")
            s["healed_checkpoint"] = None
        elif a.kill:  # ack + kill: crash while subtask <s> is still inside snapshotState(K)
            run.wait("snapshot in progress", lambda: f"FAULT_DELAY_ACK_BEGIN checkpoint={a.k} subtask={a.subtask}" in tmlog(), timeout=120, every=0.2)
            time.sleep(0.5)
            run.log(f"fault observed: subtask {a.subtask} inside snapshotState({a.k}); crashing now")
            s["healed_checkpoint"] = None
        else:
            run.wait("fault end", lambda: f"FAULT_DELAY_ACK_END checkpoint={a.k}" in tmlog(), timeout=120, every=0.5)
            end_ms = int(time.time() * 1000)
            run.wait("K expired", lambda: re.search(rf"Checkpoint {a.k} of job {job} expired", jmlog()), timeout=30, every=0.5)
            run.log(f"fault observed: checkpoint {a.k} delayed on subtask {a.subtask} and expired")
            healed = run.wait("healed checkpoint", lambda: next((h for h in run.rest(port, "GET", f"/jobs/{job}/checkpoints").get("history", [])
                         if h["status"] == "COMPLETED" and h["id"] > a.k and h["trigger_timestamp"] > end_ms - 50), None), timeout=60, every=0.5)
            run.log(f"healed: checkpoint {healed['id']} completed after the delay ended")
            s["healed_checkpoint"] = healed["id"]
        if a.mode == "run-through":
            s.update(job_c=job, C_submit=cmd)
            rc.finish_c(run, s, job, tm)
            run.stop_cluster(jm, tm)
            return s
        if a.kill == "all":
            # Whole-cluster crash: no JobManager survives to ask, so pick the checkpoint the way an
            # operator would: the highest chk-N directory under the job's checkpoint dir with _metadata.
            for c in (tm, jm):
                r = run.sh("docker", "kill", "--signal", "KILL", c, check=False)
            s["kill"] = {"target": "all", "ts_ms": int(time.time() * 1000), "containers": [tm, jm]}
            run.log(f"SIGKILL sent to {tm} and {jm}")
            time.sleep(1)
            cdir = run.data / "checkpoints" / job
            run.listing(cdir, "P-checkpoint-dir-after-kill")
            ids = sorted(int(d.name[4:]) for d in cdir.glob("chk-*") if (d / "_metadata").exists())
            s["P_checkpoint_dirs_with_metadata"] = ids
            sel = {"id": ids[-1], "external_path": f"file:{cdir / f'chk-{ids[-1]}'}"}
        else:
            if a.kill == "tm":
                run.sh("docker", "kill", "--signal", "KILL", tm, check=False)
                s["kill"] = {"target": "tm", "ts_ms": int(time.time() * 1000), "containers": [tm]}
                run.log(f"SIGKILL sent to {tm}")
                run.wait("P failed", lambda: run.state(port, job) == "FAILED", timeout=180, every=1)
                run.rest(port, "GET", f"/jobs/{job}/exceptions", save_as="P-exceptions")
            else:
                run.rest(port, "PATCH", f"/jobs/{job}?mode=cancel", save_as="P-cancel")
                run.wait("P canceled", lambda: run.state(port, job) == "CANCELED")
            hist = run.rest(port, "GET", f"/jobs/{job}/checkpoints", save_as="P-checkpoints-after-cancel")
            s["P_checkpoint_attempts"] = [(h["id"], h["status"]) for h in hist["history"]]
            sel = hist["latest"]["completed"]
            run.rest(port, "GET", f"/jobs/{job}/checkpoints/details/{sel['id']}", save_as="P-selected-details")
        run.log(f"P canceled; latest completed (retained) checkpoint {sel['id']} at {sel['external_path']}")
        run.listing(run.data / "sink", "sink-before-restore" if a.restores == 1 else "sink-before-first-restore")
        if a.kind == "busy":
            # Post-cancel: separate listing (never overwrite sink-while-busy.json) and callback record.
            run.listing(run.data / "sink", "sink-after-cancel")
            t = rc.tm_text(run, tm)
            s["busy_fault"] = {"selected_is_K": sel["id"] == a.k,
                               "callback_logged": {i: f"NOTIFY_COMPLETE checkpoint={a.k} subtask={i}" in t for i in (0, 1)},
                               "interrupted": f"FAULT_BUSY_INTERRUPTED after_checkpoint={a.k} subtask={a.subtask}" in t}
            run.log(f"busy fault: {s['busy_fault']}")
            if sel["id"] != a.k:
                s["verdict"] = f"INVALID: latest completed is {sel['id']}, not K={a.k}"
        elif a.kind == "notify":
            t = rc.tm_text(run, tm)
            s["notify_fault"] = {"selected_is_K": sel["id"] == a.k,
                                 "interrupted": f"FAULT_DELAY_NOTIFY_INTERRUPTED checkpoint={a.k}" in t,
                                 "ended": f"FAULT_DELAY_NOTIFY_END checkpoint={a.k}" in t}
            run.log(f"notify fault: {s['notify_fault']}")
            if sel["id"] != a.k:
                s["verdict"] = f"INVALID: latest completed is {sel['id']}, not K={a.k}"
        run.stop_cluster(jm, tm)
        claim = "claim" if a.claim else None
        s["claim_mode"] = claim or "no_claim (default)"
        if a.restores == 2:
            # Intermediate fresh job I on a fresh cluster: restore, run, take one checkpoint, cancel.
            p_mid = a.p_mid or a.p_after
            mid_args = restore_args[:6] + [p_mid] + restore_args[7:]
            jmi, tmi = run.start_cluster("1", 18083); containers += [jmi, tmi]
            job_i, cmd_i = run.submit(jmi, savepoint=sel["external_path"], claim=claim, extra=mid_args)
            run.log(f"I {job_i} (p={p_mid}) submitted on fresh cluster from {sel['external_path']}")
            st = run.wait("I running", lambda: run.all_running(18083, job_i), timeout=180)
            run.rest(18083, "GET", f"/jobs/{job_i}", save_as="I-job-after-start")
            if st != "RUNNING":
                run.rest(18083, "GET", f"/jobs/{job_i}/exceptions", save_as="I-exceptions")
                s["verdict"] = f"FAIL: intermediate job I state {st}"
                run.stop_cluster(jmi, tmi); return s
            time.sleep(4)
            # Flink may decline a checkpoint while tasks still recover (e.g. unaligned in-flight
            # replay after a rescale): retry with backoff, recording every declined attempt.
            declined = []
            for attempt in range(12):
                try:
                    cid_i, det_i = run.trigger_checkpoint(18083, job_i, f"I-chk-attempt{attempt}")
                    break
                except Exception as e:
                    declined.append(str(e)[:300]); time.sleep(5)
            else:
                s["verdict"] = f"INCONCLUSIVE: intermediate job I declined {len(declined)} checkpoint triggers"
                run.stop_cluster(jmi, tmi); return s
            s["I_declined_triggers"] = declined
            run.rest(18083, "PATCH", f"/jobs/{job_i}?mode=cancel", save_as="I-cancel")
            run.wait("I canceled", lambda: run.state(18083, job_i) == "CANCELED")
            hist_i = run.rest(18083, "GET", f"/jobs/{job_i}/checkpoints", save_as="I-checkpoints-after-cancel")
            s["first_restore"] = {"job": job_i, "from": sel["external_path"], "from_id": sel["id"], "p": p_mid,
                                  "attempts": [(h["id"], h["status"]) for h in hist_i["history"]]}
            sel = hist_i["latest"]["completed"]
            run.rest(18083, "GET", f"/jobs/{job_i}/checkpoints/details/{sel['id']}", save_as="P-selected-details")
            run.log(f"I canceled; latest completed checkpoint {sel['id']} at {sel['external_path']}")
            run.listing(run.data / "sink", "sink-before-restore")
            job = job_i  # the producer of the checkpoint C restores from
            run.stop_cluster(jmi, tmi)
        jm2, tm2 = run.start_cluster("2", 18082); containers += [jm2, tm2]
        if s.get("kill", {}).get("target") == "all":  # no REST survived: read the selected _metadata directly
            md = run.shared_paths(jm2, sel["external_path"].removeprefix("file:"), "P-selected")
            s["P_selected_channel_state"] = next((l["channel_state"] for l in md if "channel_state" in l), None)
        job_c, cmd_c = run.submit(jm2, savepoint=sel["external_path"], claim=claim, extra=restore_args)
        run.log(f"C {job_c} submitted on fresh cluster from {sel['external_path']}")
        st = run.wait("C running", lambda: run.all_running(18082, job_c), timeout=180)
        run.rest(18082, "GET", f"/jobs/{job_c}", save_as="C-job-after-start")
        if st == "FAILED":
            run.rest(18082, "GET", f"/jobs/{job_c}/exceptions", save_as="C-exceptions"); run.log("C FAILED")
        else:
            rc.finish_c(run, s, job_c, tm2)
        s.update(job_b=job, B_checkpoint_id=sel["id"], B_checkpoint=sel["external_path"], job_c=job_c, C_submit=cmd_c)
        run.stop_cluster(jm2, tm2)
        return s
    finally:
        for c in containers:
            st = run.sh("docker", "inspect", c, "--format",
                        "{{json .State}}", check=False).stdout.strip()
            run.save(f"containers/{c}.final-state.json", st or "{}")  # OOMKilled, ExitCode, Error
            if not (run.raw / f"logs/{c}.log").exists():
                r = run.sh("docker", "logs", "-t", c, check=False); run.save(f"logs/{c}.log", r.stdout + r.stderr)
            run.sh("docker", "rm", "-f", c, check=False)
        run.sh("docker", "network", "rm", run.net, check=False)
        s["steps"] = run.steps; run.save("summary.json", s)

if __name__ == "__main__":
    print(json.dumps(main(), indent=2, default=str))
