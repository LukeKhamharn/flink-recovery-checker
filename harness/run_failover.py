"""Step 6: JobManager high-availability failover under a real crash.

ZooKeeper HA; active JobManager jm-1 with TaskManager tm-1 runs job P. A standby JobManager jm-2
and a spare TaskManager tm-2 are started once P runs. At the fault point (same faults as step 5:
busy = checkpoint K completed but not yet committed by the sink on one subtask; ack = crash while
one subtask is still inside snapshotState(K); none = after checkpoint >= 5), the harness SIGKILLs
jm-1 and tm-1. Nothing is resubmitted: jm-2 must win leadership, recover P from the HA store and
run it to the end on tm-2. Evaluated as a restore: the recovered job must restore the latest
checkpoint jm-1 completed, and the committed output must be exact.
"""
import argparse, hashlib, json, re, sys, time
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_control as rc

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("version"); ap.add_argument("out", type=Path)
    ap.add_argument("--kind", choices=["none", "ack", "busy"], default="busy")
    ap.add_argument("--k", type=int, default=3); ap.add_argument("--subtask", type=int, default=0)
    ap.add_argument("--delay", type=int, default=8000)
    ap.add_argument("--p", type=int, default=2)
    ap.add_argument("--unaligned", action="store_true"); ap.add_argument("--sum-delay-us", type=int, default=0)
    ap.add_argument("--interval", type=int, default=1500); ap.add_argument("--timeout", type=int, default=3000)
    a = ap.parse_args()
    if a.out.exists(): sys.exit("fresh directory required")
    run = rc.Run(a.version, a.out); run.data.mkdir(parents=True); run.raw.mkdir()
    rc.write_manifest(run.data / "manifest.jsonl")
    s = {"version": a.version, "image": run.image, "scenario": f"ha-failover-{a.kind}", "mode": "control",
         "fault": vars(a) | {"out": str(a.out)}, "failover": True,
         "manifest_sha256": hashlib.sha256((run.data / "manifest.jsonl").read_bytes()).hexdigest()}
    args = [a.interval, a.timeout, a.k if a.kind != "none" else -1, a.subtask, a.delay, a.kind, a.p,
            str(a.unaligned).lower(), a.sum_delay_us]
    zk = f"{run.tag}-zk"; jm1, tm1, jm2, tm2 = (f"{run.tag}-{x}" for x in ("jm-1", "tm-1", "jm-2", "tm-2"))
    containers = [zk]
    mounts = ["-v", f"{run.data}:{run.data}", "-v", f"{rc.JAR}:/job/job.jar:ro"]

    def props(addr):
        return "\n".join([f"jobmanager.rpc.address: {addr}", "rest.address: localhost", "rest.bind-address: 0.0.0.0",
                          "taskmanager.numberOfTaskSlots: 4", "parallelism.default: 2",
                          "high-availability.type: zookeeper", f"high-availability.zookeeper.quorum: {zk}:2181",
                          f"high-availability.storageDir: file://{run.data}/ha", "high-availability.cluster-id: /spike",
                          "high-availability.zookeeper.client.session-timeout: 6000",
                          "high-availability.zookeeper.client.connection-timeout: 6000",
                          "heartbeat.timeout: 10000", "heartbeat.interval: 2000"])

    def start(c, role, port=None, addr=None):
        containers.append(c)
        pub = ["-p", f"{port}:8081"] if port else []
        run.sh("docker", "run", "-d", "--name", c, "--hostname", c, "--network", run.net, *pub,
               "-e", f"FLINK_PROPERTIES={props(addr or c)}", *mounts, run.image, role)
        run.save(f"containers/{c}.inspect.json", json.loads(run.sh("docker", "inspect", c).stdout)[0])

    run.sh("docker", "network", "create", run.net)
    try:
        s["image_digest"] = run.sh("docker", "image", "inspect", run.image, "--format", "{{index .RepoDigests 0}}").stdout.strip()
        s["jar_sha256"] = hashlib.sha256(rc.JAR.read_bytes()).hexdigest()
        run.sh("docker", "run", "-d", "--name", zk, "--network", run.net, "zookeeper:3.8")
        time.sleep(3)
        start(jm1, "jobmanager", 18081); start(tm1, "taskmanager", addr=jm1)
        run.wait("tm-1 registered", lambda: run.rest(18081, "GET", "/taskmanagers")["taskmanagers"], timeout=120)
        job, cmd = run.submit(jm1, extra=args)
        run.log(f"P {job} submitted on active {jm1} with {args}")
        run.wait("P running", lambda: run.all_running(18081, job) == "RUNNING", timeout=120)
        run.rest(18081, "GET", f"/jobs/{job}", save_as="P-job-after-start")
        # Standby JobManager and spare TaskManager join before the crash.
        start(jm2, "jobmanager", 18082); start(tm2, "taskmanager", addr=jm2)
        run.wait("tm-2 registered", lambda: len(run.rest(18081, "GET", "/taskmanagers")["taskmanagers"]) == 2, timeout=120)
        tmlog = lambda: rc.tm_text(run, tm1)
        jmlog = lambda: run.sh("docker", "logs", jm1, check=False).stdout
        if a.kind == "busy":
            run.wait("busy", lambda: f"FAULT_BUSY_BEGIN after_checkpoint={a.k} subtask={a.subtask}" in tmlog(), timeout=120, every=0.2)
            run.wait("K completed", lambda: re.search(rf"Completed checkpoint {a.k} for job {job}", jmlog()), timeout=30, every=0.2)
            time.sleep(1.0)
            run.listing(run.data / "sink", "sink-while-busy")
        elif a.kind == "ack":
            run.wait("snapshot in progress", lambda: f"FAULT_DELAY_ACK_BEGIN checkpoint={a.k} subtask={a.subtask}" in tmlog(), timeout=120, every=0.2)
            time.sleep(0.5)
        else:
            run.wait("checkpoint >= 5", lambda: re.search(rf"Completed checkpoint ([5-9]|\d\d+) for job {job}", jmlog()), timeout=120, every=0.5)
        for c in (tm1, jm1):
            run.sh("docker", "kill", "--signal", "KILL", c, check=False)
        s["kill"] = {"target": "all", "ts_ms": int(time.time() * 1000), "containers": [tm1, jm1]}
        run.log(f"SIGKILL sent to active {jm1} and {tm1}")
        done = [int(m) for m in re.findall(rf"Completed checkpoint (\d+) for job {job}", run.sh("docker", "logs", jm1, check=False).stdout)]
        sel_id = max(done)
        sel_path = f"file:{run.data}/checkpoints/{job}/chk-{sel_id}"
        run.listing(run.data / "sink", "sink-before-restore")
        run.listing(run.data / "checkpoints" / job, "P-checkpoint-dir-after-kill")
        md = run.shared_paths(jm2, sel_path.removeprefix("file:"), "P-selected")
        s["P_selected_channel_state"] = next((l["channel_state"] for l in md if "channel_state" in l), None)
        # No resubmission: the standby must recover the same job ID by itself.
        st = run.wait("recovered on standby", lambda: run.all_running(18082, job), timeout=240, every=1)
        run.rest(18082, "GET", f"/jobs/{job}", save_as="C-job-after-start")
        if st != "RUNNING":
            run.rest(18082, "GET", f"/jobs/{job}/exceptions", save_as="C-exceptions"); s["verdict"] = f"recovered job {st}"
        else:
            rc.finish_c(run, s, job, tm2)
        s.update(job_b=job, B_checkpoint_id=sel_id, B_checkpoint=sel_path, job_c=job,
                 C_submit=f"(no submission: HA failover to {jm2}; expected restore -s {sel_path})")
        if a.kind == "busy":
            s["busy_fault"] = {"selected_is_K": sel_id == a.k}
        run.stop_cluster(jm2, tm2)
        return s
    finally:
        for c in containers:
            st = run.sh("docker", "inspect", c, "--format", "{{json .State}}", check=False).stdout.strip()
            run.save(f"containers/{c}.final-state.json", st or "{}")
            if not (run.raw / f"logs/{c}.log").exists():
                r = run.sh("docker", "logs", "-t", c, check=False); run.save(f"logs/{c}.log", r.stdout + r.stderr)
            run.sh("docker", "rm", "-f", c, check=False)
        run.sh("docker", "network", "rm", run.net, check=False)
        s["steps"] = run.steps; run.save("summary.json", s)

if __name__ == "__main__":
    print(json.dumps(main(), indent=2, default=str))
