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
    ap.add_argument("--kind", choices=["none", "ack", "busy", "hang"], default="busy")
    ap.add_argument("--kill-target", choices=["all", "jm"], default="all",
                    help="all = active JM + its TM (spare TM takes over); jm = only the active JM, the TM survives (FLINK-39085)")
    ap.add_argument("--features", default="", help="e.g. defaultroll,restart")
    ap.add_argument("--sink-fs", choices=["local", "s3", "hdfs"], default="local",
                    help="s3 = FileSink writes to a LocalStack S3 bucket via flink-s3-fs-hadoop (mirrored to data/sink afterwards)")
    ap.add_argument("--patch", type=Path, default=None, help="jar mounted as /opt/flink/lib/00-patch.jar on every Flink container")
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
         "fault": vars(a) | {"out": str(a.out), "patch": str(a.patch)}, "failover": True,
         "patch_sha256": hashlib.sha256(a.patch.read_bytes()).hexdigest() if a.patch else None,
         "manifest_sha256": hashlib.sha256((run.data / "manifest.jsonl").read_bytes()).hexdigest()}
    features = ",".join(x for x in [a.features, {"s3": "s3sink", "hdfs": "hdfssink"}.get(a.sink_fs, "")] if x)
    args = [a.interval, a.timeout, a.k if a.kind != "none" else -1, a.subtask, a.delay, a.kind, a.p,
            str(a.unaligned).lower(), a.sum_delay_us, features or "none"]
    zk = f"{run.tag}-zk"; jm1, tm1, jm2, tm2 = (f"{run.tag}-{x}" for x in ("jm-1", "tm-1", "jm-2", "tm-2"))
    s3 = f"{run.tag}-s3"; S3_IMAGE = "localstack/localstack:4"
    nn, dn = f"{run.tag}-namenode", f"{run.tag}-datanode"; HADOOP_IMAGE = "apache/hadoop:3.4.1"
    HADOOP_LIB_VOLUME = "spike-hadoop-3.4.1-client"
    hconf = run.data / "hadoop-conf"
    containers = [zk]
    mounts = ["-v", f"{run.data}:{run.data}", "-v", f"{rc.JAR}:/job/job.jar:ro"] + \
             (["-v", f"{a.patch.resolve()}:/opt/flink/lib/00-patch.jar:ro"] if a.patch else [])

    def props(addr):
        return "\n".join([f"jobmanager.rpc.address: {addr}", "rest.address: localhost", "rest.bind-address: 0.0.0.0",
                          "taskmanager.numberOfTaskSlots: 4", "parallelism.default: 2",
                          "high-availability.type: zookeeper", f"high-availability.zookeeper.quorum: {zk}:2181",
                          f"high-availability.storageDir: file://{run.data}/ha", "high-availability.cluster-id: /spike",
                          "high-availability.zookeeper.client.session-timeout: 6000",
                          "high-availability.zookeeper.client.connection-timeout: 6000",
                          "heartbeat.timeout: 10000", "heartbeat.interval: 2000"] +
                         ([f"s3.endpoint: http://{s3}:4566", "s3.path.style.access: true",
                           "s3.access-key: test", "s3.secret-key: test"] if a.sink_fs == "s3" else []))

    hadoop_env = ["-e", "HADOOP_CLASSPATH=" + ":".join(f"/opt/hadoop-client/{d}" for d in
                  ["common/lib/*", "common/*", "hdfs", "hdfs/lib/*", "hdfs/*"]), "-e", f"HADOOP_CONF_DIR={hconf}",
                  "-v", f"{HADOOP_LIB_VOLUME}:/opt/hadoop-client:ro"] if a.sink_fs == "hdfs" else []

    def s3cli(*cmd):  # aws CLI inside the LocalStack container
        return run.sh("docker", "exec", s3, "awslocal", *cmd, check=False)

    def hdfs(*cmd):
        return run.sh("docker", "exec", nn, "hdfs", *cmd, check=False)

    def sink_listing(label):
        run.listing(run.data / "sink", label)
        if a.sink_fs == "hdfs":  # every file incl. in-progress ones: one WebHDFS call (an `hdfs` CLI call is a slow emulated JVM)
            import urllib.request
            url = f"http://localhost:19870/webhdfs/v1/spike{run.data}/sink?op=LISTSTATUS&user.name=hadoop"
            try:
                st = json.loads(urllib.request.urlopen(url, timeout=10).read())["FileStatuses"]["FileStatus"]
            except Exception as e:
                st = []; run.log(f"WebHDFS listing {label} failed: {e}")
            files = [{"name": f["pathSuffix"], "bytes": f["length"], "mtime_ms": f["modificationTime"], "checksum": None}
                     for f in st if f["type"] == "FILE"]
            run.save(f"listings/{label}-hdfs.json", files)
        if a.sink_fs == "s3":  # finished objects AND in-progress multipart uploads (S3 keeps unfinished part files there)
            objs = s3cli("s3api", "list-objects-v2", "--bucket", "spike").stdout
            mpus = s3cli("s3api", "list-multipart-uploads", "--bucket", "spike").stdout
            run.save(f"listings/{label}-s3.json", {"objects": json.loads(objs or "{}"), "multipart_uploads": json.loads(mpus or "{}")})

    def start(c, role, port=None, addr=None):
        containers.append(c)
        pub = ["-p", f"{port}:8081"] if port else []
        run.sh("docker", "run", "-d", "--name", c, "--hostname", c, "--network", run.net, *pub,
               "-e", f"FLINK_PROPERTIES={props(addr or c)}",
               *(["-e", f"ENABLE_BUILT_IN_PLUGINS=flink-s3-fs-hadoop-{a.version}.jar"] if a.sink_fs == "s3" else []),
               *hadoop_env,
               *mounts, run.image, role)
        run.save(f"containers/{c}.inspect.json", json.loads(run.sh("docker", "inspect", c).stdout)[0])

    run.sh("docker", "network", "create", run.net)
    try:
        s["image_digest"] = run.sh("docker", "image", "inspect", run.image, "--format", "{{index .RepoDigests 0}}").stdout.strip()
        s["jar_sha256"] = hashlib.sha256(rc.JAR.read_bytes()).hexdigest()
        run.sh("docker", "run", "-d", "--name", zk, "--network", run.net, "zookeeper:3.8")
        if a.sink_fs == "s3":
            containers.append(s3)
            run.sh("docker", "run", "-d", "--name", s3, "--hostname", s3, "--network", run.net,
                   "-e", "SERVICES=s3", "-v", f"{run.data}:{run.data}", S3_IMAGE)
            run.wait("s3 ready", lambda: s3cli("s3", "mb", "s3://spike").returncode == 0 or
                     "BucketAlreadyOwnedByYou" in s3cli("s3", "mb", "s3://spike").stderr, timeout=120, every=2)
            s["s3_image_digest"] = run.sh("docker", "image", "inspect", S3_IMAGE, "--format", "{{index .RepoDigests 0}}").stdout.strip()
        if a.sink_fs == "hdfs":
            # Hadoop client jars for Flink (HADOOP_CLASSPATH), copied once from the same image into a volume.
            if run.sh("docker", "volume", "inspect", HADOOP_LIB_VOLUME, check=False).returncode != 0:
                run.sh("docker", "run", "--rm", "--platform", "linux/amd64", "--user", "root", "-v", f"{HADOOP_LIB_VOLUME}:/t", "--entrypoint", "bash",
                       HADOOP_IMAGE, "-c", "cp -r /opt/hadoop/share/hadoop/common /opt/hadoop/share/hadoop/hdfs /t/")
            hconf.mkdir()
            site = lambda props: "<configuration>" + "".join(f"<property><name>{k}</name><value>{v}</value></property>"
                                                            for k, v in props.items()) + "</configuration>"
            (hconf / "core-site.xml").write_text(site({"fs.defaultFS": "hdfs://namenode:8020"}))
            (hconf / "hdfs-site.xml").write_text(site({"dfs.replication": "1",
                "dfs.client.block.write.replace-datanode-on-failure.enable": "false"}))
            henv = ["-e", "CORE-SITE.XML_fs.defaultFS=hdfs://namenode:8020", "-e", "HDFS-SITE.XML_dfs.replication=1",
                    "-e", "HDFS-SITE.XML_dfs.permissions.enabled=false", "-e", "HDFS-SITE.XML_dfs.namenode.datanode.registration.ip-hostname-check=false",
                    "-v", f"{run.data}:{run.data}"]
            containers.extend([nn, dn])
            run.sh("docker", "run", "-d", "--platform", "linux/amd64", "--name", nn, "--hostname", "namenode", "--network", run.net,
                   "--network-alias", "namenode", "-p", "19870:9870", "-e", "ENSURE_NAMENODE_DIR=/tmp/hadoop-hadoop/dfs/name", *henv, HADOOP_IMAGE, "hdfs", "namenode")
            run.sh("docker", "run", "-d", "--platform", "linux/amd64", "--name", dn, "--hostname", dn, "--network", run.net,
                   *henv, HADOOP_IMAGE, "hdfs", "datanode")
            run.wait("hdfs ready", lambda: hdfs("dfs", "-mkdir", "-p", "/spike").returncode == 0 and
                     "Live datanodes (1)" in hdfs("dfsadmin", "-report").stdout, timeout=240, every=3)
            s["hadoop_image_digest"] = run.sh("docker", "image", "inspect", HADOOP_IMAGE, "--format", "{{index .RepoDigests 0}}").stdout.strip()
        time.sleep(3)
        start(jm1, "jobmanager", 18081); start(tm1, "taskmanager", addr=jm1)
        run.wait("tm-1 registered", lambda: run.rest(18081, "GET", "/taskmanagers")["taskmanagers"], timeout=120)
        job, cmd = run.submit(jm1, extra=args)
        run.log(f"P {job} submitted on active {jm1} with {args}")
        run.wait("P running", lambda: run.all_running(18081, job) == "RUNNING", timeout=120)
        run.rest(18081, "GET", f"/jobs/{job}", save_as="P-job-after-start")
        # Standby JobManager and spare TaskManager join before the crash.
        start(jm2, "jobmanager", 18082)
        if a.kill_target == "all":
            start(tm2, "taskmanager", addr=jm2)
            run.wait("tm-2 registered", lambda: len(run.rest(18081, "GET", "/taskmanagers")["taskmanagers"]) == 2, timeout=120)
        else:
            time.sleep(5)  # standby JM up and waiting for leadership; no spare TM: the survivor must be reused
        tmlog = lambda: rc.tm_text(run, tm1)
        jmlog = lambda: run.sh("docker", "logs", jm1, check=False).stdout
        if a.kind == "busy":
            run.wait("busy", lambda: f"FAULT_BUSY_BEGIN after_checkpoint={a.k} subtask={a.subtask}" in tmlog(), timeout=120, every=0.2)
            run.wait("K completed", lambda: re.search(rf"Completed checkpoint {a.k} for job {job}", jmlog()), timeout=30, every=0.2)
            time.sleep(1.0)
            sink_listing("sink-while-busy")
        elif a.kind == "ack":
            run.wait("snapshot in progress", lambda: f"FAULT_DELAY_ACK_BEGIN checkpoint={a.k} subtask={a.subtask}" in tmlog(), timeout=120, every=0.2)
            time.sleep(0.5)
        elif a.kind == "hang":
            run.wait("hang", lambda: re.search(rf"FAULT_HANG_BEGIN after_checkpoint={a.k} subtask={a.subtask} instance=(\w+)", tmlog()), timeout=120, every=0.2)
            s["hang_old_instance"] = re.search(rf"FAULT_HANG_BEGIN after_checkpoint={a.k} subtask={a.subtask} instance=(\w+)", tmlog()).group(1)
            time.sleep(0.5)
            sink_listing("sink-while-hanging")
        else:
            run.wait("checkpoint >= 5", lambda: re.search(rf"Completed checkpoint ([5-9]|\d\d+) for job {job}", jmlog()), timeout=120, every=0.5)
        victims = [tm1, jm1] if a.kill_target == "all" else [jm1]
        for c in victims:
            run.sh("docker", "kill", "--signal", "KILL", c, check=False)
        s["kill"] = {"target": a.kill_target, "ts_ms": int(time.time() * 1000), "containers": victims}
        run.log(f"SIGKILL sent to {victims}")
        tm_eval = tm2 if a.kill_target == "all" else tm1
        done = [int(m) for m in re.findall(rf"Completed checkpoint (\d+) for job {job}", run.sh("docker", "logs", jm1, check=False).stdout)]
        sel_id = max(done)
        sel_path = f"file:{run.data}/checkpoints/{job}/chk-{sel_id}"
        sink_listing("sink-before-restore")
        run.listing(run.data / "checkpoints" / job, "P-checkpoint-dir-after-kill")
        md = run.shared_paths(jm2, sel_path.removeprefix("file:"), "P-selected")  # standby JM container is alive
        s["P_selected_channel_state"] = next((l["channel_state"] for l in md if "channel_state" in l), None)
        # No resubmission: the standby must recover the same job ID by itself.
        st = run.wait("recovered on standby", lambda: run.all_running(18082, job), timeout=240, every=1)
        run.rest(18082, "GET", "/taskmanagers", save_as="C-taskmanagers")
        run.rest(18082, "GET", f"/jobs/{job}", save_as="C-job-after-start")
        if st != "RUNNING":
            run.rest(18082, "GET", f"/jobs/{job}/exceptions", save_as="C-exceptions"); s["verdict"] = f"recovered job {st}"
        else:
            if a.kind == "hang" and a.kill_target == "jm":
                # FLINK-39085 evidence: the replacement copy of the hung subtask initializes on the SAME
                # TaskManager while the old copy is still inside user code; then the old copy wakes up.
                old_i = s["hang_old_instance"]
                pat_new = rf"SUM_INITIALIZED subtask={a.subtask} restored=true instance=(\w+)"
                run.wait("replacement copy initialized", lambda: re.search(pat_new, rc.tm_text(run, tm1)), timeout=120, every=0.5)
                sink_listing("sink-after-replacement")
                if a.sink_fs in ("s3", "hdfs"):  # snapshot the committed files before the stale copy can act on them
                    run.wait("job finished or old copy woke", lambda: run.state(18082, job) == "FINISHED" or
                             f"FAULT_HANG_END after_checkpoint={a.k} subtask={a.subtask} instance={old_i}" in rc.tm_text(run, tm1),
                             timeout=a.delay / 1000 + 120, every=0.2)
                    s["s3_snapshot_taken_when"] = "FINISHED first" if f"instance={old_i} interrupts" not in rc.tm_text(run, tm1) else "old copy woke first"
                    sink_listing("sink-at-finish-before-wake")
                run.wait("old copy wakes up", lambda: f"FAULT_HANG_END after_checkpoint={a.k} subtask={a.subtask} instance={old_i}" in rc.tm_text(run, tm1),
                         timeout=a.delay / 1000 + 60, every=0.5)
                time.sleep(2)
                sink_listing("sink-after-old-copy-woke")
                t = rc.tm_text(run, tm1)
                i_new = t.find(re.search(pat_new, t).group(0)); i_end = t.find(f"FAULT_HANG_END after_checkpoint={a.k} subtask={a.subtask} instance={old_i}")
                s["overlap"] = {"old_instance": old_i, "new_instance": re.search(pat_new, t).group(1),
                                "replacement_initialized_before_old_copy_woke": 0 <= i_new < i_end}
                run.log(f"overlap evidence: {s['overlap']}")
            rc.finish_c(run, s, job, tm_eval)
            if a.sink_fs == "hdfs":
                time.sleep(10)  # give a late write by the stale copy time to reach HDFS
                sink_listing("sink-after-finish")
                r = run.sh("docker", "exec", nn, "hdfs", "dfs", "-get", f"/spike{run.data}/sink", str(run.data / "sink"), check=False)
                run.log(f"HDFS sink copied to {run.data / 'sink'} (exit {r.returncode})")
                run.listing(run.data / "sink", "sink-after-finish-mirrored")
            if a.sink_fs == "s3":
                time.sleep(10)  # give a late write by the stale copy time to reach S3
                sink_listing("sink-after-finish")
                r = s3cli("s3", "sync", f"s3://spike{run.data}/sink", str(run.data / "sink"))
                run.log(f"S3 sink mirrored to {run.data / 'sink'} (exit {r.returncode})")
                # flink-s3-fs-hadoop leaves "incomplete part" temp objects (_part-..._tmp_<uuid>) next to the
                # output; they are not committed files. Kept, but outside data/sink.
                tmpdir = run.data / "s3-temp-objects"; tmpdir.mkdir(exist_ok=True)
                for f in (run.data / "sink").rglob("_part-*_tmp_*"):
                    f.rename(tmpdir / f.name)
                run.listing(run.data / "sink", "sink-after-finish-mirrored")
        s.update(job_b=job, B_checkpoint_id=sel_id, B_checkpoint=sel_path, job_c=job,
                 C_submit=f"(no submission: HA failover to {jm2}; expected restore -s {sel_path})")
        if a.kind == "busy":
            s["busy_fault"] = {"selected_is_K": sel_id == a.k}
        run.stop_cluster(*([jm2, tm2] if a.kill_target == "all" else [jm2, tm1]))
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
