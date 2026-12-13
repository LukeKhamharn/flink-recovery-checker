"""Step 2 control for FLINK-39964 on a real Flink deployment (Docker).

A: run, take checkpoints until RocksDB shared SSTs exist, stop with a NATIVE savepoint.
B: submit from the savepoint in CLAIM mode, trigger its first incremental checkpoint, cancel.
   Cluster 1 (JobManager and TaskManager of A and B) is then stopped.
C: on a fresh cluster 2 (new JobManager container, no HA state), submit from B's checkpoint path.
   If C restores, let it drain both splits, trigger a final checkpoint and wait until it finishes.

Every REST response, container log and metadata listing is saved raw under the run directory.
observations.jsonl is derived from those raw files for oracle.py; each record cites its source.
Nothing here edits checkpoint files or retries a failed control.
"""

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

JAR = Path(__file__).resolve().parent / "job/target/recovery-job-1.jar"
N, KEYS, THROTTLE_US = 60000, 32, 1000


class Run:
    def __init__(self, version, root):
        self.version = version
        self.root = root.resolve()
        self.data = self.root / "data"          # mounted at the same absolute path in every container
        self.raw = self.root / "raw"
        self.tag = f"spike-{version.replace('.', '')}-{int(time.time())}"
        self.net = self.tag
        self.image = f"flink:{version}-java17"
        self.steps = []

    # ---------- plumbing ----------
    def log(self, msg):
        line = f"{time.strftime('%H:%M:%S')} {msg}"
        print(line, flush=True)
        self.steps.append(line)

    def save(self, name, content):
        p = self.raw / name
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(content if isinstance(content, str) else json.dumps(content, indent=2))
        return p

    def sh(self, *cmd, check=True):
        r = subprocess.run(cmd, capture_output=True, text=True)
        if check and r.returncode:
            raise RuntimeError(f"{cmd}: {r.returncode}\n{r.stdout}\n{r.stderr}")
        return r

    def rest(self, port, method, path, body=None, save_as=None):
        req = urllib.request.Request(f"http://localhost:{port}{path}", method=method,
                                     data=None if body is None else json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=30) as r:
            text = r.read().decode()
        out = json.loads(text) if text else {}
        if save_as:
            self.save(f"rest/{save_as}.json", {"request": f"{method} {path}", "body": body, "response": out})
        return out

    def wait(self, what, fn, timeout=180, every=1.0):
        end = time.time() + timeout
        while time.time() < end:
            try:
                v = fn()
                if v:
                    return v
            except Exception:
                pass
            time.sleep(every)
        self.diagnose(what)
        raise TimeoutError(what)

    def diagnose(self, what):
        """On a stall, capture what every live container of this run is doing BEFORE teardown:
        Java thread dumps, process list, CPU/memory, container clock, and REST reachability."""
        label = re.sub(r"\W+", "-", what)
        names = self.sh("docker", "ps", "--filter", f"name={self.tag}", "--format", "{{.Names}}", check=False).stdout.split()
        out = [f"# stall diagnostics for wait '{what}' at host {time.time():.3f}"]
        out.append(self.sh("docker", "stats", "--no-stream", *names, check=False).stdout)
        for c in names:
            for cmd in (["date", "+%s.%N"], ["ps", "-eo", "pid,stat,pcpu,rss,etime,args"],
                        ["sh", "-c", "cat /proc/loadavg; for p in $(pgrep java); do grep -E 'State|Threads|VmRSS' /proc/$p/status; kill -3 $p; done"]):
                r = self.sh("docker", "exec", c, *cmd, check=False)
                out.append(f"## {c}: {' '.join(cmd)} (exit {r.returncode})\n{r.stdout}{r.stderr}")
        for port in (18081, 18082, 18083):
            try: out.append(f"## REST :{port} /overview -> {json.dumps(self.rest(port, 'GET', '/overview'))[:500]}")
            except Exception as e: out.append(f"## REST :{port} /overview -> {type(e).__name__}: {str(e)[:200]}")
        time.sleep(2)  # SIGQUIT thread dumps land in each container's own log, saved at teardown
        for c in names:
            r = self.sh("docker", "logs", "--tail", "4000", c, check=False)
            out.append(f"## {c}: log tail incl. thread dump\n{r.stdout[-400000:]}{r.stderr[-50000:]}")
        self.save(f"diagnostics/stall-{label}.txt", "\n".join(out))
        self.log(f"stall diagnostics saved for '{what}' ({len(names)} containers)")

    # ---------- cluster ----------
    def start_cluster(self, name, port):
        jm, tm = f"{self.tag}-jm-{name}", f"{self.tag}-tm-{name}"
        props = "\n".join([f"jobmanager.rpc.address: {jm}", "rest.address: localhost",
                           "rest.bind-address: 0.0.0.0", "taskmanager.numberOfTaskSlots: 4",
                           "parallelism.default: 2", "high-availability.type: NONE"])
        mounts = ["-v", f"{self.data}:{self.data}", "-v", f"{JAR}:/job/job.jar:ro"]
        self.sh("docker", "run", "-d", "--name", jm, "--network", self.net, "-p", f"{port}:8081",
                "-e", f"FLINK_PROPERTIES={props}", *mounts, self.image, "jobmanager")
        self.sh("docker", "run", "-d", "--name", tm, "--network", self.net,
                "-e", f"FLINK_PROPERTIES={props}", *mounts, self.image, "taskmanager")
        self.wait("taskmanager registered", lambda: self.rest(port, "GET", "/taskmanagers")["taskmanagers"])
        for c in (jm, tm):
            insp = json.loads(self.sh("docker", "inspect", c).stdout)[0]
            self.save(f"containers/{c}.inspect.json", insp)
        self.log(f"cluster {name}: {jm} (REST :{port}), {tm}")
        return jm, tm

    def stop_cluster(self, *containers):
        for c in containers:
            r = self.sh("docker", "logs", "-t", c, check=False)
            self.save(f"logs/{c}.log", r.stdout + r.stderr)
            self.save(f"containers/{c}.state-before-stop.json",
                      self.sh("docker", "inspect", c, "--format", "{{json .State}}", check=False).stdout.strip() or "{}")
            self.sh("docker", "stop", "-t", "20", c, check=False)
            code = self.sh("docker", "wait", c, check=False).stdout.strip()
            self.log(f"stopped {c}, exit {code}")

    def submit(self, jm, savepoint=None, claim=None, extra=()):
        args = ["docker", "exec", jm, "/opt/flink/bin/flink", "run", "-d"]
        if savepoint:
            args += ["-s", savepoint]
        if claim:
            args += ["-cm", claim]
        args += ["-c", "spike.RecoveryJob", "/job/job.jar", str(N), str(KEYS), str(self.data), str(THROTTLE_US),
                 str(self.data / "manifest.jsonl"), *map(str, extra)]
        r = self.sh(*args, check=False)
        name = f"cli/submit-{jm}.txt"
        self.save(name, f"$ {' '.join(args)}\nexit={r.returncode}\n{r.stdout}\n{r.stderr}")
        m = re.search(r"JobID ([0-9a-f]{32})", r.stdout)
        if not m:
            raise RuntimeError(f"submission failed, see raw/{name}")
        return m.group(1), " ".join(args)

    def state(self, port, job):
        return self.rest(port, "GET", f"/jobs/{job}")["state"]

    def all_running(self, port, job):
        j = self.rest(port, "GET", f"/jobs/{job}")
        if j["state"] in ("FAILED", "CANCELED", "FINISHED"):
            return j["state"]
        return "RUNNING" if all(v["status"] == "RUNNING" for v in j["vertices"]) else None

    def trigger_checkpoint(self, port, job, label):
        t = self.rest(port, "POST", f"/jobs/{job}/checkpoints", {}, save_as=f"{label}-trigger")
        res = self.wait("checkpoint result", lambda: (lambda r: r if r["status"]["id"] == "COMPLETED" else None)(
            self.rest(port, "GET", f"/jobs/{job}/checkpoints/{t['request-id']}")), timeout=120)
        self.save(f"rest/{label}-trigger-result.json", res)
        if {"failure-cause", "failureCause"} & set(res.get("operation", {})):
            raise RuntimeError(f"checkpoint failed: {res}")
        cid = res["operation"]["checkpointId"]
        det = self.wait("checkpoint details", lambda: self.rest(
            port, "GET", f"/jobs/{job}/checkpoints/details/{cid}", save_as=f"{label}-details"), timeout=60)
        return cid, det

    def shared_paths(self, jm, directory, label):
        r = self.sh("docker", "exec", jm, "java", "-cp", "/opt/flink/lib/*:/job/job.jar",
                    "spike.SharedStatePaths", directory, check=False)
        self.save(f"metadata/{label}.jsonl", r.stdout + (f"\n# stderr:\n{r.stderr}" if r.returncode else ""))
        if r.returncode:
            raise RuntimeError(f"metadata reader failed on {directory}: {r.stderr[-2000:]}")
        return [json.loads(l) for l in r.stdout.splitlines() if l.startswith("{")]

    def listing(self, directory, label):
        rows = []
        for p in sorted(Path(directory).rglob("*")):
            if p.is_file():
                st = p.stat()  # inode: a rename (in-progress -> finished) keeps it; FLINK-39085 evidence
                rows.append({"path": str(p), "bytes": st.st_size, "inode": st.st_ino, "mtime_ns": st.st_mtime_ns,
                             "sha256": hashlib.sha256(p.read_bytes()).hexdigest()})
        self.save(f"listings/{label}.json", rows)
        return rows


def to_path(p):
    """Flink reports 'file:/abs/chk-3' or 'file:///abs/chk-3/_metadata'; return '/abs/chk-3/_metadata'."""
    p = re.sub(r"^file:/*", "/", p).rstrip("/")
    return p if p.endswith("/_metadata") else p + "/_metadata"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("version")
    ap.add_argument("out", type=Path)
    ap.add_argument("--no-restore", action="store_true", help="clean-start baseline: one job, no restore")
    a = ap.parse_args()
    if a.out.exists():
        sys.exit(f"{a.out} exists; every run needs a fresh directory")
    run = Run(a.version, a.out)
    run.data.mkdir(parents=True)
    run.raw.mkdir()
    summary = {"version": a.version, "image": run.image, "mode": "baseline" if a.no_restore else "control"}
    write_manifest(run.data / "manifest.jsonl")
    summary["manifest_sha256"] = hashlib.sha256((run.data / "manifest.jsonl").read_bytes()).hexdigest()
    summary["manifest_frozen_at"] = time.time()
    run.sh("docker", "network", "create", run.net)
    containers = []
    try:
        digest = run.sh("docker", "image", "inspect", run.image, "--format", "{{index .RepoDigests 0}}").stdout.strip()
        summary["image_digest"] = digest
        summary["jar_sha256"] = hashlib.sha256(JAR.read_bytes()).hexdigest()
        if a.no_restore:
            jm2, tm2 = run.start_cluster("2", 18082)
            containers += [jm2, tm2]
            job_c, cmd_c = run.submit(jm2)
            run.log(f"baseline job {job_c} submitted, no restore")
            summary.update(job_c=job_c, C_submit=cmd_c)
            run.wait("baseline running", lambda: run.all_running(18082, job_c), timeout=180)
            run.rest(18082, "GET", f"/jobs/{job_c}", save_as="C-job-after-start")
            finish_c(run, summary, job_c, tm2)
            run.stop_cluster(jm2, tm2)
            return summary
        jm1, tm1 = run.start_cluster("1", 18081)
        containers += [jm1, tm1]

        # ---- A ----
        job_a, _ = run.submit(jm1)
        run.log(f"A submitted {job_a}")
        run.wait("A running", lambda: run.all_running(18081, job_a) == "RUNNING", timeout=120)
        time.sleep(5)
        for k in range(10):
            cid, det = run.trigger_checkpoint(18081, job_a, f"A-chk{k}")
            sst = [p for p in run.shared_paths(jm1, to_path(det["external_path"])[:-10], f"A-chk-{cid}") if "path" in p]
            run.log(f"A checkpoint {cid}: {len(sst)} shared SST handles")
            if sst:
                break
            time.sleep(2)
        else:
            raise RuntimeError("A never produced shared SST files; control invalid")
        stop = run.rest(18081, "POST", f"/jobs/{job_a}/stop",
                        {"targetDirectory": f"file://{run.data}/savepoints", "drain": False, "formatType": "NATIVE"},
                        save_as="A-stop-with-savepoint")
        sp = run.wait("savepoint", lambda: (lambda r: r if r["status"]["id"] == "COMPLETED" else None)(
            run.rest(18081, "GET", f"/jobs/{job_a}/savepoints/{stop['request-id']}")))
        run.save("rest/A-savepoint-result.json", sp)
        sp_loc = sp["operation"]["location"]
        sp_dir = to_path(sp_loc)[:-10]
        run.log(f"A stopped with NATIVE savepoint {sp_loc}")
        sp_shared = run.shared_paths(jm1, sp_dir, "savepoint")
        sp_files = run.listing(sp_dir, "savepoint")

        # ---- B ----
        job_b, _ = run.submit(jm1, savepoint=sp_loc, claim="claim")
        run.log(f"B submitted {job_b} from savepoint, CLAIM")
        run.wait("B running", lambda: run.all_running(18081, job_b) == "RUNNING", timeout=120)
        # Select B's FIRST completed checkpoint, whichever Flink completes first; never trigger one.
        first = run.wait("B first completed checkpoint", lambda: next(iter(sorted(
            (h for h in run.rest(18081, "GET", f"/jobs/{job_b}/checkpoints").get("history", [])
             if h["status"] == "COMPLETED"), key=lambda h: h["id"])), None), timeout=120, every=0.2)
        cid_b = first["id"]
        run.rest(18081, "PATCH", f"/jobs/{job_b}?mode=cancel", save_as="B-cancel")
        run.wait("B canceled", lambda: run.state(18081, job_b) == "CANCELED")
        hist = run.rest(18081, "GET", f"/jobs/{job_b}/checkpoints", save_as="B-checkpoints-after-cancel")
        det_b = run.rest(18081, "GET", f"/jobs/{job_b}/checkpoints/details/{cid_b}", save_as="B-first-chk-details")
        completed = sorted(h["id"] for h in hist.get("history", []) if h["status"] == "COMPLETED")
        summary["B_completed_checkpoints"] = completed
        summary["B_all_checkpoint_attempts"] = [(h["id"], h["status"]) for h in hist.get("history", [])]
        chk_b = to_path(det_b["external_path"])
        run.log(f"B first completed checkpoint {cid_b} at {det_b['external_path']}; B completed overall: {completed}")
        if completed != [cid_b]:
            summary["verdict"] = f"INVALID CONTROL: B completed {completed}, not only its first checkpoint"
            run.stop_cluster(jm1, tm1)
            return summary
        run.log("B canceled")
        b_shared = run.shared_paths(jm1, chk_b[:-10], f"B-chk-{cid_b}")
        run.listing(chk_b[:-10], f"B-chk-{cid_b}")
        run.listing(run.data / "checkpoints", "all-checkpoints-after-B")
        run.stop_cluster(jm1, tm1)

        sp_names = {Path(f["path"]).name for f in sp_files}
        reuse = [h for h in b_shared if "path" in h and Path(h["path"]).name in sp_names]
        summary["savepoint"] = sp_loc
        summary["B_checkpoint"] = det_b["external_path"]
        summary["B_shared_handles"] = len([h for h in b_shared if "path" in h])
        summary["B_handles_reusing_savepoint_files"] = reuse
        for h in reuse:
            p = Path(re.sub(r"^file:/*", "/", h["path"]))
            h["exists_at_recorded_path"] = p.exists()
            h["exists_in_savepoint_dir"] = (Path(sp_dir) / p.name).exists() or any(
                Path(f["path"]).name == p.name for f in sp_files)
        run.save("sst-reuse.json", reuse)
        run.log(f"B checkpoint references {len(reuse)} SST file(s) by name from the savepoint")
        if not reuse:
            summary["verdict"] = "INVALID CONTROL: no savepoint SST reuse in B's first checkpoint"
            return summary

        # ---- C on a fresh cluster ----
        jm2, tm2 = run.start_cluster("2", 18082)
        containers += [jm2, tm2]
        run.save("listings/jm2-fresh-state.txt",
                 run.sh("docker", "exec", jm2, "bash", "-c", "ls -la /opt/flink /tmp; env | grep -i -E 'high|ha' || true").stdout)
        job_c, cmd_c = run.submit(jm2, savepoint=det_b["external_path"])
        run.log(f"C submitted {job_c} on fresh cluster from {det_b['external_path']}")
        st = run.wait("C running or failed", lambda: run.all_running(18082, job_c), timeout=180)
        run.rest(18082, "GET", f"/jobs/{job_c}", save_as="C-job-after-start")
        run.rest(18082, "GET", f"/jobs/{job_c}/checkpoints", save_as="C-checkpoints-after-start")
        if st == "RUNNING":
            time.sleep(3)
            st = run.state(18082, job_c)
        summary["C_state_after_start"] = st
        if st == "FAILED":
            run.rest(18082, "GET", f"/jobs/{job_c}/exceptions", save_as="C-exceptions")
            run.log("C FAILED during restore")
        else:
            run.log("C restored and running; waiting for both splits to drain")
            finish_c(run, summary, job_c, tm2)
        summary.update(job_a=job_a, job_b=job_b, job_c=job_c, B_checkpoint_id=cid_b, C_submit=cmd_c)
        run.stop_cluster(jm2, tm2)
        return summary
    finally:
        for c in containers:
            st = run.sh("docker", "inspect", c, "--format",
                        "{{json .State}}", check=False).stdout.strip()
            run.save(f"containers/{c}.final-state.json", st or "{}")  # OOMKilled, ExitCode, Error
            if not (run.raw / f"logs/{c}.log").exists():
                r = run.sh("docker", "logs", "-t", c, check=False)
                run.save(f"logs/{c}.log", r.stdout + r.stderr)
            run.sh("docker", "rm", "-f", c, check=False)
        run.sh("docker", "network", "rm", run.net, check=False)
        summary["steps"] = run.steps
        run.save("summary.json", summary)


def write_manifest(path):
    half = N // 2
    with open(path, "w") as f:
        for i in range(N):
            split, seq = ("A", i) if i < half else ("B", i - half)
            f.write(json.dumps({"split": split, "seq": seq, "key": f"{split}-k{seq % KEYS}",
                                "delta": ((i * 7) % 11) - 5}) + "\n")


def finish_c(run, summary, job_c, tm2):
    run.wait("drain", lambda: drained(run, tm2), timeout=600, every=1)
    run.rest(18082, "GET", f"/jobs/{job_c}", save_as="C-job-after-drain")
    run.listing(run.data / "sink", "sink-before-final")
    if run.state(18082, job_c) == "RUNNING":
        try:
            cid_f, _ = run.trigger_checkpoint(18082, job_c, "C-final")
            run.log(f"C final checkpoint {cid_f} triggered by harness")
        except Exception as e:
            run.log(f"harness trigger not used: {str(e)[:200]}")
    run.wait("C finished", lambda: run.state(18082, job_c) == "FINISHED", timeout=300)
    run.rest(18082, "GET", f"/jobs/{job_c}", save_as="C-job-finished")
    hist = run.rest(18082, "GET", f"/jobs/{job_c}/checkpoints", save_as="C-checkpoints-final")
    done = [h for h in hist.get("history", []) if h["status"] == "COMPLETED"]
    summary["C_completed_checkpoints"] = [(h["id"], h["trigger_timestamp"], h.get("checkpoint_type")) for h in done]
    for h in done:
        run.rest(18082, "GET", f"/jobs/{job_c}/checkpoints/details/{h['id']}", save_as=f"C-chk-{h['id']}-details")
    time.sleep(2)
    run.listing(run.data / "sink", "sink-after-finish")
    run.log(f"C FINISHED; completed checkpoints {summary['C_completed_checkpoints']}")


def tm_text(run, tm):
    return run.sh("docker", "logs", tm, check=False).stdout


def drained(run, tm):
    t = tm_text(run, tm)
    return "split=A" in t and "split=B" in t and t.count("SPLIT_LAST_SEEN") >= 2


if __name__ == "__main__":
    print(json.dumps(main(), indent=2, default=str))
