"""Step 8: reproduce FLINK-41456 end to end on a real cluster (stock Flink image unless --patch).

P: source(sp_before) -> map(mp, slow) -> FileSink(mp), unaligned checkpoints, source->map edge without
a partitioner (a rebalance while sp != mp). The harness waits until a completed checkpoint holds
in-flight data on the map vertex, cancels P, and restores C on a fresh cluster with sp_after == mp, so
the edge becomes forward and source, map and sink chain into ONE task that starts at the source.

Exactly-once contract checked here (not by oracle.py, whose running-sum model needs per-key order):
every number 0..n-1 appears exactly once in the committed (finished) sink files.
Possible outcomes: REJECTED (Flink refuses the restore: safe), PASS (all records, exactly once),
DATA_LOSS / DUPLICATES (contract broken), INCONCLUSIVE (precondition not shown).
"""
import argparse, hashlib, json, re, sys, time
from collections import Counter
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_control as rc

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("version"); ap.add_argument("out", type=Path)
    ap.add_argument("--n", type=int, default=60000)
    ap.add_argument("--sp-before", type=int, default=None); ap.add_argument("--sp-after", type=int, default=None)
    ap.add_argument("--mp", type=int, default=2); ap.add_argument("--delay-us", type=int, default=1000)
    ap.add_argument("--interval", type=int, default=1000)
    ap.add_argument("--patch", type=Path, default=None, help="jar mounted first on /opt/flink/lib (class overlay)")
    ap.add_argument("--shape", choices=["chain", "side"], default="chain",
                    help="chain: ChainedExchangeJob (original report). side: SideOutputChainJob (review follow-up: "
                         "side output of a chain split on restore; --sp-before/--sp-after are then the MAIN SINK parallelism)")
    ap.add_argument("--side-delay-us", type=int, default=1000)
    a = ap.parse_args()
    # defaults per shape: chain = source 3 -> 2 (chains away the rebalance); side = main sink 2 -> 3 (splits the chain)
    dflt = (3, 2) if a.shape == "chain" else (2, 3)
    if a.sp_before is None: a.sp_before = dflt[0]
    if a.sp_after is None: a.sp_after = dflt[1]
    if a.out.exists(): sys.exit("fresh directory required")
    run = rc.Run(a.version, a.out); run.data.mkdir(parents=True); run.raw.mkdir()
    if a.patch:  # overlay: lib/ is scanned alphabetically, "00-" sorts before flink-dist
        orig = run.start_cluster
        def start_cluster(name, port, _o=orig):
            jm, tm = f"{run.tag}-jm-{name}", f"{run.tag}-tm-{name}"
            props = "\n".join([f"jobmanager.rpc.address: {jm}", "rest.address: localhost", "rest.bind-address: 0.0.0.0",
                               "taskmanager.numberOfTaskSlots: 4", "parallelism.default: 2", "high-availability.type: NONE"])
            mounts = ["-v", f"{run.data}:{run.data}", "-v", f"{rc.JAR}:/job/job.jar:ro",
                      "-v", f"{a.patch.resolve()}:/opt/flink/lib/00-patch.jar:ro"]
            for c, role, pub in ((jm, "jobmanager", ["-p", f"{port}:8081"]), (tm, "taskmanager", [])):
                run.sh("docker", "run", "-d", "--name", c, "--network", run.net, *pub,
                       "-e", f"FLINK_PROPERTIES={props}", *mounts, run.image, role)
            run.wait("taskmanager registered", lambda: run.rest(port, "GET", "/taskmanagers")["taskmanagers"])
            for c in (jm, tm): run.save(f"containers/{c}.inspect.json", json.loads(run.sh("docker", "inspect", c).stdout)[0])
            run.log(f"cluster {name} (PATCHED with {a.patch.name}): {jm} (REST :{port}), {tm}")
            return jm, tm
        run.start_cluster = start_cluster
    s = {"version": a.version, "image": run.image, "scenario": "FLINK-41456 chained exchange", "args": vars(a) | {"out": str(a.out), "patch": str(a.patch)},
         "patch_sha256": hashlib.sha256(a.patch.read_bytes()).hexdigest() if a.patch else None}

    def submit(jm, sp, savepoint=None):
        cmd = ["docker", "exec", jm, "/opt/flink/bin/flink", "run", "-d", *(["-s", savepoint] if savepoint else []),
               *(["-c", "spike.ChainedExchangeJob", "/job/job.jar", str(a.n), str(run.data), str(sp), str(a.mp), str(a.delay_us), str(a.interval)]
                 if a.shape == "chain" else
                 ["-c", "spike.SideOutputChainJob", "/job/job.jar", str(a.n), str(run.data), str(sp), str(a.side_delay_us), str(a.interval)])]
        r = run.sh(*cmd, check=False)
        run.save(f"cli/submit-{jm}.txt", f"$ {' '.join(cmd)}\nexit={r.returncode}\n{r.stdout}\n{r.stderr}")
        m = re.search(r"JobID ([0-9a-f]{32})", r.stdout)
        return (m.group(1) if m else None), r

    run.sh("docker", "network", "create", run.net); containers = []
    try:
        s["image_digest"] = run.sh("docker", "image", "inspect", run.image, "--format", "{{index .RepoDigests 0}}").stdout.strip()
        s["jar_sha256"] = hashlib.sha256(rc.JAR.read_bytes()).hexdigest()
        jm, tm = run.start_cluster("1", 18081); containers += [jm, tm]
        job, r = submit(jm, a.sp_before)
        if not job: raise RuntimeError("P submission failed")
        run.wait("P running", lambda: run.all_running(18081, job) == "RUNNING", timeout=120)
        g = run.rest(18081, "GET", f"/jobs/{job}", save_as="P-job-after-start")
        # chain shape: the map vertex holds in-flight data. side shape: the chain whose tail stores the side edge's output data
        map_id = next(v["id"] for v in g["vertices"] if v["name"].startswith("map" if a.shape == "chain" else "Source"))
        s["P_vertices"] = [(v["name"], v["parallelism"]) for v in g["vertices"]]

        def with_inflight():
            h = run.rest(18081, "GET", f"/jobs/{job}/checkpoints")["latest"]["completed"]
            if not h: return None
            d = run.rest(18081, "GET", f"/jobs/{job}/checkpoints/details/{h['id']}")
            return h if (d["tasks"].get(map_id) or {}).get("persisted_data", 0) > 0 else None
        run.wait("checkpoint with in-flight data on map", with_inflight, timeout=120, every=0.5)
        run.rest(18081, "PATCH", f"/jobs/{job}?mode=cancel", save_as="P-cancel")
        run.wait("P canceled", lambda: run.state(18081, job) == "CANCELED")
        hist = run.rest(18081, "GET", f"/jobs/{job}/checkpoints", save_as="P-checkpoints-after-cancel")
        sel = hist["latest"]["completed"]
        det = run.rest(18081, "GET", f"/jobs/{job}/checkpoints/details/{sel['id']}", save_as="P-selected-details")
        s["selected"] = {"id": sel["id"], "path": sel["external_path"], "type": det["checkpoint_type"],
                         "map_persisted_data": (det["tasks"].get(map_id) or {}).get("persisted_data", 0),
                         "total_persisted_data": det["persisted_data"]}
        run.log(f"P canceled; selected checkpoint {s['selected']}")
        run.listing(run.data / "sink", "sink-before-restore")
        run.stop_cluster(jm, tm)

        jm2, tm2 = run.start_cluster("2", 18082); containers += [jm2, tm2]
        job_c, r = submit(jm2, a.sp_after, savepoint=sel["external_path"])
        s["C_submit_exit"] = r.returncode
        if not job_c:
            cause = re.findall(r"Caused by: (.+)", r.stdout + r.stderr)
            s["C_rejected_cause"] = cause[-1] if cause else (r.stdout + r.stderr)[-500:]
            run.log(f"C restore REJECTED: {s['C_rejected_cause']}")
        else:
            st = run.wait("C running or failed", lambda: run.all_running(18082, job_c), timeout=180)
            g = run.rest(18082, "GET", f"/jobs/{job_c}", save_as="C-job-after-start")
            s["C_vertices"] = [(v["name"], v["parallelism"]) for v in g["vertices"]]
            run.wait("C terminal", lambda: run.state(18082, job_c) in ("FINISHED", "FAILED", "CANCELED"), timeout=600)
            s["C_state"] = run.state(18082, job_c)
            if s["C_state"] != "FINISHED":
                ex = run.rest(18082, "GET", f"/jobs/{job_c}/exceptions", save_as="C-exceptions")
                try:
                    e0 = ex["exceptionHistory"]["entries"][0]
                    causes = re.findall(r"Caused by: (.+)", e0.get("stacktrace", ""))
                    s["C_failure_causes"] = causes or [e0.get("exceptionName")]
                except Exception as e:
                    s["C_failure_causes"] = [f"could not read exceptions: {e}"]
            time.sleep(2)
            run.listing(run.data / "sink", "sink-after-finish")
        run.stop_cluster(jm2, tm2)

        # Exactly-once check on committed output.
        vals = Counter()
        def check(d):
            vals = Counter()
            finished = [p for p in (run.data / d).rglob("part-*")]
            pending = [p for p in (run.data / d).rglob(".part-*")]
            for p in finished:
                vals.update(int(x) for x in p.read_text().split())
            missing = [i for i in range(a.n) if vals[i] == 0]
            dups = {k: c for k, c in vals.items() if c > 1}
            bad = [k for k in vals if not 0 <= k < a.n]
            return missing, dups, bad, {"unexpected_occurrences": sum(vals[k] for k in bad), "unexpected_values": sorted(bad)[:10],"finished_files": len(finished), "uncommitted_files": len(pending), "distinct": len(vals),
                       "missing": len(missing), "missing_sample": missing[:20],
                       "missing_ranges": ranges(missing)[:20], "duplicates": len(dups), "unexpected": len(bad)}
        missing, dups, bad, s["output"] = check("sink")
        if a.shape == "side":
            m2, d2, b2, s["output_side"] = check("sink-side")
            if job_c: run.listing(run.data / "sink-side", "sink-side-after-finish")
            missing, dups, bad = missing + m2, {**{("main", k): v for k, v in dups.items()}, **{("side", k): v for k, v in d2.items()}}, bad + b2
        pre = s["selected"]["map_persisted_data"] > 0 and "UNALIGNED" in str(s["selected"]["type"]).upper()
        if a.shape == "chain":
            chained = any(n.startswith("Source") and "map" in n for n, _ in s.get("C_vertices", []))
        else:  # "chained" here means: the topology changed as intended (main sink split off the source->map chain)
            chained = any(n.startswith("Source") and "map" in n and "sink" not in n for n, _ in s.get("C_vertices", []))
        if not pre: s["verdict"] = f"INCONCLUSIVE: selected checkpoint has no in-flight data on the {'map' if a.shape == 'chain' else 'source chain'} vertex"
        elif not job_c: s["verdict"] = "REJECTED: Flink refused the restore (no silent loss)"
        elif not chained and s["C_state"] == "FINISHED" and not (missing or dups or bad):
            s["verdict"] = "PASS (control, no chaining): every record committed exactly once"
        elif not chained: s["verdict"] = f"INCONCLUSIVE: C did not chain source and map: {s.get('C_vertices')}"
        elif s["C_state"] != "FINISHED" and a.shape == "side" and s.get("C_failure_causes"):
            # The restore was accepted and the job broke afterwards: a fail, not a missing precondition.
            s["verdict"] = (f"FAIL: restore accepted, then C {s['C_state']} ({s['C_failure_causes'][-1][:120]}); "
                            f"committed: UNEXPECTED_VALUES={sum(o.get('unexpected_occurrences', 0) for o in (s['output'], s.get('output_side', {})))}")
        elif s["C_state"] != "FINISHED": s["verdict"] = f"INCONCLUSIVE: C ended {s['C_state']}"
        elif missing or dups or bad: s["verdict"] = f"FAIL: DATA_LOSS={len(missing)} DUPLICATES={len(dups)} UNEXPECTED={len(bad)} with C FINISHED and no error"
        else: s["verdict"] = "PASS: every record committed exactly once"
        run.log(f"VERDICT {s['verdict']}")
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

def ranges(xs):
    out = []
    for x in xs:
        if out and x == out[-1][1] + 1: out[-1][1] = x
        else: out.append([x, x])
    return out

if __name__ == "__main__":
    print(json.dumps(main(), indent=2, default=str))
