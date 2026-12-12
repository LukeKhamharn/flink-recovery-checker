"""Gate one rescale run. Exit 0 only if every check passes; otherwise print why and exit 1."""
import glob, json, os, re, sys
run, cell, oracle_exit, p_after = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
baseline = cell == "baseline"
name = os.path.basename(run); problems = []
def load(p):
    try: return json.load(open(os.path.join(run, p)))
    except Exception as e: problems.append(f"missing or unreadable {p}: {e}"); return {}
s, d = load("raw/summary.json"), load("oracle-report.json")
m = {} if sys.argv[2] == "baseline" else load("raw/moved-state.json")
if s.get("verdict"): problems.append(f"harness verdict: {s['verdict']}")
if oracle_exit != 0: problems.append(f"oracle exit {oracle_exit}")
def check_graph(fname, p_sum):
    g = load(f"raw/rest/{fname}")
    vs = {v["name"]: v["parallelism"] for v in g.get("response", {}).get("vertices", [])}
    src = [p for n, p in vs.items() if n.startswith("Source")]; sm = [p for n, p in vs.items() if n.startswith("sum")]
    if src != [2]: problems.append(f"{fname}: source/throttle parallelism {src}, expected [2]")
    if sm != [p_sum]: problems.append(f"{fname}: sum parallelism {sm}, expected [{p_sum}]")
    return vs
graphs = {}
if baseline:
    graphs["P"] = check_graph("P-job-after-start.json", p_after)
else:  # restore runs: both job graphs are mandatory; load() records a problem if either is missing
    graphs["P"] = check_graph("P-job-after-start.json", int(sys.argv[5]) if len(sys.argv) > 5 else 2)
    graphs["C"] = check_graph("C-job-after-start.json", p_after)
if d and (baseline or s.get("failover")):  # failover: oracle --no-restore (same job ID), restore checked below
    if d.get("startup", {}).get("status") != "pass": problems.append(f"startup {d.get('startup')}")
    o = d.get("output", {})
    if o.get("status") != "pass" or any(o.get("diff", {}).values()): problems.append(f"output {o.get('status')} {o.get('reason','')}")
elif d:
    if d.get("restore", {}).get("status") != "pass": problems.append(f"restore {d.get('restore')}")
    o = d.get("output", {})
    if o.get("status") != "pass" or any(o.get("diff", {}).values()): problems.append(f"output {o.get('status')} {o.get('reason','')}")
p_before = int(sys.argv[5]) if len(sys.argv) > 5 else 2
REQUIRED = ("keys_total", "keys_moved", "restored_state_checks", "restored_state_mismatches", "C_subtasks", "C_rocksdb_restore_ranges")
if not baseline and any(k not in m for k in REQUIRED):
    problems.append(f"state report incomplete: missing {[k for k in REQUIRED if k not in m]}")
if m and not baseline:
    if m.get("restored_state_mismatches"): problems.append(f"restored-state mismatches: {m['restored_state_mismatches'][:3]}")
    if m.get("restored_state_checks") != m.get("keys_total") or not m.get("keys_total"): problems.append("restored-state not checked for every key")
    if p_before != p_after and not m.get("keys_moved"): problems.append("no key changed subtask: rescale not demonstrated")
    if p_before == p_after and m.get("keys_moved"): problems.append(f"{m.get('keys_moved')} keys changed subtask at unchanged parallelism")
    if m.get("C_subtasks") != list(range(p_after)): problems.append(f"C subtasks {m.get('C_subtasks')} != 0..{p_after-1}")
    if len(m.get("C_rocksdb_restore_ranges", [])) != p_after: problems.append("RocksDB restore ranges missing")
if s.get("failover"):
    # Restore check the oracle cannot make for a same-ID recovery: the standby must restore exactly
    # the latest checkpoint the dead leader completed, and every task must have run on the spare TM.
    jm1 = "".join(open(f).read() for f in glob.glob(f"{run}/raw/logs/*jm-1.log"))
    jm2 = "".join(open(f).read() for f in glob.glob(f"{run}/raw/logs/*jm-2.log"))
    tm2 = "".join(open(f).read() for f in glob.glob(f"{run}/raw/logs/*tm-2.log"))
    job = s.get("job_b")
    done = [int(x) for x in re.findall(rf"Completed checkpoint (\d+) for job {job}", jm1)]
    rm = re.search(rf"Restoring job {job} from Checkpoint (\d+) .* located at (\S+?)\.?$", jm2, re.M)
    if not done: problems.append("failover: no completed checkpoint on the dead leader")
    elif not rm: problems.append("failover: standby log shows no checkpoint restore")
    elif int(rm.group(1)) != max(done): problems.append(f"failover: standby restored {rm.group(1)}, latest completed was {max(done)}")
    if "Trying to recover job with job id " + str(job) not in jm2: problems.append("failover: standby did not recover the job")
    if tm2.count("switched from INITIALIZING to RUNNING") < 2: problems.append("failover: tasks not re-run on spare TaskManager")
kill = s.get("kill")
if kill:
    # The crash must be real: every killed container exited by SIGKILL (137), and the selected
    # checkpoint must predate the in-flight one (ack) or be K itself (busy).
    for c in kill["containers"]:
        try: st = json.load(open(f"{run}/raw/containers/{c}.final-state.json"))
        except Exception: st = {}
        if st.get("ExitCode") != 137: problems.append(f"{c} exit {st.get('ExitCode')}, not SIGKILL (137)")
    want = s["fault"]["k"]
    if cell == "ack" and not s.get("B_checkpoint_id", 99) < want: problems.append(f"selected {s.get('B_checkpoint_id')} not < in-flight {want}")
    if cell == "busy" and s.get("B_checkpoint_id") != want: problems.append(f"selected {s.get('B_checkpoint_id')} != K={want}")
    if cell == "busy":
        try: sk = json.load(open(f"{run}/raw/skip-check.json"))
        except Exception: sk = {}
        if not sk.get("skip_established"): problems.append("busy: commit skip not established on the filesystem (INVALID attempt)")
    tmf = "".join(open(f).read() for f in glob.glob(f"{run}/raw/logs/*tm-{'0' if s.get('first_restore') else '1'}.log"))
    marker = f"FAULT_DELAY_ACK_BEGIN checkpoint={want}" if cell == "ack" else f"FAULT_BUSY_BEGIN after_checkpoint={want}"
    if cell in ("ack", "busy") and marker not in tmf: problems.append(f"fault marker '{marker}' missing")
elif cell == "ack":
    fc = "0" if s.get("first_restore") else "1"  # faulted job P: cluster 0 when there is an intermediate restore
    tm = "".join(open(f).read() for f in glob.glob(f"{run}/raw/logs/*tm-{fc}.log"))
    jm = "".join(open(f).read() for f in glob.glob(f"{run}/raw/logs/*jm-{fc}.log"))
    if "FAULT_DELAY_ACK_END checkpoint=3" not in tm: problems.append("fault not evidenced in TaskManager log")
    if not re.search(r"Checkpoint 3 of job \w+ expired", jm): problems.append("checkpoint 3 did not expire")
    if not s.get("healed_checkpoint"): problems.append("no healed checkpoint")
if os.environ.get("RELAY_EXPECT"):  # "3:2" = relay unchained at 3 in P, chained into sum at 2 in C (FLINK-41456 shape)
    rb, ra = map(int, os.environ["RELAY_EXPECT"].split(":"))
    gp, gc = graphs.get("P") or {}, graphs.get("C") or {}
    if not any(n.startswith("relay") and p == rb for n, p in gp.items()):
        problems.append(f"P: no separate relay vertex at parallelism {rb} (no network exchange sum->relay): {list(gp)}")
    if not any(n.startswith("sum") and "-> relay" in n and p == ra for n, p in gc.items()):
        problems.append(f"C: relay not chained into the sum vertex at parallelism {ra}: {list(gc)}")
    # The in-flight data at stake must exist ON the sum->relay exchange: relay vertex persisted_data > 0.
    pg = load("raw/rest/P-job-after-start.json").get("response", {}).get("vertices", [])
    rid = next((v["id"] for v in pg if v["name"].startswith("relay")), None)
    det = load("raw/rest/P-selected-details.json").get("response", {})
    rpd = (det.get("tasks", {}).get(rid) or {}).get("persisted_data", 0) if rid else 0
    if not rpd > 0: problems.append(f"P selected checkpoint: no in-flight data on the relay vertex (persisted_data={rpd})")
    print(f"relay vertex persisted_data in selected checkpoint: {rpd} bytes")
if os.environ.get("REQUIRE_UNALIGNED"):
    if (s.get("kill") or {}).get("target") == "all":
        cs = s.get("P_selected_channel_state") or {}
        if not cs.get("bytes", 0) > 0: problems.append(f"selected _metadata has no channel state: {cs}")
    det = load("raw/rest/P-selected-details.json").get("response", {}) if not baseline and not (s.get("kill") or {}).get("target") == "all" else {}
    if det:
        if not det.get("unaligned") and "UNALIGNED" not in str(det.get("checkpoint_type", "")).upper():
            problems.append(f"selected checkpoint not unaligned: type={det.get('checkpoint_type')} unaligned={det.get('unaligned')}")
        if not det.get("persisted_data", 0) > 0:
            problems.append(f"selected checkpoint has no in-flight channel state: persisted_data={det.get('persisted_data')}")
print(name, "graphs", graphs, "selected", s.get("B_checkpoint_id"), "moved", m.get("keys_moved"), "/", m.get("keys_total"),
      "nonzero", m.get("keys_with_nonzero_restored_state"), "| PASS" if not problems else "| FAIL: " + "; ".join(problems))
sys.exit(1 if problems else 0)
