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
if d and baseline:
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
if cell == "ack":
    fc = "0" if s.get("first_restore") else "1"  # faulted job P: cluster 0 when there is an intermediate restore
    tm = "".join(open(f).read() for f in glob.glob(f"{run}/raw/logs/*tm-{fc}.log"))
    jm = "".join(open(f).read() for f in glob.glob(f"{run}/raw/logs/*jm-{fc}.log"))
    if "FAULT_DELAY_ACK_END checkpoint=3" not in tm: problems.append("fault not evidenced in TaskManager log")
    if not re.search(r"Checkpoint 3 of job \w+ expired", jm): problems.append("checkpoint 3 did not expire")
    if not s.get("healed_checkpoint"): problems.append("no healed checkpoint")
if os.environ.get("REQUIRE_UNALIGNED"):
    det = load("raw/rest/P-selected-details.json").get("response", {}) if not baseline else {}
    if not baseline:
        if not det.get("unaligned") and "UNALIGNED" not in str(det.get("checkpoint_type", "")).upper():
            problems.append(f"selected checkpoint not unaligned: type={det.get('checkpoint_type')} unaligned={det.get('unaligned')}")
        if not det.get("persisted_data", 0) > 0:
            problems.append(f"selected checkpoint has no in-flight channel state: persisted_data={det.get('persisted_data')}")
print(name, "graphs", graphs, "selected", s.get("B_checkpoint_id"), "moved", m.get("keys_moved"), "/", m.get("keys_total"),
      "nonzero", m.get("keys_with_nonzero_restored_state"), "| PASS" if not problems else "| FAIL: " + "; ".join(problems))
sys.exit(1 if problems else 0)
