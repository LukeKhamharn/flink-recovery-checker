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
if m and not baseline:
    if m.get("restored_state_mismatches"): problems.append(f"restored-state mismatches: {m['restored_state_mismatches'][:3]}")
    if m.get("restored_state_checks") != m.get("keys_total") or not m.get("keys_total"): problems.append("restored-state not checked for every key")
    if not m.get("keys_moved"): problems.append("no key changed subtask: rescale not demonstrated")
    if m.get("C_subtasks") != list(range(p_after)): problems.append(f"C subtasks {m.get('C_subtasks')} != 0..{p_after-1}")
    if len(m.get("C_rocksdb_restore_ranges", [])) != p_after: problems.append("RocksDB restore ranges missing")
if cell == "ack":
    tm = "".join(open(f).read() for f in glob.glob(f"{run}/raw/logs/*tm-1.log"))
    jm = "".join(open(f).read() for f in glob.glob(f"{run}/raw/logs/*jm-1.log"))
    if "FAULT_DELAY_ACK_END checkpoint=3" not in tm: problems.append("fault not evidenced in TaskManager log")
    if not re.search(r"Checkpoint 3 of job \w+ expired", jm): problems.append("checkpoint 3 did not expire")
    if not s.get("healed_checkpoint"): problems.append("no healed checkpoint")
print(name, "graphs", graphs, "selected", s.get("B_checkpoint_id"), "moved", m.get("keys_moved"), "/", m.get("keys_total"),
      "nonzero", m.get("keys_with_nonzero_restored_state"), "| PASS" if not problems else "| FAIL: " + "; ".join(problems))
sys.exit(1 if problems else 0)
