#!/bin/bash
# One-command reproduction of FLINK-39085 corrupting committed FileSink output, and of the fix.
#
#   ./repro-39085.sh            stock Flink 2.3.1, then Flink 2.3.1 + fix (about 8 minutes)
#   ./repro-39085.sh stock      stock only
#   ./repro-39085.sh fixed      fixed only
#
# Scenario (both runs): ZooKeeper HA with 2 JobManagers and 1 TaskManager; a FileSink job with the
# default row-format rolling policy and a restart strategy. Right after checkpoint 3, sum subtask 0
# blocks for 45 s in code that ignores interrupts. The active JobManager is SIGKILLed; the standby
# recovers the job while the TaskManager keeps running.
#
# Requirements: Docker (~8 GB memory), Python 3, JDK 17+, Maven. Runs go to runs/ (gitignored).
set -euo pipefail
cd "$(dirname "$0")"
which docker python3 mvn >/dev/null || { echo "needs docker, python3 and mvn on PATH"; exit 2; }
docker info >/dev/null 2>&1 || { echo "Docker is not running"; exit 2; }
[ -f harness/job/target/recovery-job-1.jar ] || (echo "building the test job..." && cd harness/job && mvn -q package)

# A sleeping laptop suspends the Docker VM and invalidates the timing (see harness/sleep_check.py).
KEEPAWAKE=(); command -v caffeinate >/dev/null && KEEPAWAKE=(caffeinate -i)

FIX=patches/flink-39085/flink-39085-fix-v2-2.3.1.jar
stamp=$(date +%Y%m%d-%H%M%S)

run() {  # $1 = stock|fixed
  local r=runs/$stamp-$1 extra=()
  [ "$1" = fixed ] && extra=(--patch "$FIX")
  mkdir -p runs
  echo
  echo "== $1 Flink 2.3.1 -> $r (about 4 minutes)"
  ${KEEPAWAKE[@]+"${KEEPAWAKE[@]}"} python3 -I harness/run_failover.py 2.3.1 "$r" --k 3 --subtask 0 --delay 45000 \
      --kind hang --kill-target jm --features defaultroll,restart ${extra[@]+"${extra[@]}"} > "$r.log" 2>&1 \
    || { echo "   harness error, see $r.log"; return; }
  python3 -I harness/output_check.py "$r" > /dev/null || true
  python3 -I - "$r" "$1" <<'EOF'
import glob, json, sys
r, kind = sys.argv[1], sys.argv[2]
s = json.load(open(f"{r}/raw/summary.json"))
o = json.load(open(f"{r}/raw/output-check.json"))
c = o["counts"]
logs = "".join(open(p, errors="replace").read() for p in glob.glob(f"{r}/raw/logs/*.log"))
rejected = logs.count("from a previous execution graph")
overlap = s.get("overlap", {}).get("replacement_initialized_before_old_copy_woke")
print(f"   old copy still running when its replacement started: {bool(overlap)}")
if kind == "fixed":
    print(f"   replacement deployments rejected by the fix: {rejected}")
if o["status"] == "pass":
    if kind == "stock" and overlap:
        print("   RESULT: committed output exact. The stale write landed on identical bytes this time,")
        print("           which happens when the replay order matches (1 of 7 runs). Run it again.")
    else:
        print("   RESULT: committed output exact (60,000 rows, no corrupt lines)")
else:
    print(f"   RESULT: committed output CORRUPTED: {c['corrupt_lines']} garbled line(s), "
          f"{c['missing']} missing row(s), {c['duplicates']} duplicate(s)")
    for x in o["corrupt_sample"][:2]:
        print(f"      {x['file']} line {x['line']}: {x['raw'][:90]}")
EOF
}

case "${1:-both}" in
  stock) run stock ;;
  fixed) run fixed ;;
  both)  run stock; run fixed ;;
  *) echo "usage: $0 [stock|fixed]"; exit 2 ;;
esac
