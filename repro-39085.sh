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

FIX=patches/flink-39085/flink-39085-fix-v3-2.3.1.jar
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
  python3 -I harness/stale_write_check.py "$r" > /dev/null 2>&1 || true
  python3 -I harness/repro_summary.py "$r" "$1"
}

case "${1:-both}" in
  stock) run stock ;;
  fixed) run fixed ;;
  both)  run stock; run fixed ;;
  *) echo "usage: $0 [stock|fixed]"; exit 2 ;;
esac
