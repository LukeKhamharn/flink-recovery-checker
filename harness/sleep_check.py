"""List archived runs whose wall-clock span overlaps a macOS sleep (pmset log).
A sleep pauses the Docker VM: timeouts, heartbeats and fault timing in such a run are not meaningful."""
import datetime as dt, glob, json, os, re, subprocess, sys

log = subprocess.run(["pmset", "-g", "log"], capture_output=True, text=True).stdout
sleeps = []
for l in log.splitlines():
    m = re.match(r"(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d) [+-]\d{4} Sleep\s.*?(\d+) secs\s*$", l)
    if m:
        a = dt.datetime.fromisoformat(m.group(1)); sleeps.append((a, a + dt.timedelta(seconds=int(m.group(2)))))
min_s = int(sys.argv[1]) if len(sys.argv) > 1 else 10
sleeps = [s for s in sleeps if (s[1] - s[0]).total_seconds() >= min_s]
print(f"{len(sleeps)} sleeps >= {min_s}s in pmset log, earliest {min(s[0] for s in sleeps) if sleeps else '-'}")
hits = 0
for run in sorted(glob.glob("evidence/**/raw/summary.json", recursive=True)):
    run = run[: -len("/raw/summary.json")]
    # run span = first..last timestamped line over all container logs (UTC), shown in local time.
    # (File mtimes are not used: re-bundling/re-gating rewrote files long after the run.)
    ts = []
    for p in glob.glob(f"{run}/raw/logs/*.log"):
        with open(p, errors="replace") as f:
            for line in f:
                m = re.match(r"(\d{4}-\d\d-\d\d[ T]\d\d:\d\d:\d\d)", line)
                if m: ts.append(m.group(1).replace("T", " "))
    if not ts:
        print(f"{run}: no timestamped container log lines, skipped"); continue
    conv = lambda x: dt.datetime.fromisoformat(x).replace(tzinfo=dt.timezone.utc).astimezone().replace(tzinfo=None)
    t0, t1 = conv(min(ts)), conv(max(ts))
    for a, b in sleeps:
        if t0 < b and t1 > a:
            hits += 1
            print(f"{run}: run {t0:%m-%d %H:%M:%S}..{t1:%H:%M:%S} overlaps sleep {a:%m-%d %H:%M:%S}..{b:%H:%M:%S} ({(b-a).seconds}s)")
print(hits, "affected")
