#!/bin/sh
# tests/staleexit.sh: a requeued job's earlier runner, TERMed after its host was lost, writes no exit file over the next
# attempt's: its trap wrote "0" after the requeue, and the next attempt was taken as done rc=0 five seconds after it was
# placed, its result lost (job 599, 2026-12-15). A fake instance: its ssh runs the command here.
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'pkill -f "coordtest-stale-$$" 2>/dev/null; rm -rf "$T"' EXIT
cat > "$T/c.toml" <<EOF
state_dir = "$T/st"
[vast]
enabled = true
label_prefix = "cq-"
EOF
mkdir -p "$T/st/vast/t" "$T/st/vast/t2" "$T/root"
printf '#!/bin/sh\nc=$(printf "%%s" "$*" | sed "s#/root/#%s/root/#g")\nexec env -u COORD_JOB sh -c "$c"\n' "$T" > "$T/st/vast/t/ssh"
cp "$T/st/vast/t/ssh" "$T/st/vast/t2/ssh"
printf 'sleep 300\n' > "$T/coordtest-stale-$$.sh"
PYTHONPATH=$R COORD_CONFIG=$T/c.toml TAG="coordtest-stale-$$" TD=$T python3 - <<'EOF' || { echo "FAIL: staleexit"; exit 1; }
import json, os, signal, time
from coordinator import common, config, daemon
cfg = config.load(); c = common.db(cfg["state_dir"]); T = os.environ["TD"]; tag = os.environ["TAG"]
daemon.preflight = lambda jd, R, gpu="": []; daemon.fresh = lambda jd, R: []   # (no GPU here: neither run)
h = {"name": "vast:t", "kind": "vast", "info": json.dumps({"gpu": "x"}), "type": "x"}
h2 = dict(h, name="vast:t2")   # (the next attempt on another instance)
s = {"kind": "perf", "where": "vast", "cmd": ["sh", "-c", f"sh {T}/{tag}.sh"], "maxtime": 600, "secrets": [], "env": {}, "vars": {}, "fetch": [], "files": {}}
j = {"id": 1, "spec": json.dumps(s), "owner": "me"}
jd = daemon.jobdir(cfg, 1); ef = jd + "/exit"
def wait(f, t=15):
    for _ in range(int(t * 10)):
        if f(): return True
        time.sleep(0.1)
    return False
def running(): return "ph run" in open(jd + "/run.sh").read() and os.path.exists(jd + "/phases") and "run " in open(jd + "/phases").read()
# attempt 1 runs; the job is requeued and attempt 2 placed (a new runner, the owner now) before attempt 1's runner is TERMed
p1 = daemon.write_runner(cfg, j, h); assert wait(running), "attempt 1 never ran: " + open(jd + "/log").read()[-600:]
p2 = daemon.write_runner(cfg, j, h2); assert wait(lambda: os.path.exists(jd + "/owner") and open(jd + "/owner").read().strip() == str(p2)), "attempt 2 is not the owner"
os.remove(T + "/st/vast/t/ssh")   # (attempt 1's host is gone: its cleanup reaches nothing)
os.killpg(p1, signal.SIGTERM); time.sleep(3)
assert not os.path.exists(ef), "attempt 1's runner wrote the exit file over attempt 2: " + open(ef).read()
# attempt 2, the owner, still writes its own exit when it ends
os.killpg(p2, signal.SIGTERM)
assert wait(lambda: os.path.exists(ef)), "attempt 2 wrote no exit file"
# and a stale exit file is gone when an attempt is placed
open(ef, "w").write("0 1 2\n"); p3 = daemon.write_runner(cfg, j, h2)
assert not os.path.exists(ef) or open(ef).read() != "0 1 2\n", "a stale exit file survived the placement"
os.killpg(p3, signal.SIGTERM); wait(lambda: os.path.exists(ef))
print("PASS")
EOF
