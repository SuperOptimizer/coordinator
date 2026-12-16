#!/bin/sh
# tests/cancel.sh: cancel-then-reuse on an instance (a fake one: its ssh runs the command here). A cancelled job's processes
# there are killed and its secret removed; the next job on it kills any earlier job's leftovers before it starts; a job's
# cleanup does not remove another job's secret (cancelled 146 kept training on q5 and 159 found the GPU full and its
# secret deleted, 2026-12-13)
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'pkill -f "coordtest-sleep-$$" 2>/dev/null; rm -rf "$T"' EXIT
echo tok > "$T/tok"; chmod 600 "$T/tok"
cat > "$T/c.toml" <<EOF
state_dir = "$T/st"
[vast]
enabled = true
label_prefix = "cq-"
[secrets.t]
file = "$T/tok"
dest = "$T/inst/.hf_hdr"
format = "bearer-header"
EOF
mkdir -p "$T/inst" "$T/st/vast/t" "$T/root"
# (the instance: here, /root/ in the test's directory - ssh passes no COORD_JOB, so neither does this)
printf '#!/bin/sh\nc=$(printf "%%s" "$*" | sed "s#/root/#%s/root/#g")\nexec env -u COORD_JOB sh -c "$c"\n' "$T" > "$T/st/vast/t/ssh"
printf 'sleep 300\n' > "$T/coordtest-sleep-$$.sh"   # (a job's process, found by its name)
PYTHONPATH=$R COORD_CONFIG=$T/c.toml TAG="coordtest-sleep-$$" TD=$T python3 - <<'EOF' || { echo "FAIL: cancel"; exit 1; }
import json, os, signal, subprocess, time
from coordinator import common, config, daemon
cfg = config.load(); c = common.db(cfg["state_dir"]); T = os.environ["TD"]; tag = os.environ["TAG"]
daemon.preflight = lambda jd, R, gpu="": []   # (no GPU here: preflight.sh not run)
# (fresh(): its kill of the site's earlier jobs, scoped to this test's site token; not its GPU-memory wait - no GPU here)
daemon.fresh = lambda jd, R: [f"{R} {daemon.q(daemon.kill_jobs())} < /dev/null"]
h = {"name": "vast:t", "kind": "vast", "info": json.dumps({"gpu": "x"}), "type": "x"}
def job(i, cmd):
    s = {"kind": "perf", "where": "vast", "cmd": ["sh", "-c", cmd], "maxtime": 600, "secrets": ["t"], "env": {}, "vars": {}, "fetch": [], "files": {}}
    return {"id": i, "spec": json.dumps(s), "owner": "me"}
def procs(i):   # (processes carrying COORD_JOB=i)
    out = []
    for p in os.listdir("/proc"):
        if not p.isdigit(): continue
        try:
            if f"COORD_JOB={i}" in open(f"/proc/{p}/environ", "rb").read().decode(errors="replace").split("\0") and \
               tag in open(f"/proc/{p}/cmdline", "rb").read().decode(errors="replace"): out.append(int(p))   # (the job's own process, not its runner)
        except Exception: pass
    return out
def wait(f, t=15):
    for _ in range(int(t * 10)):
        if f(): return True
        time.sleep(0.1)
    return False
dest = f"{T}/inst/.hf_hdr"
# 1. job 1 runs; cancel = SIGTERM to its runner's session: its process there is killed, its secret gone
p1 = daemon.write_runner(cfg, job(1, f"sh {T}/{tag}.sh"), h)
assert wait(lambda: procs(1)), "job 1 never started: " + open(daemon.jobdir(cfg, 1) + "/log").read()[-800:] + "\n--- run.sh\n" + open(daemon.jobdir(cfg, 1) + "/run.sh").read()[:1500]
assert os.path.islink(dest) and os.readlink(dest) == dest + ".1", "no secret link: " + open(daemon.jobdir(cfg, 1) + "/log").read()[-600:] + str(os.listdir(T + "/inst"))
os.killpg(p1, signal.SIGTERM)
assert wait(lambda: not procs(1)), f"job 1's process survived the cancel: {procs(1)}"
assert wait(lambda: not os.path.lexists(dest) and not os.path.exists(dest + ".1")), "job 1's secret left behind"
# 2. a leftover of an earlier job (a runner killed hard: no trap) is killed before job 2 starts
lo = subprocess.Popen(["sh", f"{T}/{tag}.sh"], env=dict(os.environ, COORD_JOB="7", COORD_SITE=daemon.site_of(cfg)), start_new_session=True)
# (and another site's job - a live one, on the machine the fake instance is - is left alone)
other = subprocess.Popen(["sh", f"{T}/{tag}.sh"], env=dict(os.environ, COORD_JOB="8", COORD_SITE="0ther0site000"), start_new_session=True)
p2 = daemon.write_runner(cfg, job(2, f"sh {T}/{tag}.sh"), h)
assert wait(lambda: procs(2)), "job 2 never started"
assert lo.poll() is not None or not wait(lambda: lo.poll() is None, 0.5) or lo.wait(5) is not None, "the leftover survived job 2's start"
# 3. job 1's cleanup (run again, late) leaves job 2's secret
subprocess.run(["sh", "-c", f'rm -f {dest}.1; [ "$(readlink {dest})" = {dest}.1 ] && rm -f {dest}; true'])
assert os.readlink(dest) == dest + ".2" and os.path.exists(dest + ".2"), "job 2's secret removed by job 1's cleanup"
os.killpg(p2, signal.SIGTERM); assert wait(lambda: not procs(2)), "job 2 survived"
assert other.poll() is None, "another site's job was killed"; other.kill()
print("PASS")
EOF
