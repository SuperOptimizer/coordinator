#!/bin/sh
# tests/disk.sh: after a job on an instance, what it made at the top of /root is removed (not the checkout dir w, the mcc or
# the kernel cache, nor what was there before it; all kept with --keep-files), its free disk recorded on the host by finish(),
# and fits() reuses an instance only with room for the job (a fake instance: its ssh runs here, /root in the test's directory)
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
mkdir -p "$T/root/old" "$T/st/vast/t"
printf '#!/bin/sh\nc=$(printf "%%s" "$*" | sed "s#/root/#%s/root/#g")\nexec env -u COORD_JOB sh -c "$c"\n' "$T" > "$T/st/vast/t/ssh"
printf 'state_dir = "%s/st"\n[vast]\nenabled = true\nlabel_prefix = "cq-"\ndisk_gb = 40\n' "$T" > "$T/c.toml"
PYTHONPATH=$R COORD_CONFIG=$T/c.toml TD=$T python3 - <<'PY' || { echo "FAIL: disk"; exit 1; }
import json, os, time
from coordinator import common, config, daemon
cfg = config.load(); T = os.environ["TD"]; c = common.db(cfg["state_dir"]); now = time.time()
daemon.preflight = lambda jd, R, gpu="": []; daemon.fresh = lambda jd, R: []
c.execute("INSERT INTO hosts(name, kind, type, state, created, used, rate, info, builds) VALUES(?,?,?,?,?,?,?,?,?)",
          ("vast:t", "vast", "x", "busy", now, now, 0.1, json.dumps({"gpu": "RTX 5060 Ti", "num_gpus": 1}), ""))
def run(i, **kw):
    s = dict({"kind": "perf", "where": "vast", "cmd": ["sh", "-c", f"mkdir -p /root/junk{i}/d /root/cache && echo x > /root/junk{i}/d/f && echo y > /root/.dot{i} && echo c > /root/cache/k{i}"],
              "maxtime": 60, "secrets": [], "env": {}, "fetch": [], "files": {}}, **kw)
    j = {"id": i, "spec": json.dumps(s), "owner": "me", "host": "vast:t"}
    c.execute("INSERT INTO jobs(id, owner, kind, spec, state, created, host) VALUES(?,?,?,?,?,?,?)", (i, "me", "perf", json.dumps(s), "running", now, "vast:t"))
    h = c.execute("SELECT * FROM hosts WHERE name='vast:t'").fetchone()
    daemon.write_runner(cfg, j, h)
    jd = daemon.jobdir(cfg, i)
    for _ in range(300):
        if os.path.exists(jd + "/exit"): break
        time.sleep(0.1)
    log = open(jd + "/log").read()
    daemon.finish(cfg, c, c.execute("SELECT * FROM jobs WHERE id=?", (i,)).fetchone(), 0, now, now + 5)
    return jd, log
jd, log = run(1)
ls = sorted(os.listdir(T + "/root"))
assert "junk1" not in ls and ".dot1" not in ls, (ls, log)
assert "old" in ls and "cache" in ls and os.path.exists(T + "/root/cache/k1"), (ls, log)
assert not [x for x in ls if x.startswith(".coord-pre")], ls
assert int(open(jd + "/diskfree").read()) > 0, log
info = json.loads(c.execute("SELECT info FROM hosts WHERE name='vast:t'").fetchone()[0])
assert info.get("disk_free_gb", 0) > 0, info
jd, log = run(2, keepfiles=True)
ls = sorted(os.listdir(T + "/root")); assert "junk2" in ls and ".dot2" in ls, (ls, log)
jd, log = run(3, keepwarm=5)
ls = sorted(os.listdir(T + "/root")); assert "junk3" in ls, (ls, log)
s = {"kind": "perf", "where": "vast", "gpu": [], "ngpu": 1, "maxtime": 600}
H = lambda free: {"state": "idle", "kind": "vast", "info": json.dumps(dict({"gpu": "RTX 5060 Ti", "num_gpus": 1, "gpu_ram": 16311, "disk": 100}, **({"disk_free_gb": free} if free is not None else {})))}
assert not daemon.fits(cfg, s, H(0.4)), "a full instance reused"
assert daemon.fits(cfg, s, H(25.0)), "25 GB free refused for a default (40 GB) job"
assert not daemon.fits(cfg, dict(s, disk=100), H(25.0)), "25 GB free taken for --disk 100"
assert daemon.fits(cfg, dict(s, disk=100), H(60.0)), "60 GB free refused for --disk 100"
assert daemon.fits(cfg, s, H(None)), "an instance with no record refused"
print("PASS")
PY
