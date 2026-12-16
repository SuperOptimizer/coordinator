#!/bin/sh
# tests/resume.sh: a --resume job whose instance is lost is requeued with its spec (env, GPUs, CMD) whatever its tries; a
# plain one fails after 2; -t 0 and --resume count as long (on-demand only)
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
printf 'state_dir = "%s/st"\n[vast]\nenabled = true\nlabel_prefix = "cq-"\n' "$T" > "$T/c.toml"
PYTHONPATH=$R COORD_CONFIG=$T/c.toml python3 - <<'EOF' || { echo "FAIL: resume"; exit 1; }
import json, time
from coordinator import common, config, daemon
cfg = config.load(); c = common.db(cfg["state_dir"]); now = time.time()
spec = {"kind": "train", "where": "vast", "cmd": ["sh", "tools/m3.sh"], "env": {"M3_G": "16"}, "gpu": ["RTX 5090"], "ngpu": 4, "maxtime": 0}
for jid, host, res in ((1, "vast:a", True), (2, "vast:b", False)):
    c.execute("INSERT INTO hosts(name, kind, type, state, created, used, rate, info, builds, job) VALUES(?,?,?,?,?,?,?,?,?,?)",
              (host, "vast", "RTX 5090", "busy", now, now, 1.0, json.dumps({"gpu": "RTX 5090", "num_gpus": 4}), "", jid))
    c.execute("INSERT INTO jobs(id, owner, kind, spec, state, host, created, started, tries, pid) VALUES(?,?,?,?,?,?,?,?,?,?)",
              (jid, "me", "train", json.dumps(dict(spec, resume=res)), "running", host, now, now, 5, 999999))
daemon.reap(cfg, c, {})   # (vast lists neither: both instances gone)
st = {r["id"]: (r["state"], json.loads(r["spec"])) for r in c.execute("SELECT * FROM jobs")}
assert st[1][0] == "queued", st[1][0]
assert st[1][1]["env"] == {"M3_G": "16"} and st[1][1]["gpu"] == ["RTX 5090"] and st[1][1]["ngpu"] == 4 and st[1][1]["cmd"] == spec["cmd"], st[1][1]
assert st[2][0] == "failed", st[2][0]
assert daemon.longjob(cfg, {"maxtime": 0}) and daemon.longjob(cfg, {"maxtime": 600, "resume": True}) and not daemon.longjob(cfg, {"maxtime": 600})
print("PASS")
EOF
