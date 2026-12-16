#!/bin/sh
# tests/keep.sh: an idle instance past the idle limit is destroyed, unless its last job asked --keep-warm or a queued job
# that fits it waits on its dependencies (daemon.keep; scale's destroys are queued in DESTROY, no vast call made)
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
cat > "$T/c.toml" <<EOF
state_dir = "$T/st"
[vast]
enabled = true
idle_destroy = 180
label_prefix = "cq-"
EOF
PYTHONPATH=$R COORD_CONFIG=$T/c.toml python3 - <<'EOF' || { echo "FAIL: keep"; exit 1; }
import json, time
from coordinator import common, config, daemon
cfg = config.load(); c = common.db(cfg["state_dir"]); now = time.time()
def host(n, used, **info):
    c.execute("INSERT INTO hosts(name, kind, type, state, created, used, rate, info, builds) VALUES(?,?,?,?,?,?,?,?,?)",
              (n, "vast", "RTX 5060 Ti", "idle", now - 3600, used, 0.1, json.dumps(dict({"gpu": "RTX 5060 Ti", "num_gpus": 1}, **info)), ""))
host("vast:a", now - 240)                          # idle 4 min: destroyed
host("vast:b", now - 60, gpu="RTX 5080")         # idle 1 min: kept (under the limit; job 2 does not fit it)
host("vast:c", now - 240, keep_until=now + 120)    # idle 4 min, keep-warm 2 more min: kept
host("vast:d", now - 200)                          # idle 3+ min, the freshest a queued job that fits waits on job 1: kept
spec = {"kind": "perf", "where": "vast", "cmd": ["true"], "after": [1], "gpu": ["RTX 5060 Ti"]}
c.execute("INSERT INTO jobs(id, owner, kind, spec, state, created) VALUES(2,'me','perf',?,'queued',?)", (json.dumps(spec), now))
c.execute("INSERT INTO jobs(id, owner, kind, spec, state, created) VALUES(1,'me','perf',?,'running',?)", (json.dumps({"kind": "perf", "where": "vast", "cmd": ["true"]}), now))
# (job 2 holds one instance: d, the freshest that fits and is not already kept - a fits it too, and goes)
daemon.DESTROY.clear(); daemon.scale(cfg, c, [], None)
gone = sorted(daemon.DESTROY); left = sorted(r["name"] for r in c.execute("SELECT name FROM hosts"))
assert gone == ["a"], (gone, left)
# (job 2's dependency done and it placed elsewhere: d goes once past the limit; c once its window ends)
c.execute("UPDATE jobs SET state='done' WHERE id IN (1, 2)")
c.execute("UPDATE hosts SET info=json_set(info, '$.keep_until', ?) WHERE name='vast:c'", (now - 1,))
daemon.DESTROY.clear(); daemon.scale(cfg, c, [], None)
assert sorted(daemon.DESTROY) == ["c", "d"], daemon.DESTROY
# (finish with keepwarm sets the window)
host("vast:e", now)
c.execute("UPDATE hosts SET state='busy', job=3 WHERE name='vast:e'")
c.execute("INSERT INTO jobs(id, owner, kind, spec, state, host, created, started) VALUES(3,'me','perf',?,'running','vast:e',?,?)",
          (json.dumps({"kind": "perf", "where": "vast", "cmd": ["true"], "keepwarm": 5}), now, now))
j = c.execute("SELECT * FROM jobs WHERE id=3").fetchone()
daemon.finish(cfg, c, j, 0, now, now + 10)
hi = json.loads(c.execute("SELECT info FROM hosts WHERE name='vast:e'").fetchone()["info"])
assert abs(hi["keep_until"] - (time.time() + 300)) < 5 and hi["keep_owner"] == "me", hi
print("PASS")
EOF
