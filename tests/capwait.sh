#!/bin/sh
# tests/capwait.sh: a renter that ended without an instance - a spend cap ("waiting: KIND cap ..."; tried again only when an
# instance of its kind is released) or another reason ("rental failed: REASON"; 2 min backoff) - in scale()
set -u
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
printf 'state_dir = "%s/st"\n[vast]\nenabled = true\nlabel_prefix = "cq-"\n' "$T" > "$T/c.toml"
PYTHONPATH=$R COORD_CONFIG=$T/c.toml python3 - <<'EOF' || { echo "FAIL: capwait"; exit 1; }
import json, os, time
from coordinator import common, config, daemon
cfg = config.load(); c = common.db(cfg["state_dir"]); now = time.time()
os.makedirs(os.path.join(cfg["state_dir"], "rent"), exist_ok=True)
want = [["RTX 5090"], 4, 30.0, [], False]
def renter(n, line):
    open(os.path.join(cfg["state_dir"], "rent", n + ".log"), "w").write(line + "\n")
    c.execute("INSERT INTO hosts(name, kind, type, state, created, pid, info) VALUES(?,?,?,?,?,?,?)",
              ("vast:" + n, "vast", "RTX 5090", "renting", now, 999999, json.dumps({"want": want, "for": "perf"})))
c.execute("INSERT INTO hosts(name, kind, type, state, created, used, rate, info, builds) VALUES(?,?,?,?,?,?,?,?,?)",
          ("vast:q9", "vast", "RTX 5090", "busy", now, now, 2.5, json.dumps({"gpu": "RTX 5090", "num_gpus": 4, "for": "perf"}), ""))
renter("q1", "coord: rent q1: spend: perf +$2.936/h passes its cap $4.00, the total $6.00, the credit, or the setup budget")
renter("q2", "coord: rent q2: vast: no offer passes the filters")
daemon.CAPWAIT.clear(); daemon.BACKOFF.clear(); daemon.DESTROY.clear()
daemon.scale(cfg, c, [], None)
ev = [r["msg"] for r in c.execute("SELECT msg FROM events ORDER BY rowid")]
assert any(m.startswith("waiting: perf cap ($2.50 of $4.00/h used, needs +$2.94/h)") for m in ev), ev
assert any(m == "rental failed: vast: no offer passes the filters" for m in ev), ev
bk = ("perf", json.dumps(want))
assert daemon.CAPWAIT.get(bk) == 1 and bk in daemon.BACKOFF, (daemon.CAPWAIT, daemon.BACKOFF)
print("PASS")
EOF
