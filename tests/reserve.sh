#!/bin/sh
# tests/reserve.sh: an instance rented for a job still queued is that job's - another queued job that fits waits for its
# own (221, requeued, took the 5090 rented for 237, and 237 rented another: two instances for nothing, 2026-12-14)
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
printf 'state_dir = "%s/st"\n[vast]\nenabled = true\nlabel_prefix = "cq-"\n' "$T" > "$T/c.toml"
PYTHONPATH=$R COORD_CONFIG=$T/c.toml python3 - <<'PY' || { echo "FAIL: reserve"; exit 1; }
import json, time
from coordinator import common, config, daemon
cfg = config.load(); c = common.db(cfg["state_dir"]); now = time.time()
daemon.write_runner = lambda cfg, j, h: 0
s = {"kind": "perf", "where": "vast", "vram": 30.0, "gpu": [], "ngpu": 1, "maxtime": 60, "cmd": ["true"]}
c.execute("INSERT INTO jobs(id, owner, kind, spec, state, created) VALUES(1,'me','perf',?,'queued',?)", (json.dumps(s), now - 60))
c.execute("INSERT INTO jobs(id, owner, kind, spec, state, created) VALUES(2,'me','perf',?,'queued',?)", (json.dumps(s), now))
c.execute("INSERT INTO hosts(name, kind, type, state, created, used, rate, info, builds) VALUES(?,?,?,?,?,?,?,?,?)",
          ("vast:q4", "vast", "RTX 5090", "idle", now, now, 0.5, json.dumps({"gpu": "RTX 5090", "num_gpus": 1, "gpu_ram": 32607, "for": "perf", "job": 2}), ""))
daemon.place(cfg, c)
st = {r[0]: (r[1], r[2]) for r in c.execute("SELECT id, state, host FROM jobs")}
assert st[2] == ("running", "vast:q4"), st
assert st[1][0] == "queued", st
print("PASS")
PY
