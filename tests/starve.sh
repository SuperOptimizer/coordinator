#!/bin/sh
# tests/starve.sh: a full pool and a train job that must rent: a queued perf job does not take the free 5060 Ti (left to be
# released, so the slot rents for the train job); with the pool not full, it does (S2 pilot 1432, 2026-12-19)
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
printf 'state_dir = "%s/st"\n[vast]\nenabled = true\nlabel_prefix = "cq-"\nmax_instances = 2\n' "$T" > "$T/c.toml"
PYTHONPATH=$R COORD_CONFIG=$T/c.toml python3 - <<'PY' || { echo "FAIL: starve"; exit 1; }
import json, time
from coordinator import common, config, daemon
cfg = config.load(); c = common.db(cfg["state_dir"]); now = time.time()
daemon.write_runner = lambda cfg, j, h: 0
tr = {"kind": "train", "where": "vast", "vram": 30.0, "gpu": ["RTX 5090"], "ngpu": 1, "maxtime": 60, "cmd": ["true"]}
pf = {"kind": "perf", "where": "vast", "vram": 0, "gpu": [], "ngpu": 1, "maxtime": 60, "cmd": ["true"]}
c.execute("INSERT INTO jobs(id, owner, kind, spec, state, created) VALUES(1,'a','train',?,'queued',?)", (json.dumps(tr), now))
c.execute("INSERT INTO jobs(id, owner, kind, spec, state, created) VALUES(2,'b','perf',?,'queued',?)", (json.dumps(pf), now))
def host(n, st):
    c.execute("INSERT INTO hosts(name, kind, type, state, created, used, rate, info, builds) VALUES(?,?,?,?,?,?,?,?,?)",
              (n, "vast", "RTX 5060 Ti", st, now, now, 0.12, json.dumps({"gpu": "RTX 5060 Ti", "num_gpus": 1, "gpu_ram": 16311}), ""))
host("vast:q0", "busy"); host("vast:q1", "idle")
want = daemon.place(cfg, c)
st = {r[0]: r[1] for r in c.execute("SELECT id, state FROM jobs")}
assert st == {1: "queued", 2: "queued"}, st
assert [j["id"] for j, s in want][0] == 1, want   # (the train job first: the slot freed rents for it)
c.execute("DELETE FROM hosts WHERE name='vast:q0'")   # (the pool not full: the perf job takes the free instance)
daemon.place(cfg, c)
st = {r[0]: r[1] for r in c.execute("SELECT id, state FROM jobs")}
assert st == {1: "queued", 2: "running"}, st
# (a train job that no offer passed 3 times does not hold the free instance)
c.execute("UPDATE jobs SET state='queued', host=NULL WHERE id=2"); c.execute("UPDATE hosts SET state='idle', job=NULL WHERE name='vast:q1'")
host("vast:q0", "busy")
daemon.NOOFFER[("train", json.dumps(list(daemon.shape_of(cfg, tr))))] = 3
daemon.place(cfg, c)
st = {r[0]: r[1] for r in c.execute("SELECT id, state FROM jobs")}
assert st == {1: "queued", 2: "running"}, st
print("PASS")
PY
