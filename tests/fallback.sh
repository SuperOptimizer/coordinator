#!/bin/sh
# tests/fallback.sh: a default-card job (-M 16, no -g) fits what the renter may rent for it - a 5060 Ti (16311 MiB counts as
# 16 GB) or a fallback card - and a job twice rented for and never served is held, its owner flagged (job 179, 2026-12-13)
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
printf 'state_dir = "%s/st"\n[vast]\nenabled = true\nlabel_prefix = "cq-"\ndefault_gpus = ["RTX 5060 Ti"]\nfallback_gpus = ["RTX PRO 4000"]\nidle_destroy = 180\n' "$T" > "$T/c.toml"
PYTHONPATH=$R COORD_CONFIG=$T/c.toml python3 - <<'PY' || { echo "FAIL: fallback"; exit 1; }
import json, os, time
from coordinator import common, config, daemon
cfg = config.load(); c = common.db(cfg["state_dir"]); now = time.time()
s = {"kind": "perf", "where": "vast", "vram": 16.0, "gpu": [], "ngpu": 1, "maxtime": 3600}
H = lambda g, mib: {"state": "idle", "kind": "vast", "info": json.dumps({"gpu": g, "num_gpus": 1, "gpu_ram": mib})}
assert daemon.fits(cfg, s, H("RTX 5060 Ti", 16311)), "a 16 GB 5060 Ti refused for -M 16"
assert daemon.fits(cfg, s, H("RTX PRO 4000", 24467)), "the fallback card refused"
assert not daemon.fits(cfg, s, H("RTX 5090", 32607)), "a card the renter would not rent for it accepted"
c.execute("INSERT INTO jobs(id, owner, kind, spec, state, created) VALUES(7,'me','perf',?,'queued',?)", (json.dumps(s), now))
for k in (1, 2):
    c.execute("INSERT INTO hosts(name, kind, type, state, created, used, rate, info, builds) VALUES(?,?,?,?,?,?,?,?,?)",
              (f"vast:q{k}", "vast", "RTX PRO 4000", "idle", now - 600, now - 400, 0.2, json.dumps({"gpu": "RTX PRO 4000", "num_gpus": 1, "job": 7}), ""))
    daemon.DESTROY.clear(); daemon.scale(cfg, c, [], None)
st = c.execute("SELECT state FROM jobs WHERE id=7").fetchone()[0]
assert st == "held", st
assert os.path.exists(os.path.join(cfg["state_dir"], "flags", "me", "7")), "owner not flagged"
print("PASS")
PY
