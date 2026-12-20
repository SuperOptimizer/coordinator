#!/bin/sh
# tests/ram.sh: a job's -R GB holds on both paths. A fresh rent asks offers of cpu_ram >= -R / [vast.filters] ram_cgroup_frac
# (and the site's ram_gb at least); an idle instance is reused only with that much recorded RAM - job 1375's -R 192 ran on a
# 123 GB instance rented for a job without -R - and one with none recorded only by jobs within ram_gb
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
printf 'state_dir = "%s/st"\n[vast]\nenabled = true\nlabel_prefix = "cq-"\n[vast.filters]\nram_gb = 30\nram_cgroup_frac = 0.95\n' "$T" > "$T/c.toml"
PYTHONPATH=$R COORD_CONFIG=$T/c.toml python3 - <<'PY' || { echo "FAIL: ram"; exit 1; }
import json
from coordinator import config, daemon, vast
cfg = config.load()
v = vast.Vast.__new__(vast.Vast); v.c = cfg["vast"]; seen = []
v.call = lambda m, p, q=None: (seen.append(q), {"offers": []})[1]
v.boots = lambda: {}
v.search({"gpu": ["RTX PRO 6000 WS"], "ram": 192}); g = seen[-1]["cpu_ram"]["gte"]
assert abs(g - 192 / 0.95 * 1024) < 1, g
v.search({"gpu": ["RTX PRO 6000 WS"]}); assert seen[-1]["cpu_ram"] == {"gte": 30 * 1024}, seen[-1]["cpu_ram"]
s = {"kind": "perf", "where": "vast", "gpu": ["RTX PRO 6000 WS"], "ngpu": 1, "maxtime": 600, "ram": 192}
H = lambda gb: {"state": "idle", "kind": "vast", "info": json.dumps(dict({"gpu": "RTX PRO 6000 WS", "num_gpus": 1, "gpu_ram": 97887}, **({"cpu_ram": gb * 1024} if gb is not None else {})))}
assert not daemon.fits(cfg, s, H(123)), "job 1375: -R 192 placed on a 123 GB instance"
assert not daemon.fits(cfg, s, H(200)), "-R 192 placed on 200 GB (a 190 GB container)"
assert daemon.fits(cfg, s, H(249)), "-R 192 refused 249 GB"
assert not daemon.fits(cfg, s, H(None)), "-R 192 placed on an instance with no RAM recorded"
assert daemon.fits(cfg, dict(s, ram=None), H(None)), "a job without -R refused an instance with no RAM recorded"
assert daemon.fits(cfg, dict(s, ram=24), H(None)), "-R 24 (within ram_gb) refused an instance with no RAM recorded"
print("PASS")
PY
