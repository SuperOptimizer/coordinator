#!/bin/sh
# tests/pcie.sh: --pcie GB/s (spec pcie_bw) and [vast.filters] pcie_bw_min reach vast's offer query as pcie_bw >= the higher
# of the two, none when both are 0; an idle instance with a slower link (or none recorded) is not a --pcie job's
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
printf 'state_dir = "%s/st"\n[vast]\nenabled = true\nlabel_prefix = "cq-"\n[vast.filters]\npcie_bw_min = 20\n' "$T" > "$T/c.toml"
PYTHONPATH=$R COORD_CONFIG=$T/c.toml python3 - <<'PY' || { echo "FAIL: pcie"; exit 1; }
import json
from coordinator import config, daemon, vast
cfg = config.load()
v = vast.Vast.__new__(vast.Vast); v.c = cfg["vast"]; seen = []
v.call = lambda m, p, q=None: (seen.append(q), {"offers": []})[1]
v.boots = lambda: {}
v.search({"gpu": ["RTX PRO 6000 WS"], "pcie_bw": 45}); assert seen[-1]["pcie_bw"] == {"gte": 45.0}, seen[-1]
v.search({"gpu": ["RTX PRO 6000 WS"]}); assert seen[-1]["pcie_bw"] == {"gte": 20.0}, seen[-1]
v.c = dict(v.c, filters=dict(v.c["filters"], pcie_bw_min=0)); v.search({}); assert "pcie_bw" not in seen[-1], seen[-1]
s = {"kind": "perf", "where": "vast", "gpu": [], "ngpu": 1, "maxtime": 600, "pcie_bw": 45}
H = lambda bw: {"state": "idle", "kind": "vast", "info": json.dumps({"gpu": "RTX 5060 Ti", "num_gpus": 1, "gpu_ram": 16311, **({"pcie_bw": bw} if bw is not None else {})})}
assert daemon.fits(cfg, s, H(53.1)), "a 53 GB/s host refused for --pcie 45"
assert not daemon.fits(cfg, s, H(26.0)), "a 26 GB/s host accepted for --pcie 45"
assert not daemon.fits(cfg, s, H(None)), "a host with no recorded link accepted for --pcie 45"
assert daemon.fits(cfg, dict(s, pcie_bw=None), H(None)), "a job without --pcie refused a host"
print("PASS")
PY
