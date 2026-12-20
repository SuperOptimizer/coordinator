#!/bin/sh
# tests/down.sh: --down Mb/s reaches vast's query (inet_down >=) and fits() (the advertised download, and the measured one when
# the rent timed it); --in GB charges each offer its download time, so the fast one wins when the data is big; speed() times a
# fetch on the instance (a fake instance: its ssh runs here, the URL a local file)
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
mkdir -p "$T/st/vast/t"; head -c 4194304 /dev/zero > "$T/big"
printf '#!/bin/sh\nexec sh -c "$1"\n' > "$T/st/vast/t/ssh"
printf 'state_dir = "%s/st"\n[vast]\nenabled = true\nlabel_prefix = "cq-"\nspeedtest_url = "file://%s/big"\nspeedtest_mb = 2\n' "$T" "$T" > "$T/c.toml"
PYTHONPATH=$R COORD_CONFIG=$T/c.toml python3 - <<'PY' || { echo "FAIL: down"; exit 1; }
import json
from coordinator import config, daemon, vast
cfg = config.load()
v = vast.Vast.__new__(vast.Vast); v.c = cfg["vast"]; v.dir = cfg["state_dir"] + "/vast"; seen = []
offers = [{"id": 1, "dph_total": 0.60, "min_bid": 0.60, "inet_down": 150, "machine_id": 1}, {"id": 2, "dph_total": 0.80, "min_bid": 0.80, "inet_down": 2000, "machine_id": 2}]
v.call = lambda m, p, q=None: (seen.append(q), {"offers": [dict(o) for o in offers]})[1]
v.boots = lambda: {}
o = v.search({"down_mbps": 500}); assert seen[-1]["inet_down"] == {"gte": 500.0}, seen[-1]
o = v.search({}); assert "inet_down" not in seen[-1] and o[0]["id"] == 1, [x["id"] for x in o]
o = v.search({"in_gb": 40}); assert o[0]["id"] == 2, [(x["id"], x["_score"]) for x in o]   # (40 GB at 150 Mb/s: ~36 min)
s = {"kind": "perf", "where": "vast", "gpu": [], "ngpu": 1, "maxtime": 600, "down_mbps": 500}
H = lambda **i: {"state": "idle", "kind": "vast", "info": json.dumps(dict({"gpu": "RTX 5060 Ti", "num_gpus": 1, "gpu_ram": 16311}, **i))}
assert daemon.fits(cfg, s, H(inet_down=900)), "900 Mb/s refused for --down 500"
assert not daemon.fits(cfg, s, H(inet_down=300)), "300 Mb/s taken for --down 500"
assert not daemon.fits(cfg, s, H(inet_down=3900, down_meas=176)), "advertised 3.9 Gb/s, measured 176 Mb/s, taken for --down 500"
assert daemon.fits(cfg, s, H(inet_down=3900, down_meas=400)), "measured 400 (over half of 500) refused"
assert daemon.fits(cfg, dict(s, down_mbps=None), H(inet_down=10)), "a job without --down refused a slow host"
m = v.speed("t"); assert m is not None and m > 0, m
print("PASS")
PY
