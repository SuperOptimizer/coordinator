#!/bin/sh
# tests/capfall.sh: a spend-cap refusal of the best-scored offer tries the next one (job 1406, 2026-12-19: a $2.52/h offer
# over the train cap raised, and $1.40 offers under it went untried); all refused: the cap's message
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
mkdir -p "$T/k"; : > "$T/k/id.pub"
printf 'state_dir = "%s/st"\n[vast]\nenabled = true\nlabel_prefix = "cq-"\nssh_key = "%s/k/id"\n' "$T" "$T" > "$T/c.toml"
PYTHONPATH=$R COORD_CONFIG=$T/c.toml python3 - <<'EOF' || { echo "FAIL: capfall"; exit 1; }
from coordinator import config, vast
cfg = config.load(); v = vast.Vast(cfg)
offers = [{"id": 1, "machine_id": 11, "gpu_name": "G", "_rate": 2.52, "_price": None},
          {"id": 2, "machine_id": 12, "gpu_name": "G", "_rate": 1.40, "_price": None}]
asked = []
v.find = lambda n: None; v.instances = lambda **k: []; v.blacklist = lambda: set(); v.lacking = lambda r: set()
v.search = lambda w, b: [dict(o) for o in offers]
v.spend = lambda rate, p, n: (rate <= 2.5, "" if rate <= 2.5 else f"spend: {p} +${rate:.3f}/h passes its cap $2.50")
def call(m, path, body=None):
    if m == "PUT": asked.append(int(path.split("/")[1])); raise RuntimeError("stop here")
    return {}
v.call = call
try: v.rent("q1", {"ondemand": True}, "train")
except RuntimeError as e: pass
assert asked == [2], asked
asked.clear(); offers[1]["_rate"] = 2.6
try: v.rent("q2", {"ondemand": True}, "train"); raise SystemExit("no raise")
except RuntimeError as e: assert "passes its cap" in str(e), e
assert asked == [], asked
EOF
echo "ok: capfall"
