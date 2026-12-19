#!/bin/sh
# tests/gpuname.sh: -g names as vast matches them - a market entry's name its GPUs, a part of configured names those names,
# an unknown one refused at submit, =NAME as it is (jobs 996 / 1001: -g "PRO 6000" sat 2 h, "no offer passes the filters")
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
cat > "$T/c.toml" <<T
state_dir = "$T/st"
[vast]
enabled = true
label_prefix = "cq-"
default_gpus = ["RTX 5060 Ti"]
fallback_gpus = ["RTX PRO 4000"]
[web]
market = [{ name = "4x 5090", gpu = ["RTX 5090"], ngpu = 4 }, { name = "PRO 6000", gpu = ["RTX PRO 6000 WS", "RTX PRO 6000 S"], ngpu = 1 }]
T
PYTHONPATH=$R COORD_CONFIG=$T/c.toml python3 - <<'PY' || { echo "FAIL: gpuname"; exit 1; }
from coordinator import cli
def ex(g, n=1):
    s = {"gpu": g, "ngpu": n}; cli.gpu_expand(s); return s
assert ex(["PRO 6000"])["gpu"] == ["RTX PRO 6000 WS", "RTX PRO 6000 S"], ex(["PRO 6000"])
assert ex(["RTX PRO 6000"])["gpu"] == ["RTX PRO 6000 S", "RTX PRO 6000 WS"], ex(["RTX PRO 6000"])
assert ex(["H100 SXM"])["gpu"] == ["H100 SXM"]
s = ex(["4x 5090"]); assert s["gpu"] == ["RTX 5090"] and s["ngpu"] == 4, s
assert ex(["RTX 5060 Ti"])["gpu"] == ["RTX 5060 Ti"]
assert ex(["=RTX 4090"])["gpu"] == ["RTX 4090"]
assert cli.gb_of("RTX PRO 6000 WS") == 96 and cli.gb_of("RTX 4090") is None
try: ex(["Quadro 9000"]); raise AssertionError("unknown name taken")
except SystemExit as e: assert "no configured GPU" in str(e), e
print("PASS")
PY
