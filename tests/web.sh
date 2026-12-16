#!/bin/sh
# tests/web.sh: the dashboard serves /api/state with the wider view (alerts, host, spend, gates, prize, typed panels), and
# nothing secret leaks from a panel's output.
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'kill "$WP" 2>/dev/null; rm -rf "$T"' EXIT
P=$((20000 + $$ % 20000))
echo '[{"id": "M0", "name": "start", "date": "2026-12-01", "status": "done"}]' > "$T/m.json"
cat > "$T/c.toml" <<EOT
state_dir = "$T/state"
[web]
port = $P
disks = ["/"]
countdowns = [{name = "deadline", t = "2099-01-01"}]
milestones = "$T/m.json"
alerts = {site = "echo '! something is wrong'"}
gate_history = "echo '{\"t\": 1, \"shas\": [\"abcdef12\"], \"verdict\": \"PASS\", \"wall\": 60}'"
[web.json.data]
cmd = "printf '{\\"type\\": \\"table\\", \\"cols\\": [\\"a\\"], \\"rows\\": [[\\"hf_%s\\"]]}' abcdefghijklmnopqrstuvwxyz12"
EOT
export COORD_CONFIG=$T/c.toml
python3 "$R/coordinator/cli.py" web > "$T/w.log" 2>&1 & WP=$!
sleep 8; fail=0
curl -s "http://127.0.0.1:$P/api/state" > "$T/s.json" || fail=1
python3 - "$T/s.json" <<'PY' || fail=1
import json, sys
s = json.load(open(sys.argv[1]))
for k in ("alerts", "host", "spend", "gates", "prize", "json", "landings", "market", "perf"): assert k in s, k
assert any("something is wrong" in a[1] and a[0] == "bad" for a in s["alerts"]), s["alerts"]
assert not any(a[1].startswith("dashboard:") for a in s["alerts"]), s["alerts"]
assert s["prize"]["milestones"][0]["id"] == "M0" and s["prize"]["countdowns"]
assert s["gates"]["other"][0]["verdict"] == "PASS"
assert "hf_abc" not in json.dumps(s), "a token leaked"
assert s["host"].get("disks"), s["host"]
PY
curl -s "http://127.0.0.1:$P/" | grep -q 'id="alerts"' || fail=1
[ $fail = 0 ] && echo PASS || { echo FAIL; cat "$T/w.log"; exit 1; }
