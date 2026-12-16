#!/bin/sh
# tests/eff.sh: GPU efficiency accounting - samples + coordinator jobs + a gate's time.log/podusage, known answers
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
mkdir -p "$T/intgate-abc12345-1-1"
t0=$(python3 -c 'import time; print(int(time.time()) - 7200)')
# (a gate pod, no samples: billed 600 s ending at t0+3600+600, prep 120 s, one job 180 s)
e=$((t0 + 4200)); b=$((e - 600))
printf '# step|host|start|end|exit|note\nprep|pod:g-1|%s|%s|0|ok\nfetch nwc|pod:g-1|%s|%s|0|x\nmode:def|pod:g-1|%s|%s|0|ok\n' \
    $((b + 60)) $((b + 180)) $((b + 60)) $((b + 70)) $((b + 200)) $((b + 380)) > "$T/intgate-abc12345-1-1/time.log"
echo "g-1 0.360 600 0.1 0.1 0.06" > "$T/intgate-abc12345-1-1/podusage"
touch -d "@$e" "$T/intgate-abc12345-1-1/podusage"
# (a step after the pods were measured - the warm cache update - does not move their billed window)
echo "update warm cache|local|$((e + 300))|$((e + 400))|0|" >> "$T/intgate-abc12345-1-1/time.log"
cat > "$T/c.toml" <<EOF
state_dir = "$T/st"
[vast]
label_prefix = "cq-"
[eff]
gate_logs = "$T/intgate-*/time.log"
pod_prefix = "nwc-"
EOF
PYTHONPATH=$R COORD_CONFIG=$T/c.toml python3 - "$T" "$t0" <<'EOF' || { echo "FAIL: eff"; exit 1; }
import sys, time
from coordinator import common, config, eff
T, t0 = sys.argv[1], float(sys.argv[2]); cfg = config.load(); c = common.db(cfg["state_dir"]); eff.schema(c)
# (cq-q0 at $0.36/h: 2 min loading, then 10 min of a job at 50%, then 5 min idle at 0%)
def S(t, st, u): c.execute("INSERT INTO isamp VALUES(?,?,?,?,?,?,?,?)", (t, "cq-q0", st, 0.36, 1, u, 1000 if u is not None else None, 16000))
for k in range(2): S(t0 + 60 * k, "loading", None)
for k in range(10): S(t0 + 120 + 60 * k, "running", 50)
for k in range(5): S(t0 + 720 + 60 * k, "running", 0)
c.execute("INSERT INTO jobs(id, owner, kind, state, host, created, started, ended, cost) VALUES(7,'me','perf','done','vast:q0',?,?,?,0)", (t0, t0 + 120, t0 + 720))
r = eff.account(cfg, c, t0 - 10, t0 + 7000, now=t0 + 7000)
q = r["inst"]["cq-q0"]; ph = q["ph"]
def near(a, b, what): assert abs(a - b) < 1e-6 * max(1, abs(b)) + 1e-6, f"{what}: {a} != {b}"
near(ph["boot"], 120, "boot"); near(ph["busy"], 300, "busy"); near(ph["jobidle"], 300, "jobidle"); near(ph["idle"], 300, "idle")
near(q["billed"], 1020, "billed"); near(q["cost"], 0.36 * 1020 / 3600, "cost"); near(q["waste"], 0.36 * 720 / 3600, "waste")
g = r["inst"]["nwc-g-1"]["ph"]
assert r["inst"]["nwc-g-1"]["synth"], "gate pod from intgate's record"
near(g["prep"], 120, "gate prep"); near(g["unknown"], 180, "gate job"); near(sum(g.values()), 600, "gate billed")
near(g["boot"], 60, "gate boot"); near(g["idle"], 20, "gate idle"); near(g["down"], 220, "gate teardown")
j = {x["job"]: x for x in r["jobs"]}
x = j["#7 perf me"]; near(x["frac"], 0.5, "job frac"); near(x["per_busy_h"], 0.72, "$/busy h")
assert any("mode:def" in k for k in j), j.keys()
T_ = r["total"]; near(T_["busy"], 300, "total busy"); near(T_["billed"], 1620, "total billed")
assert [z["inst"] for z in eff.low_util(c, 5, 20, now=t0 + 1020)] == ["cq-q0"], "low util alert"
assert eff.low_util(c, 5, 20, now=t0 + 600) == [], "no alert while busy"
# (a coordinator instance known only from its events: rented +2000, up +2060 at $0.50/h, destroyed +2660, a job +2100..+2400)
for dt, m in ((2000, "renting for job 9 (perf)"), (2060, "up: RTX 5090 x1 $0.500/h"), (2660, "destroyed: idle")):
    c.execute("INSERT INTO events VALUES(?,?,?,?)", (t0 + dt, None, "vast:q9", m))
c.execute("INSERT INTO jobs(id, owner, kind, state, host, created, started, ended, cost) VALUES(9,'me','perf','done','vast:q9',?,?,?,0)", (t0, t0 + 2100, t0 + 2400))
c.execute("CREATE TABLE IF NOT EXISTS spend(t REAL PRIMARY KEY, credit REAL, burn REAL, by TEXT)")
c.execute("INSERT INTO spend VALUES(?,?,?,?)", (t0 + 100, 10.0, 0, "{}")); c.execute("INSERT INTO spend VALUES(?,?,?,?)", (t0 + 6900, 9.0, 0, "{}"))
r = eff.account(cfg, c, t0 - 10, t0 + 7000, now=t0 + 7000)
q = r["inst"]["cq-q9"]; ph = q["ph"]
near(q["billed"], 660, "q9 billed"); near(q["cost"], 0.5 * 660 / 3600, "q9 cost")
assert abs(ph["boot"] - 60) <= 60 and abs(ph["unknown"] - 300) <= 60 and abs(ph["idle"] - 300) <= 60, ph
P = r["total"]["paid"]; near(P["dollars"], 1.0, "paid"); assert 0 < P["accounted"] < 1 and abs(P["unaccounted"] - (1 - P["accounted"])) < 1e-9, P
print("PASS")
EOF
