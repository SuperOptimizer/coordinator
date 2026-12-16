#!/bin/sh
# tests/runs.sh: experiment tracking - a JSON-lines feed ingested by the daemon (start, 1200 steps, ckpt, probe, end),
# CLI metrics, compression into chunks, best by harness and by smoothed loss, diff.
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'kill "$DP" 2>/dev/null; rm -rf "$T"' EXIT
mkdir -p "$T/feeds"
printf 'state_dir = "%s/state"\ntick = 1\n[runs]\nfeeds = ["%s/feeds/*.jsonl"]\n' "$T" "$T" > "$T/c.toml"
export COORD_CONFIG=$T/c.toml
C="python3 $R/coordinator/cli.py"
python3 - "$T/feeds" <<'X'
import json, sys
d = sys.argv[1]
for run, base, auc in (("ssl-a", 3.0, 0.80), ("ssl-b", 2.5, 0.85)):
    with open(f"{d}/{run}.jsonl", "w") as f:
        w = lambda o: f.write(json.dumps(dict({"t": 1e9, "run": run, "kind": "pretrain"}, **o)) + "\n")
        w({"event": "start", "argv": ["megadv", "ssl"], "shas": {"mega": "m1", "nwc": "n" + run[-1]}, "lock": "L1",
           "data": {"layout": "abc"}, "parent": None, "cfg": {"lr": 1e-4 if run == "ssl-a" else 2e-4, "env": {"HF_TOKEN": "x"}}})
        for s in range(1200): w({"event": "step", "step": s, "of": 1200, "loss": {"total": base - s / 1000, "dino": 1.0}, "sps": 0.4})
        w({"event": "ckpt", "step": 1200, "ckpt": f"hf://x/{run}/ckpt-1200", "sha256": "0" * 8})
        w({"event": "probe", "step": 1200, "ckpt": f"hf://x/{run}/ckpt-1200", "scores": {"frag5": {"auc": auc, "k": 2}, "frag6": {"auc": auc - 0.1}}})
        w({"event": "end", "step": 1200, "msg": "ok"})
X
$C daemon > "$T/d.log" 2>&1 & DP=$!
i=0; until $C run ls 2>/dev/null | grep -q "ssl-b.*done"; do sleep 1; i=$((i + 1)); [ $i -lt 60 ] || break; done
$C metric man1 acc=0.5 --step 3; $C metric man1 acc=0.7 --step 4
fail=0
$C run ls
$C run show ssl-a | grep -q '"HF_TOKEN": "<redacted>"' || fail=1
$C run show ssl-a | grep -q "\"loss/total\": 1.80" || { echo F1; fail=1; }
python3 -c "import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); n=c.execute('select count(*) from mchunks where run=\"ssl-a\" and k=\"loss/total\"').fetchone()[0]; sys.exit(0 if n==2 else 1)" "$T/state/q.db" || fail=1
$C run best --harness "mean(frag5.auc,frag6.auc)" | head -1 | grep -q "ssl-b.*step 1200.*ckpt-1200" || fail=1
$C run best --metric loss/total | head -1 | grep -q "ssl-b" || fail=1
$C run diff ssl-a ssl-b | grep -q "config.lr" || fail=1
$C run show man1 | grep -q '"acc": 0.7' || fail=1
[ $fail = 0 ] && echo PASS || { echo FAIL; cat "$T/d.log"; exit 1; }
