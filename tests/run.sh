#!/bin/sh
# tests/run.sh: the secret scan over the tree, and an end-to-end run on two local CPU slots (no GPU, no cloud).
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
python3 "$R/tools/secretscan.py" --all || { echo "FAIL secretscan"; exit 1; }
T=$(mktemp -d); trap 'kill "$DP" 2>/dev/null; rm -rf "$T"' EXIT
printf 'state_dir = "%s/state"\ntick = 1\n[local.cpu0]\nkinds = ["cpu", "train"]\n[local.cpu1]\nkinds = ["cpu"]\n' "$T" > "$T/c.toml"
export COORD_CONFIG=$T/c.toml
C="python3 $R/coordinator/cli.py"
$C daemon > "$T/d.log" 2>&1 & DP=$!
cd "$T"
A=$(COORD_OWNER=t1 $C submit -k cpu -F o.txt -- sh -c 'echo hello; echo out > o.txt')
B=$(COORD_OWNER=t2 $C submit -k cpu -a "$A" -A -- echo armA -- echo armB)
X=$(COORD_OWNER=t2 $C submit -k cpu -d dk -- sh -c 'exit 3')
Y=$(COORD_OWNER=t2 $C submit -k cpu -d dk -- true)
Z=$(COORD_OWNER=t3 $C submit -k cpu -a "$X" -- true)
K=$(COORD_OWNER=t3 $C submit -k cpu -- sleep 60)
sleep 3; COORD_OWNER=t2 $C cancel "$K" 2>/dev/null && fail=1 || fail=0; COORD_OWNER=t3 $C cancel "$K"
$C wait "$A" "$B" 2>/dev/null || fail=1
$C wait "$X" 2>/dev/null; [ $? = 3 ] || fail=1
$C wait "$Z" "$K" 2>/dev/null && fail=1
$C status "$K" | grep -q cancelled || fail=1
[ "$X" = "$Y" ] || fail=1
$C logs "$B" | grep -q armB || fail=1
$C wait -f "$A" 2>/dev/null | grep -q hello || { echo "wait -f did not stream the log"; fail=1; }
grep -q out "$T/state/jobs/$A/out/o.txt" || fail=1
grep -q '"o.txt"' "$T/state/jobs/$A/record.json" || fail=1
[ -f "$T/state/done/t1/$A" ] || fail=1
grep -q '"run"' "$T/state/jobs/$A/record.json" || { echo "no phases in the record"; fail=1; }
$C ls --all
[ $fail = 0 ] && echo PASS || { echo FAIL; cat "$T/d.log"; exit 1; }
