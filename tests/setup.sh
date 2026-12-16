#!/bin/sh
# tests/setup.sh: a repo's setup runs again when a job's -v variables differ from those the checkout was set up with
# (jobs 95/96 with -v MCC=a8bb7ae ran on a checkout an earlier MCC had set up, 2026-12-11), and not when they match
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'kill "$DP" 2>/dev/null; rm -rf "$T"' EXIT
git init -q "$T/repo" && echo x > "$T/repo/f" && git -C "$T/repo" add f && git -C "$T/repo" -c user.name=t -c user.email=t@t commit -qm x
SHA=$(git -C "$T/repo" rev-parse HEAD)
cat > "$T/c.toml" <<EOF
state_dir = "$T/state"
tick = 1
[local.cpu0]
kinds = ["cpu"]
[repos.r]
url = "$T/repo"
local_setup = 'echo "\$MCC" > mcc.rev; echo "\$MCC" >> $T/setups'
local_cold_count = 'ls | wc -l'
EOF
export COORD_CONFIG=$T/c.toml
C="python3 $R/coordinator/cli.py"
$C daemon > "$T/d.log" 2>&1 & DP=$!
fail=0
A=$($C submit -k cpu -w local -r r -s "$SHA" -v MCC=aaa -- cat mcc.rev)
B=$($C submit -k cpu -w local -r r -s "$SHA" -v MCC=bbb -a "$A" -- cat mcc.rev)
D=$($C submit -k cpu -w local -r r -s "$SHA" -v MCC=bbb -a "$B" -- cat mcc.rev)
$C wait "$A" "$B" "$D" > /dev/null 2>&1 || fail=1
$C logs "$A" | grep -q '^aaa$' || { echo "job A did not see aaa"; fail=1; }
$C logs "$B" | grep -q '^bbb$' || { echo "job B ran on aaa's setup"; fail=1; }
$C logs "$D" | grep -q '^bbb$' || { echo "job D"; fail=1; }
# (the phase timeline and the cold count: the repo's local_cold_count before and after the run - E makes 3 files)
E=$($C submit -k cpu -w local -r r -s "$SHA" -v MCC=bbb -a "$D" -- sh -c 'touch n1 n2 n3')
$C wait "$E" > /dev/null 2>&1 || fail=1
grep -q '"cold": 3' "$T/state/jobs/$E/record.json" || { echo "cold count: $(grep cold "$T/state/jobs/$E/record.json")"; fail=1; }
grep -q '"run"' "$T/state/jobs/$E/record.json" || { echo "no run phase"; cat "$T/state/jobs/$E/phases"; fail=1; }
[ "$(cat "$T/setups" 2>/dev/null | tr '\n' ' ')" = "aaa bbb " ] || { echo "setups: $(cat "$T/setups" 2>/dev/null | tr '\n' ' ') (want: aaa bbb)"; fail=1; }
[ $fail = 0 ] && echo PASS || { echo FAIL; tail -20 "$T/d.log"; exit 1; }
