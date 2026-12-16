#!/bin/sh
# tests/gate.sh: the gate end to end on local CPU slots: a bare repository as origin; a passing branch and a failing one
# gated together (the batch fails, is split, the good one lands), then a conflicting one.
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'kill "$DP" 2>/dev/null; rm -rf "$T"' EXIT
G="git -c user.name=t -c user.email=t@users.noreply.github.com"
git init -q --bare -b main "$T/origin.git"
$G clone -q "$T/origin.git" "$T/dev" 2>/dev/null
cd "$T/dev"
cat > coord-gate.toml <<'X'
list = "printf 'a 10 0\nb 5 0\nc 1 0\n'"
run = "sh check.sh"
known = "known.txt"
vars.V = { file = "VERSION", regex = 'v([0-9]+)' }
X
printf '#!/bin/sh\necho "job $1 V=$V"; [ ! -f bad ] || [ "$1" != b ]\n' > check.sh
echo "c flaky since forever" > known.txt; echo v7 > VERSION; echo base > f.txt
$G add -A && $G commit -qm base && git push -q origin main
git checkout -qb good main && echo good > g.txt && $G add -A && $G commit -qm good && git push -q origin good
git checkout -qb bad main && touch bad && $G add -A && $G commit -qm bad && git push -q origin bad
git checkout -qb clash main && echo clash > f.txt && $G commit -qam clash && git push -q origin clash
git checkout -q main && echo moved > f.txt && $G commit -qam moved && git push -q origin main   # (main moves under clash)
cat > "$T/c.toml" <<X
state_dir = "$T/state"
tick = 1
[kinds.gate]
prio = 0
[local.cpu0]
kinds = ["gate"]
[local.cpu1]
kinds = ["gate"]
[repos.r]
url = "$T/origin.git"
[gates.r]
land = true
where = "local"
X
export COORD_CONFIG=$T/c.toml COORD_OWNER=tester
C="python3 $R/coordinator/cli.py"
$C daemon > "$T/d.log" 2>&1 & DP=$!
cd "$T/dev"
g1=$($C gate submit -r r -s good --land); g2=$($C gate submit -r r -s bad --land)
$C gate wait $g1 $g2 > "$T/w1"
g3=$($C gate submit -r r -s clash --land)
$C gate wait $g3 > "$T/w2"
cat "$T/w1" "$T/w2"; $C gate ls
fail=0
grep -q "^$g1 landed" "$T/w1" || fail=1
grep -q "^$g2 failed.*b" "$T/w1" || fail=1
grep -q "^$g3 conflict" "$T/w2" || fail=1
git -C "$T/origin.git" log --oneline main | head -3
git -C "$T/origin.git" show main:g.txt | grep -q good || fail=1
[ -z "$(git -C "$T/origin.git" for-each-ref refs/heads/coord-gate)" ] || fail=1   # (the gate refs deleted)
[ $fail = 0 ] && echo PASS || { echo FAIL; cat "$T/d.log" "$T"/state/gate/*.log; exit 1; }
