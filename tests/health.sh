#!/bin/sh
# tests/health.sh: a local GPU slot whose preflight refuses (a fake kernel log with a fresh Xid for it) goes unhealthy, its
# job waits; `coord heal` with the log clear runs it. Fakes nvidia-smi and dmesg on PATH: no GPU needed.
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'kill "$DP" 2>/dev/null; rm -rf "$T"' EXIT
mkdir "$T/bin"
printf '#!/bin/sh\nprintf "0, 00000000:01:00.0\\n1, 00000000:02:00.0\\n"\n' > "$T/bin/nvidia-smi"
printf '#!/bin/sh\nu=$(cut -d. -f1 /proc/uptime)\n[ -f %s/xid ] && echo "[$((u - 30)).0] NVRM: Xid (PCI:0000:02:00): 13, pid=9, Graphics Exception"\necho "[1.0] boot"\n' "$T" > "$T/bin/dmesg"
chmod +x "$T/bin/nvidia-smi" "$T/bin/dmesg"; touch "$T/xid"
export PATH="$T/bin:$PATH"
printf 'state_dir = "%s/state"\ntick = 1\n[local.g1]\ngpu = 1\nkinds = ["perf"]\n' "$T" > "$T/c.toml"
export COORD_CONFIG=$T/c.toml
C="python3 $R/coordinator/cli.py"
$C daemon > "$T/d.log" 2>&1 & DP=$!
sleep 4; fail=0
$C pools | grep -q 'g1 *unhealthy.*Xid' || { echo "no unhealthy slot"; fail=1; }
J=$(COORD_OWNER=t $C submit -k perf -w local -- echo ran)
sleep 3; $C status "$J" | grep -q queued || { echo "a job ran on an unhealthy slot"; fail=1; }
# (healed too soon: the runner's own preflight refuses, the job goes back to the queue, the slot unhealthy again)
$C heal g1 > /dev/null || fail=1
sleep 4; $C status "$J" | grep -q queued || { echo "the runner's preflight did not requeue"; fail=1; }
$C pools | grep -q 'g1 *unhealthy' || { echo "not unhealthy after the runner's refusal"; fail=1; }
rm "$T/xid"; $C heal g1 > /dev/null || fail=1
$C wait "$J" || fail=1
grep -q '"1": 1' "$T/state/health.json" || { echo "no xid count"; fail=1; }
[ $fail = 0 ] && echo PASS || { echo FAIL; cat "$T/d.log"; $C pools; exit 1; }
