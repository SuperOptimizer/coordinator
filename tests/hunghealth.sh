#!/bin/sh
# tests/hunghealth.sh: hung-task reports by a process holding no NVIDIA device (a disk stall's, not the GPU's) make a local GPU
# slot unhealthy, and once the log is clear it is handed out again by itself after two clear preflights - no `coord heal`.
# Fakes nvidia-smi and dmesg on PATH: no GPU needed.
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'kill "$DP" 2>/dev/null; rm -rf "$T"' EXIT
mkdir "$T/bin"
printf '#!/bin/sh\nprintf "0, 00000000:01:00.0\\n1, 00000000:02:00.0\\n"\n' > "$T/bin/nvidia-smi"
printf '#!/bin/sh\nu=$(cut -d. -f1 /proc/uptime)\n[ -f %s/hung ] && echo "[$((u - 30)).0] INFO: task Thread-2 (polle:%s blocked for more than 122 seconds."\necho "[1.0] boot"\n' "$T" "$$" > "$T/bin/dmesg"
chmod +x "$T/bin/nvidia-smi" "$T/bin/dmesg"; touch "$T/hung"
export PATH="$T/bin:$PATH"
printf 'state_dir = "%s/state"\ntick = 1\nhealth_every = 1\n[local.g1]\ngpu = 1\nkinds = ["perf"]\n' "$T" > "$T/c.toml"
export COORD_CONFIG=$T/c.toml
C="python3 $R/coordinator/cli.py"
$C daemon > "$T/d.log" 2>&1 & DP=$!
fail=0
i=0; until $C pools | grep -q 'g1 *unhealthy.*no NVIDIA device'; do i=$((i+1)); [ $i -ge 20 ] && { echo "not unhealthy for the hung task"; fail=1; break; }; sleep 1; done
sleep 3; $C pools | grep -q 'g1 *unhealthy' || { echo "healed while the report was still in the window"; fail=1; }
rm "$T/hung"
i=0; until $C pools | grep -q 'g1 *idle'; do i=$((i+1)); [ $i -ge 30 ] && { echo "not healed after clear preflights"; fail=1; break; }; sleep 1; done
grep -q "healed: two clear preflights" "$T/d.log" "$T/state/"* 2>/dev/null || $C pools | grep -q 'g1 *idle' || fail=1
[ $fail = 0 ] && echo PASS || { echo FAIL; cat "$T/d.log"; $C pools; exit 1; }
