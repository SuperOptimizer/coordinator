#!/bin/sh
# preflight.sh [GPU...]: is this host's NVIDIA stack fit to take a new CUDA job? (After a run of Xid 13 errors a card stopped
# completing work, and the next CUDA start spun in UVM holding the lock every other CUDA process then waited on.)
# Refused when, in the last PREFLIGHT_WINDOW seconds (1800), the kernel log has an NVRM Xid line for one of the GPUs (by index,
# nvidia-smi's order; default CUDA_VISIBLE_DEVICES, else all) or any hung-task report; or a process held in D state (over 10 s) has an
# NVIDIA device open; or nvidia-smi (or mcuda-smi) does not answer in 30 s. A kernel log this host does not let us read (a container) is not a refusal:
# the other checks still run.
# Prints "preflight: clear" (exit 0), or "preflight: refused: REASON" (exit 3). Also "xid GPU N" lines: Xid counts per GPU since
# boot, for the dashboard.
W=${PREFLIGHT_WINDOW:-1800}
gpus=$*
[ -n "$gpus" ] || gpus=$(echo "${CUDA_VISIBLE_DEVICES:-}" | tr , ' ')
refuse() { echo "preflight: refused: $*"; exit 3; }
# (GPU index to PCI bus: nvidia-smi's; where it does not run - our images ship mcuda-smi, and an nvidia-smi whose loader is
# missing - the driver's /proc entries in bus order, which is nvidia-smi's order, with mcuda-smi as the liveness check)
map=$(timeout 30 nvidia-smi --query-gpu=index,pci.bus_id --format=csv,noheader 2>/dev/null); rc=$?
if [ $rc -eq 124 ]; then refuse "nvidia-smi did not answer in 30 s"
elif [ $rc -ne 0 ] || [ -z "$map" ]; then
    command -v mcuda-smi >/dev/null || [ $rc -eq 0 ] || refuse "nvidia-smi failed ($rc) and there is no mcuda-smi"
    if command -v mcuda-smi >/dev/null; then timeout 30 mcuda-smi --query-gpu=index --format=csv,noheader >/dev/null 2>&1 || refuse "mcuda-smi did not answer in 30 s"; fi
    map=$(ls /proc/driver/nvidia/gpus 2>/dev/null | sort | awk '{ print NR - 1 ", " $0 }')
fi
[ -n "$gpus" ] || gpus=$(echo "$map" | cut -d, -f1)
# (the kernel log with seconds since boot: dmesg's raw form; journalctl's when dmesg is not readable)
log=$(dmesg 2>/dev/null) || log=$(journalctl -k -b -o short-monotonic --no-pager 2>/dev/null) || log=
up=$(cut -d. -f1 /proc/uptime)
recent=$(echo "$log" | awk -v t=$((up - W)) '{ s = $0; sub(/^\[ */, "", s); if (s + 0 >= t) print }')
for g in $gpus; do
    short=$(echo "$map" | awk -F', *' -v g="$g" '$1 == g { print tolower($2) }' | sed -n 's/.*:\([0-9a-f][0-9a-f]:[0-9a-f][0-9a-f]\)\.[0-9a-f]*$/\1/p')
    [ -n "$short" ] || continue
    echo "xid GPU $g $(echo "$log" | grep -ci "NVRM: Xid (PCI:[0-9a-f]*:$short")"
    n=$(echo "$recent" | grep -ci "NVRM: Xid (PCI:[0-9a-f]*:$short")
    [ "$n" -eq 0 ] || refuse "$n NVRM Xid lines for GPU $g ($short) in the last $((W / 60)) min: $(echo "$recent" | grep -i "NVRM: Xid (PCI:[0-9a-f]*:$short" | tail -1 | cut -c1-160)"
done
n=$(echo "$recent" | grep -c "blocked for more than")
if [ "$n" -gt 0 ]; then
    # (a hung task that holds an NVIDIA device open is the GPU's: the slot waits for `coord heal`. One that holds none - or is
    # gone - is the machine's (a full disk's btrfs stall hung the dashboard's thread and both slots stayed unhealthy for 8 h,
    # 2026-12-15): said so, and the daemon hands the slot out again after two clear preflights, as for a D-state refusal)
    g=; for p in $(echo "$recent" | sed -n 's/.*:\([0-9][0-9]*\) blocked for more than.*/\1/p' | sort -u); do
        ls -l /proc/$p/fd 2>/dev/null | grep -q /dev/nvidia && g="$g $p"; done
    last=$(echo "$recent" | grep "blocked for more than" | tail -1 | cut -c1-160)
    [ -n "$g" ] && refuse "$n hung-task reports in the last $((W / 60)) min, pid(s)$g with an NVIDIA device open: $last"
    refuse "$n hung-task reports in the last $((W / 60)) min, by processes holding no NVIDIA device: $last"
fi
# (D state for a moment is ordinary - disk I/O, a context torn down at exit: only one held over 10 s counts. Sampled 6 times)
# (a wait on a network filesystem is not the GPU's: a FUSE/NAS read - wchan request_wait_answer - or NFS/RPC held a reader
# of a NAS scroll in D for 10 s with its GPU open, and both of a machine's slots went unhealthy, 2026-12-14)
dn() { for p in $(ps -eo pid=,stat= | awk '$2 ~ /^D/ { print $1 }'); do
    case $(cat /proc/$p/wchan 2>/dev/null) in request_wait_answer|fuse_*|nfs_*|nfs4_*|rpc_*|__rpc_*|cifs_*|smb2_*) continue ;; esac
    ls -l /proc/$p/fd 2>/dev/null | grep -q /dev/nvidia && echo $p; done; }
d=$(dn)
for i in 1 2 3 4 5; do [ -n "$d" ] || break; sleep 2; n=$(dn); d=$(for p in $d; do echo "$n" | grep -qx "$p" && echo $p; done); done
for p in $d; do refuse "pid $p held in D state over 10 s with an NVIDIA device open: $(ps -o args= -p $p | cut -c1-120)"; done
echo "preflight: clear"
