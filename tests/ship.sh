#!/bin/sh
# tests/ship.sh: a repo with ship_mcc gets the job's mcc from this machine's install (zstd over the instance's ssh) when the
# instance has not got it, and its setup then finds /root/mcc.rev = MCC (a fake instance: its ssh runs here, /root in the
# test's directory); a second job with the same MCC ships nothing
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
git init -q "$T/repo" && echo x > "$T/repo/f" && git -C "$T/repo" add f && git -C "$T/repo" -c user.name=t -c user.email=t@t commit -qm x
SHA=$(git -C "$T/repo" rev-parse HEAD)
mkdir -p "$T/root" "$T/st/vast/t" "$T/mccs/mcc-abc1234/cuda"
printf '#!/bin/sh\necho fake mcc\n' > "$T/mccs/mcc-abc1234/mcc"; chmod +x "$T/mccs/mcc-abc1234/mcc"; echo abc1234 > "$T/mccs/mcc-abc1234/VERSION"
# (a second rev with linux-x64/ext, the image having its own: shipped without it, linked to the image's)
mkdir -p "$T/mccs/mcc-def5678/linux-x64/ext" "$T/usr/linux-x64/ext"; cp "$T/mccs/mcc-abc1234/mcc" "$T/mccs/mcc-def5678/mcc"
echo big > "$T/mccs/mcc-def5678/linux-x64/ext/lib.a"; echo image > "$T/usr/linux-x64/ext/lib.a"
# (a released rev not installed here, fee1234: fetched from its release; and def5678's release with a bad checksum: shipped)
mkdir -p "$T/relsrc/mcc-fee1234" "$T/rel/mcc-fee1234" "$T/rel/mcc-def5678"; printf '#!/bin/sh\necho released mcc\n' > "$T/relsrc/mcc-fee1234/mcc"
chmod +x "$T/relsrc/mcc-fee1234/mcc"; tar -C "$T/relsrc" -cf - mcc-fee1234 | zstd -q -19 --long=27 > "$T/rel/mcc-fee1234/mcc-fee1234-linux-x64.tar.zst"
(cd "$T/rel/mcc-fee1234" && sha256sum mcc-fee1234-linux-x64.tar.zst > mcc-fee1234-linux-x64.tar.zst.sha256)
cp "$T/rel/mcc-fee1234/mcc-fee1234-linux-x64.tar.zst" "$T/rel/mcc-def5678/mcc-def5678-linux-x64.tar.zst"; echo 0000 > "$T/rel/mcc-def5678/mcc-def5678-linux-x64.tar.zst.sha256"
printf '#!/bin/sh\nc=$(printf "%%s" "$*" | sed "s#/root/#%s/root/#g; s#/usr/VERSION#%s/none#g; s#/usr/linux-x64#%s/usr/linux-x64#g")\nexec env -u COORD_JOB sh -c "$c"\n' "$T" "$T" "$T" > "$T/st/vast/t/ssh"
cat > "$T/c.toml" <<EOF
state_dir = "$T/st"
[vast]
enabled = true
label_prefix = "cq-"
[ship]
mcc_dir = "$T/mccs/mcc-{rev}"
release_url = "file://$T/rel/mcc-{rev}/mcc-{rev}-linux-x64.tar.zst"
[repos.r]
url = "$T/repo"
ship_mcc = true
setup = 'if [ "\$(cat /root/mcc.rev 2>/dev/null)" != "\$MCC" ]; then echo BUILT-MCC; fi; /root/mcc > got.txt'
EOF
PYTHONPATH=$R COORD_CONFIG=$T/c.toml TD=$T SHA=$SHA python3 - <<'EOF' || { echo "FAIL: ship"; exit 1; }
import json, os, time
from coordinator import config, daemon
cfg = config.load(); T = os.environ["TD"]
daemon.preflight = lambda jd, R, gpu="": []; daemon.fresh = lambda jd, R: []
h = {"name": "vast:t", "kind": "vast", "info": "{}", "type": "x"}
def run(i, rev="abc1234"):
    s = {"kind": "perf", "where": "vast", "repo": "r", "sha": os.environ["SHA"], "vars": {"MCC": rev}, "cmd": ["cat", "got.txt"],
         "maxtime": 60, "secrets": [], "env": {}, "fetch": [], "files": {}}
    daemon.write_runner(cfg, {"id": i, "spec": json.dumps(s), "owner": "me"}, h)
    for _ in range(300):
        if os.path.exists(daemon.jobdir(cfg, i) + "/exit"): break
        time.sleep(0.1)
    return open(daemon.jobdir(cfg, i) + "/log").read()
l1 = run(1)
assert "coord: mcc abc1234 shipped" in l1 and "fake mcc" in l1 and "BUILT-MCC" not in l1, l1
assert open(f"{T}/root/mcc.rev").read().strip() == "abc1234" and os.path.islink(f"{T}/root/mcc"), os.listdir(T + "/root")
l2 = run(2)
assert "shipped" not in l2 and "fake mcc" in l2, l2
l3 = run(3, "def5678")
assert "coord: mcc def5678 shipped" in l3 and "fake mcc" in l3, l3
assert os.path.exists(f"{T}/st/ship/mcc-def5678.noext.tar.zst"), os.listdir(T + "/st/ship")
assert open(f"{T}/root/mcc-def5678/linux-x64/ext/lib.a").read().strip() == "image"
l4 = run(4, "fee1234")
assert "coord: mcc fee1234 from its release" in l4 and "released mcc" in l4 and "BUILT-MCC" not in l4, l4
print("PASS")
EOF
