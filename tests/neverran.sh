#!/bin/sh
# tests/neverran.sh: a job whose host never answers (ssh refused: 255) is not recorded as run - its exit file says 255 (the
# host's fault: reap requeues it), never 0 (job 169 was "done rc=0" with nothing run, 2026-12-13)
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
mkdir -p "$T/st/vast/t"; printf '#!/bin/sh\necho "ssh: connect to host x port 1: Connection refused" >&2\nexit 255\n' > "$T/st/vast/t/ssh"
printf 'state_dir = "%s/st"\n[vast]\nenabled = true\nlabel_prefix = "cq-"\n[repos.r]\nurl = "https://example.invalid/r"\nsetup = "true"\n' "$T" > "$T/c.toml"
PYTHONPATH=$R COORD_CONFIG=$T/c.toml python3 - <<'PY' || { echo "FAIL: neverran"; exit 1; }
import json, os, time
from coordinator import config, daemon
cfg = config.load()
daemon.preflight = lambda jd, R, gpu="": []
h = {"name": "vast:t", "kind": "vast", "info": "{}", "type": "x"}
for i, extra in ((1, {}), (2, {"files": {"x.sh": "true\n"}}), (3, {"repo": "r", "sha": "abc"})):
    s = dict({"kind": "perf", "where": "vast", "cmd": ["true"], "maxtime": 60, "secrets": [], "env": {}, "vars": {}, "fetch": [], "files": {}}, **extra)
    daemon.write_runner(cfg, {"id": i, "spec": json.dumps(s), "owner": "me"}, h)
    for _ in range(200):
        if os.path.exists(daemon.jobdir(cfg, i) + "/exit"): break
        time.sleep(0.1)
    rc = open(daemon.jobdir(cfg, i) + "/exit").read().split()[0]
    assert rc == "255", (i, rc, open(daemon.jobdir(cfg, i) + "/log").read())
print("PASS")
PY
