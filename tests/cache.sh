#!/bin/sh
# tests/cache.sh: coord cache, microbuild's remote cache - the local layer alone (the contract of microbuild's
# tests/fakeremote.sh), then over a fake Hugging Face (paths-info, LFS batch/PUT, commit, resolve): a second machine (an
# empty local layer) reads what the first put; a blob goes up once; records are committed with the blobs before them,
# one commit a build; a corrupt blob is refused; the token is sent as a header and is not on any command line.
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); WP=; trap '[ -n "$WP" ] && kill "$WP" 2>/dev/null; rm -rf "$T"' EXIT
C="sh $R/coordinator/cache.sh"
fail() { echo "FAIL: $*"; cat "$T/hf/log" 2>/dev/null; cat "$COORD_CACHE_DIR/pending" 2>/dev/null; exit 1; }
k1=$(printf 'a%.0s' $(seq 64)) k2=$(printf 'b%.0s' $(seq 64))

# ---- the local layer
export COORD_CACHE_DIR=$T/l1; unset COORD_CACHE_REPO HF_HDR HF_TOKEN_FILE 2>/dev/null
echo hello > "$T/f"
h=$($C put "$T/f") || fail "put"
[ "$h" = "$(sha256sum "$T/f" | cut -d' ' -f1)" ] || fail "put prints the sha256"
[ "$(printf '%s\n%s\n' "$h" "$k1" | $C has)" = "$h" ] || fail "has"
[ "$($C get "$h")" = hello ] || fail "get to stdout"
$C get "$h" "$T/o" && cmp -s "$T/f" "$T/o" || fail "get to a file"
$C get "$k1" "$T/o" && fail "get of a missing blob succeeds"
echo rec1 | $C put --key "$k1" - || fail "put --key"
[ "$($C get --key "$k1")" = rec1 ] || fail "get --key"
[ "$(echo "$k1" | $C has --key)" = "$k1" ] && [ -z "$(echo "$h" | $C has --key)" ] || fail "has --key"
$C get nothex && fail "a bad digest is accepted"

# ---- over a fake Hugging Face
P=$((20000 + $$ % 20000))
cat > "$T/hf.py" <<'EOF'
import http.server, json, sys, urllib.parse, hashlib, os
P = int(sys.argv[1]); D = sys.argv[2]; os.makedirs(D + "/obj", exist_ok=True)
tree = {}; log = open(D + "/log", "a")
class H(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def auth(self):
        if self.headers.get("Authorization") != "Bearer tok123": self.send_response(401); self.end_headers(); return False
        return True
    def reply(self, code, body=b"", ctype="application/json"):
        self.send_response(code); self.send_header("Content-Type", ctype); self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
    def body(self): return self.rfile.read(int(self.headers.get("Content-Length") or 0))
    def do_POST(self):
        b = self.body(); p = self.path
        if p.startswith("/upload/"): return self.reply(200)
        if not self.auth(): return
        if p.endswith("/paths-info/main"):
            ps = urllib.parse.parse_qs(b.decode()).get("paths", []); log.write(f"info {ps}\n"); log.flush()
            return self.reply(200, json.dumps([{"path": x, "type": "file"} for x in ps if x in tree]).encode())
        if p.endswith(".git/info/lfs/objects/batch"):
            out = []; log.write("lfsbatch\n")
            for o in json.loads(b)["objects"]:
                have = os.path.exists(f"{D}/obj/{o['oid']}")
                a = {} if have else {"actions": {"upload": {"href": f"http://127.0.0.1:{P}/upload/{o['oid']}"}}}
                log.write(f"batch {o['oid']} {'have' if have else 'new'}\n"); out.append(dict(o, **a))
            log.flush(); return self.reply(200, json.dumps({"objects": out}).encode())
        if p.endswith("/commit/main"):
            if os.path.exists(D + "/rate429"):
                return self.reply(429, b'{"error":"You have exceeded the rate limit for repository commit creation (128 per hour)."}')
            n = 0
            for l in b.decode().splitlines():
                e = json.loads(l)
                if e["key"] == "file":
                    import base64; v = e["value"]; b = base64.b64decode(v["content"]); oid = hashlib.sha256(b).hexdigest()
                    open(f"{D}/obj/{oid}", "wb").write(b); tree[v["path"]] = oid; n += 1; log.write(f"tree {v['path']}\n")
                if e["key"] == "lfsFile":
                    v = e["value"]
                    if not os.path.exists(f"{D}/obj/{v['oid']}"): return self.reply(400, b'{"error":"missing object"}')
                    tree[v["path"]] = v["oid"]; n += 1; log.write(f"tree {v['path']}\n")
            log.write(f"commit {n}\n"); log.flush(); return self.reply(200, b"{}")
        self.reply(404)
    def do_PUT(self):
        b = self.body(); oid = self.path.rsplit("/", 1)[1]
        assert hashlib.sha256(b).hexdigest() == oid
        open(f"{D}/obj/{oid}", "wb").write(b); log.write(f"put {oid}\n"); log.flush(); self.reply(200)
    def do_GET(self):
        if not self.auth(): return
        pre = "/OWNER/cache/resolve/main/"
        if self.path.startswith(pre) and self.path[len(pre):] in tree:
            return self.reply(200, open(f"{D}/obj/{tree[self.path[len(pre):]]}", "rb").read(), "application/octet-stream")
        self.reply(404)
http.server.ThreadingHTTPServer(("127.0.0.1", P), H).serve_forever()
EOF
python3 "$T/hf.py" $P "$T/hf" & WP=$!
for i in $(seq 50); do curl -s "http://127.0.0.1:$P/" >/dev/null 2>&1 && break; sleep 0.1; done
export HF_ENDPOINT=http://127.0.0.1:$P COORD_CACHE_REPO=OWNER/cache
echo tok123 > "$T/token"; chmod 600 "$T/token"; export HF_TOKEN_FILE=$T/token
export COORD_CACHE_DIR=$T/m1
head -c 200000 /dev/urandom > "$T/big"
b1=$($C put "$T/big") && b2=$(echo small | $C put -) || fail "remote put"
[ "$(grep -c '^commit' "$T/hf/log" 2>/dev/null)" = 0 ] || fail "a blob put committed by itself"
[ ! -s "$T/hf/log" ] || fail "a blob put called HF: $(cat "$T/hf/log")"
$C put "$T/big" > /dev/null || fail "second put"
echo "$k2 1" | $C put --key "$k2" - || fail "remote put --key"
[ "$(grep -c '^commit' "$T/hf/log")" = 1 ] || fail "not one commit for the build: $(grep commit "$T/hf/log")"
[ "$(grep -c '^put' "$T/hf/log")" = 2 ] || fail "LFS uploads: $(grep -c '^put' "$T/hf/log") (want 2: the two blobs; a record is a file of the commit)"
[ "$(grep -c '^info' "$T/hf/log")" = 1 ] && [ "$(grep -c '^lfsbatch' "$T/hf/log")" = 1 ] || fail "the build's HF API calls: $(grep -c '^info' "$T/hf/log") paths-info, $(grep -c '^lfsbatch' "$T/hf/log") LFS batch (want 1 each)"
# (the local listing: a has of the same digests again asks HF nothing - committed paths known, misses for the TTL)
miss=$(printf '%064d' 7); ni=$(grep -c '^info' "$T/hf/log")
printf '%s\n%s\n' "$b1" "$miss" | COORD_CACHE_DIR=$T/m3 $C has > /dev/null; ni2=$(grep -c '^info' "$T/hf/log")
printf '%s\n%s\n' "$b1" "$miss" | COORD_CACHE_DIR=$T/m3 $C has | grep -qx "$b1" || fail "has after the listing: $b1 not present"
[ "$(grep -c '^info' "$T/hf/log")" = "$ni2" ] && [ "$ni2" = $((ni + 1)) ] || fail "has asked HF again within the TTL ($ni -> $ni2 -> $(grep -c '^info' "$T/hf/log"))"
COORD_CACHE_DIR=$T/m1 $C calls | grep -q commit || fail "coord cache calls: no commits logged"
# (COORD_CACHE_DEFER: records staged, no commit until the build's flush, then one)
k3=$(printf 'c%.0s' $(seq 64)) k4=$(printf 'd%.0s' $(seq 64))
echo d | $C put - > /dev/null; echo r3 | COORD_CACHE_DEFER=1 $C put --key "$k3" - && echo r4 | COORD_CACHE_DEFER=1 $C put --key "$k4" - || fail "deferred put --key"
[ "$(grep -c '^commit' "$T/hf/log")" = 1 ] || fail "a deferred record committed"
$C flush && [ "$(grep -c '^commit' "$T/hf/log")" = 2 ] || fail "flush: not one commit"
# (commits in chunks: COORD_CACHE_CHUNK entries each)
nc=$(grep -c '^commit' "$T/hf/log")
for i in 1 2 3; do echo "chunk $i" | COORD_CACHE_DEFER=1 $C put - > /dev/null; done
k5=$(printf 'e%.0s' $(seq 64)); echo r5 | COORD_CACHE_DEFER=1 $C put --key "$k5" -
COORD_CACHE_CHUNK=2 $C flush && [ "$(grep -c '^commit' "$T/hf/log")" = $((nc + 2)) ] || fail "4 entries in chunks of 2: not 2 commits"
# (a flush killed mid-commit keeps its entries pending: a server that never answers, the flush killed in its commit)
echo killed | COORD_CACHE_DEFER=1 $C put - > /dev/null
np=$(sort -u "$COORD_CACHE_DIR/pending" | wc -l)
python3 -c 'import socket,time; s=socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); s.bind(("127.0.0.1", 18799)); s.listen(); c=s.accept(); time.sleep(60)' & hp=$!
sleep 1
HF_ENDPOINT=http://127.0.0.1:18799 $C flush 2>/dev/null & fp=$!
n=0; until [ ! -f "$COORD_CACHE_DIR/pending" ] || [ $n -gt 50 ]; do sleep 0.1; n=$((n + 1)); done
sleep 1; kill -0 $fp 2>/dev/null || fail "the flush did not hang on the silent server"; kill -0 $hp 2>/dev/null || fail "silent server gone"; kill -TERM $fp; wait $fp 2>/dev/null; kill $hp 2>/dev/null; wait $hp 2>/dev/null
[ "$(sort -u "$COORD_CACHE_DIR/pending" 2>/dev/null | wc -l)" = "$np" ] || fail "a killed flush lost pending entries ($np before)"
$C flush || fail "flush after a kill"
# (HF's commit rate limit: a 429 keeps the entries pending and returns at once - no sleeping out Retry-After)
echo r429 | COORD_CACHE_DEFER=1 $C put - > /dev/null; np=$(sort -u "$COORD_CACHE_DIR/pending" | wc -l)
touch "$T/hf/rate429"; t0=$(date +%s)
$C flush 2>"$T/e429" && fail "a 429 flush succeeded"
rm -f "$T/hf/rate429"
[ $(( $(date +%s) - t0 )) -lt 20 ] || fail "a 429 flush took $(( $(date +%s) - t0 )) s"
grep -q 'rate limit' "$T/e429" || fail "no rate-limit message: $(cat "$T/e429")"
[ "$(sort -u "$COORD_CACHE_DIR/pending" | wc -l)" = "$np" ] || fail "a 429 lost pending entries"
# (a record put within COORD_CACHE_GAP of the last commit stays pending)
$C flush || fail "flush after the 429"; nc=$(grep -c '^commit' "$T/hf/log")
k6=$(printf 'f%.0s' $(seq 64)); echo r6 | $C put --key "$k6" -
[ "$(grep -c '^commit' "$T/hf/log")" = "$nc" ] && grep -q "$k6" "$COORD_CACHE_DIR/pending" || fail "a record within the gap committed at once"
echo r6 | COORD_CACHE_GAP=0 $C put --key "$k6" -
[ "$(grep -c '^commit' "$T/hf/log")" = $((nc + 1)) ] || fail "a record past the gap did not commit"
# (a second machine: nothing local)
export COORD_CACHE_DIR=$T/m2
[ "$(printf '%s\n%s\n%s\n' "$b1" "$b2" "$k1" | $C has | sort)" = "$(printf '%s\n%s\n' "$b1" "$b2" | sort)" ] || fail "remote has"
[ "$(echo "$k2" | $C has --key)" = "$k2" ] || fail "remote has --key"
$C get "$b1" "$T/o" && cmp -s "$T/big" "$T/o" || fail "remote get"
[ -f "$T/m2/b/$b1" ] || fail "a remote read fills the local layer"
[ "$($C get --key "$k2")" = "$k2 1" ] || fail "remote get --key"
np=$(grep -c '^put' "$T/hf/log"); $C put "$T/big" > /dev/null; [ "$(grep -c '^put' "$T/hf/log")" = "$np" ] || fail "a blob the repo has went up again"
# (a corrupt blob: the stored object's content is not the digest's)
o=$(ls "$T/hf/obj" | head -1); for f in "$T"/hf/obj/*; do :; done
export COORD_CACHE_DIR=$T/m3
echo "$b2" > /dev/null
python3 - "$T/hf/obj" <<'EOF'
import sys, os, subprocess
d = sys.argv[1]
for f in os.listdir(d):   # (every zstd object rewritten to other bytes, the name kept)
    b = open(os.path.join(d, f), "rb").read()
    if b[:4] == b"\x28\xb5\x2f\xfd": open(os.path.join(d, f), "wb").write(subprocess.run(["zstd", "-q", "-c"], input=b"tampered\n", capture_output=True).stdout)
EOF
$C get "$b2" "$T/o" 2>/dev/null && fail "a corrupt blob is accepted"
# (no token: the local layer only, no error)
export COORD_CACHE_DIR=$T/m4; unset HF_TOKEN_FILE
[ -z "$(echo "$b1" | $C has)" ] || fail "has without a token"
echo x | $C put - > /dev/null || fail "put without a token"
echo PASS
