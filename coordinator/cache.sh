#!/bin/sh
# cache.sh: `coord cache`, the remote cache microbuild reads (MICROBUILD_REMOTE="coord cache", or "sh .../cache.sh" where
# coord is not installed: POSIX sh, curl, zstd and sha256sum only, as on our images).
#   has [--key]          digests (or record keys) on stdin; prints those present
#   get SHA [FILE|-]     a blob, content-addressed by the sha256 of its bytes (verified on the way in)
#   get --key K [FILE|-] a record (64 hex), last write wins
#   put [FILE|-]         a blob; prints its sha256
#   put --key K [FILE|-] a record; also commits every blob put before it (microbuild writes records at a build's end)
#   flush                commits what is pending
# Two layers: a local directory ($COORD_CACHE_DIR, default ~/.cache/coord-cache: b/SHA, k/KEY), always, and, when
# $COORD_CACHE_REPO names a private Hugging Face repo ("OWNER/NAME"; "datasets/OWNER/NAME" for a dataset), that repo:
# blobs as b/XX/SHA.zst (zstd, through HF's LFS), records as k/XX/KEY. A remote read fills the local layer. Blobs go up
# when put, unlinked from the tree until a commit; one commit per record write (or flush) names them all, so a build
# makes one commit a 100 entries, not one per output (HF limits commits per hour). Records are files of the commit, not LFS.
# The token: a header file $HF_HDR ("Authorization: Bearer ...", mode 600) or a token file $HF_TOKEN_FILE, read by
# curl from a file: never on a command line or in the environment.
set -u
D=${COORD_CACHE_DIR:-$HOME/.cache/coord-cache} R=${COORD_CACHE_REPO:-} U=${HF_ENDPOINT:-https://huggingface.co}
mkdir -p "$D/b" "$D/k" "$D/tmp" || exit 2
T=$(mktemp "$D/tmp/c.XXXXXX") || exit 2
H=
# (a flush killed mid-commit puts its entries back: they were moved out of pending; committing one twice is harmless)
cleanup() { [ -s "$T.c" ] && cat "$T.c" >> "$D/pending"; rm -f "$T" "$T".*; [ -n "$H" ] && [ "$H" != "${HF_HDR:-}" ] && rm -f "$H"; }
trap cleanup EXIT
trap 'exit 130' INT TERM HUP
hex() { printf '%s' "$1" | grep -qx '[0-9a-f]\{64\}'; }
if [ -n "$R" ]; then
    case $R in datasets/*) API=$U/api/datasets/${R#datasets/} GIT=$U/datasets/${R#datasets/} ;; *) API=$U/api/models/$R GIT=$U/$R ;; esac
    if [ -n "${HF_HDR:-}" ] && [ -r "$HF_HDR" ]; then H=$HF_HDR
    elif [ -n "${HF_TOKEN_FILE:-}" ] && [ -r "$HF_TOKEN_FILE" ]; then
        H=$(mktemp "$D/tmp/h.XXXXXX") && chmod 600 "$H" && printf 'Authorization: Bearer %s\n' "$(tr -d ' \n' < "$HF_TOKEN_FILE")" > "$H"
    else R=   # (no token: the local layer only)
    fi
fi
# (each HF API call logged, "EPOCH WHAT", for `coord cache calls`: HF allows a token 1000 API requests / 5 min)
api() { echo "$(date +%s) $1" >> "$D/api.log"; }
rpath() { case $1 in b) echo "b/$(echo "$2" | cut -c1-2)/$2.zst" ;; k) echo "k/$(echo "$2" | cut -c1-2)/$2" ;; esac; }
# (which of the paths on stdin the repo has: paths-info, 100 a call)
# (the listing kept here: $D/remote, paths HF has (seen, or committed by us: entries never change once there);
# $D/absent, "EPOCH PATH" seen missing, believed for COORD_CACHE_TTL s (300) - a lookup asks HF only for the rest)
present() {
    cat > "$T.pi"; now=$(date +%s); touch "$D/remote" "$D/absent"
    grep -Fxf "$T.pi" "$D/remote" || true
    awk -v t=$((now - ${COORD_CACHE_TTL:-300})) -v R="$D/remote" -v A="$D/absent" 'BEGIN { while ((getline l < R) > 0) r[l] = 1
        while ((getline l < A) > 0) { split(l, f, " "); if (f[1] >= t) a[f[2]] = 1 } } !($0 in r) && !($0 in a)' "$T.pi" > "$T.pa"
    split -l 100 "$T.pa" "$T.p" 2>/dev/null || return 0
    for f in "$T".p[a-z][a-z]; do
        [ -s "$f" ] || continue
        sed 's/^/paths=/' "$f" | paste -sd'&' - | tr -d '\n' > "$T.q"
        api paths-info
        curl -sf -m 60 -H @"$H" --data-binary @"$T.q" -H 'Content-Type: application/x-www-form-urlencoded' "$API/paths-info/main" |
            grep -o '"path": *"[^"]*"' | sed 's/"path": *"//; s/"$//' > "$T.ph" || { rm -f "$f"; continue; }
        cat "$T.ph"; cat "$T.ph" >> "$D/remote"
        grep -vFxf "$T.ph" "$f" | sed "s/^/$now /" >> "$D/absent"
        rm -f "$f" "$T.ph"
    done
    [ "$(wc -l < "$D/absent")" -lt 100000 ] || { tail -n 20000 "$D/absent" > "$D/absent.t" && mv "$D/absent.t" "$D/absent"; }
}
# (a chunk's staged blobs ("PATH @b SHA") up, in 2 API calls: paths-info for which the repo lacks (those it has are
# dropped: already in its tree), one LFS batch for them all; then each PUT to storage and, where asked, a verify. The
# chunk's lines rewritten "PATH OID SIZE" for the commit. Returns 9 on HF's rate limit, 1 on another failure (the blob
# lines it did not send are left "@b", and kept pending by the caller's failure path))
blobs() {
    grep ' @b ' "$1" > "$T.bl" || return 0
    cut -d' ' -f1 "$T.bl" | present > "$T.have" || true
    : > "$T.ob"; : > "$T.done"
    while read -r p a h; do
        grep -qxF "$p" "$T.have" && { echo "$p" >> "$T.done"; continue; }
        [ -f "$D/b/$h" ] || continue
        z="$T.z.$h"; zstd -q -12 -T0 -c "$D/b/$h" > "$z" || return 1
        echo "$p $(sha256sum "$z" | cut -d' ' -f1) $(wc -c < "$z") $z" >> "$T.ob"
    done < "$T.bl"
    [ -s "$T.ob" ] && split -l 100 "$T.ob" "$T.ob."
    for obf in "$T".ob.*; do
        [ -s "$obf" ] || continue
        objs=$(awk '{ printf "%s{\"oid\":\"%s\",\"size\":%s}", (NR > 1 ? "," : ""), $2, $3 }' "$obf")
        api lfs-batch
        code=$(curl -s -m 120 -w '%{http_code}' -H @"$H" -H 'Accept: application/vnd.git-lfs+json' -H 'Content-Type: application/vnd.git-lfs+json' \
            -d "{\"operation\":\"upload\",\"transfers\":[\"basic\"],\"hash_algo\":\"sha256\",\"objects\":[$objs]}" \
            "$GIT.git/info/lfs/objects/batch" -o "$T.lb")
        case $code in 2??) ;; 429) echo "coord cache: HF's rate limit: $(cut -c1-120 "$T.lb")" >&2; return 9 ;; *) return 1 ;; esac
        # (one object a line: split before each "oid")
        sed 's/"oid": *"/\n&/g' "$T.lb" > "$T.lo"
        while read -r p oid sz z; do
            l=$(grep "\"oid\": *\"$oid\"" "$T.lo" | head -1)
            href=$(printf '%s' "$l" | grep -o '"upload": *{ *"href": *"[^"]*"' | sed 's/.*"href": *"//; s/"$//')
            if [ -n "$href" ]; then
                curl -sf -m 3600 --retry 3 -X PUT -T "$z" "$href" -o /dev/null || continue
                vref=$(printf '%s' "$l" | grep -o '"verify": *{ *"href": *"[^"]*"' | sed 's/.*"href": *"//; s/"$//')
                [ -z "$vref" ] || { api lfs-verify; curl -sf -m 120 -H @"$H" -H 'Content-Type: application/vnd.git-lfs+json' \
                    -d "{\"oid\":\"$oid\",\"size\":$sz}" "$vref" -o /dev/null; } || continue
            fi
            echo "$p $oid $sz" >> "$T.done"
        done < "$obf"
        rm -f "$obf"
    done
    # (the chunk rewritten: a blob sent or already there "PATH OID SIZE" (dropped when the repo has it); else left "@b")
    awk -v D="$T.done" 'BEGIN { while ((getline l < D) > 0) { split(l, f, " "); s[f[1]] = l } }
        $2 == "@b" && ($1 in s) { if (s[$1] != $1) print s[$1]; next } { print }' "$1" > "$1.n" && mv "$1.n" "$1"
    rm -f "$T".z.* "$T".ob* "$T.bl" "$T.have" "$T.done" "$T.lb" "$T.lo"
    grep -q ' @b ' "$1" && return 1
    return 0
}
# (one commit of every pending path; the pending list taken by rename, so concurrent puts start a new one)
flush() {
    [ -n "$R" ] && [ -s "$D/pending" ] || return 0
    # (one uploader at a time: a flush running already takes what is pending next; HF's 128 commits an hour are shared)
    if command -v flock > /dev/null; then exec 7> "$D/flush.lock"; flock -n 7 || return 0; fi
    mv "$D/pending" "$T.c" 2>/dev/null || return 0
    # (each path once, the last write winning; then commits of COORD_CACHE_CHUNK paths (100): one commit of a build's
    # ~400 took over 10 min and could time out whole - a chunk that fails goes back to pending alone)
    # (a blob line from before staging, "PATH OID SIZE" - its upload may never have finished: HF refuses a commit naming a
    # missing LFS object, all of it - staged again, "PATH @b SHA": the LFS batch sends only what HF lacks)
    awk '$2 != "@k" && $2 != "@b" && $1 ~ /^b\// { h = $1; sub(/^.*\//, "", h); sub(/\.zst$/, "", h); $0 = $1 " @b " h }
         $2 != "@k" && $2 != "@b" && $1 ~ /^k\// { h = $1; sub(/^.*\//, "", h); $0 = $1 " @k " h }   # (an old LFS record: inline)
         { l[$1] = $0; if (!($1 in o)) { o[$1] = ++n; k[n] = $1 } } END { for (i = 1; i <= n; i++) print l[k[i]] }' "$T.c" > "$T.u"
    # (one commit a flush: a commit holds many files - its blobs went up 100 an LFS batch; COORD_CACHE_CHUNK only bounds a
    # commit's size (5000 paths))
    split -l "${COORD_CACHE_CHUNK:-5000}" "$T.u" "$T.k" || return 1
    bad=0
    for ch in "$T".k*; do
        [ $bad = 429 ] || blobs "$ch" || { [ $? = 9 ] && bad=429; }
        # (a blob: an LFS pointer ("PATH OID SIZE", blobs() wrote it; a staged one it could not send stays "PATH @b SHA" and is
        # left out); a record: a file of the commit itself, its bytes base64 from the local layer ("PATH @k KEY") - small,
        # no LFS upload, nothing for HF to verify)
        { echo "{\"key\":\"header\",\"value\":{\"summary\":\"coord cache: $(wc -l < "$ch") entries\"}}"
          while read -r p a b; do
              if [ "$a" = @k ]; then
                  [ -f "$D/k/$b" ] || continue
                  printf '{"key":"file","value":{"path":"%s","encoding":"base64","content":"%s"}}\n' "$p" "$(base64 < "$D/k/$b" | tr -d '\n')"
              elif [ "$a" != @b ]; then printf '{"key":"lfsFile","value":{"path":"%s","algo":"sha256","oid":"%s","size":%s}}\n' "$p" "$a" "$b"; fi
          done < "$ch"; } > "$T.n"
        # (no curl --retry: HF allows 128 commits a repo an hour and answers 429 with a Retry-After of up to an hour,
        # which curl would sleep out - a 429 keeps everything left pending for the next flush, at once)
        if [ $bad = 429 ]; then cat "$ch" >> "$D/pending"
        else
            api commit; code=$(curl -s -m 600 -w '%{http_code}' -H @"$H" -H 'Content-Type: application/x-ndjson' --data-binary @"$T.n" "$API/commit/main" -o "$T.r")
            case $code in
            2??) date +%s > "$D/last-commit"; grep -v ' @b ' "$ch" | cut -d' ' -f1 >> "$D/remote"; grep ' @b ' "$ch" >> "$D/pending" ;;   # (blobs not sent: next flush)
            429) cat "$ch" >> "$D/pending"; bad=429; echo "coord cache: HF's commit rate limit: $(cut -c1-120 "$T.r")" >&2 ;;
            *) cat "$ch" >> "$D/pending"; [ $bad = 0 ] && bad=1; echo "coord cache: commit HTTP $code: $(head -c 300 "$T.r" 2>/dev/null)" >&2 ;;
            esac
        fi
        rm -f "$ch"
    done
    rm -f "$T.c"
    [ $bad = 0 ] || { echo "coord cache: a commit failed; its entries kept pending" >&2; return 1; }
}
out() { if [ "${1:--}" = - ]; then cat "$2"; else cp "$2" "$1.t$$" && mv "$1.t$$" "$1"; fi; }

op=${1:-}; [ $# -gt 0 ] && shift
key=; if [ "${1:-}" = --key ]; then key=1; shift; fi
case $op in
has)
    sub=b; [ -n "$key" ] && sub=k
    grep -x '[0-9a-f]\{64\}' > "$T.in" || true
    while read -r h; do if [ -f "$D/$sub/$h" ]; then echo "$h"; else echo "$h" >> "$T.miss"; fi; done < "$T.in"
    [ -n "$R" ] && [ -s "$T.miss" ] || exit 0
    while read -r h; do rpath $sub "$h"; done < "$T.miss" | present | sed 's#.*/##; s#\.zst$##' ;;
get)
    h=${1:-}; hex "$h" || exit 2; dest=${2:--}; sub=b; [ -n "$key" ] && sub=k
    if [ -f "$D/$sub/$h" ]; then out "$dest" "$D/$sub/$h"; exit; fi
    [ -n "$R" ] || exit 1
    curl -sfL -m 3600 --retry 2 -H @"$H" "$GIT/resolve/main/$(rpath $sub "$h")" -o "$T.g" || exit 1
    if [ $sub = b ]; then
        zstd -q -d -c "$T.g" > "$T.d" && [ "$(sha256sum "$T.d" | cut -d' ' -f1)" = "$h" ] || { echo "coord cache: $h corrupt" >&2; exit 1; }
    else mv "$T.g" "$T.d"; fi
    mv "$T.d" "$D/$sub/$h.t$$" && mv "$D/$sub/$h.t$$" "$D/$sub/$h"
    out "$dest" "$D/$sub/$h" ;;
put)
    if [ -n "$key" ]; then h=${1:-}; hex "$h" || exit 2; src=${2:--}; else src=${1:--}; fi
    if [ "$src" = - ]; then cat > "$T.s"; else cp "$src" "$T.s" || exit 1; fi
    if [ -n "$key" ]; then sub=k; else sub=b; h=$(sha256sum "$T.s" | cut -d' ' -f1); fi
    mv "$T.s" "$D/$sub/$h.t$$" && mv "$D/$sub/$h.t$$" "$D/$sub/$h" || exit 1
    if [ -n "$R" ]; then
        # (staged only: no HF call a put. A put used to ask paths-info and LFS batch + verify for each blob, ~3 API calls
        # an object: one build's puts spent HF's 1000 API requests / 5 min for every user of the token, 2026-12-11.
        # flush asks once a chunk of 100: paths-info, one LFS batch of all its blobs, then the commit)
        echo "$(rpath $sub "$h") @$sub $h" >> "$D/pending"
        # (COORD_CACHE_DEFER: the record staged too, committed by the build's final flush - microbuild puts one a action)
        # (and a record commits at once only COORD_CACHE_GAP s (60) after the last commit: the rest wait for the next
        # put, a flush, or the coordinator's flush every few minutes - HF's 128 commits an hour)
        if [ $sub = k ] && [ -z "${COORD_CACHE_DEFER:-}" ] &&
           [ $(( $(date +%s) - $(cat "$D/last-commit" 2>/dev/null || echo 0) )) -ge "${COORD_CACHE_GAP:-60}" ]; then flush || exit 1; fi
    fi
    [ $sub = b ] && echo "$h"; exit 0 ;;
flush) flush ;;
calls)   # (HF API calls this cache made: the last 5 min, the last hour, by kind)
    now=$(date +%s); touch "$D/api.log"
    awk -v n=$now '{ if ($1 >= n - 300) f[$2]++; if ($1 >= n - 3600) h[$2]++ } END { for (k in h) printf "%-12s %6d / 5 min %7d / h\n", k, f[k], h[k] }' "$D/api.log"
    [ "$(wc -l < "$D/api.log")" -lt 200000 ] || { tail -n 50000 "$D/api.log" > "$D/api.t" && mv "$D/api.t" "$D/api.log"; } ;;
*) echo "usage: coord cache has [--key] | get [--key] K [FILE|-] | put [--key K] [FILE|-] | flush | calls" >&2; exit 2 ;;
esac
