"""The scheduler: every `tick` seconds it reaps finished runners, places queued jobs (priority class, then fair share
across owners, then age; a host that has the job's build first, then the cheapest), rents for the jobs no host took
(within the caps), and destroys idle instances. All state is in the database: a restart re-adopts the running jobs by
their recorded runner pid and its start time, and their exit files."""
import hashlib, json, os, re, shlex, sqlite3, subprocess, sys, time
from coordinator.common import db, ev, pstart, alive, redact
from coordinator.vast import ram_need

def jobdir(cfg, jid): return os.path.join(cfg["state_dir"], "jobs", str(jid))

def q(x): return shlex.quote(str(x))

def write_runner(cfg, j, h):
    """jobs/ID/run.sh: the job on host h, run in a session of its own (its pid recorded; cancel signals that group)."""
    s = json.loads(j["spec"]); jd = jobdir(cfg, j["id"]); out = os.path.join(jd, "out"); os.makedirs(out, exist_ok=True)
    for n, t in s.get("files", {}).items(): open(os.path.join(out, os.path.basename(n)), "w").write(t)
    json.dump(s, open(os.path.join(jd, "spec.json"), "w"), indent=1)
    vars_ = "".join(f"export {k}={q(v)}\n" for k, v in s.get("vars", {}).items() if k.replace("_", "").isalnum())
    envs = "".join(f"export {k}={q(v)}\n" for k, v in s.get("env", {}).items() if k.replace("_", "").isalnum())
    arms = s.get("arms") or [s["cmd"]]
    T = int(s["maxtime"])
    global SITE; SITE = site_of(cfg)
    L = [f"# coordinator job {j['id']} on {h['name']}", "set -u", f"export COORD_JOB={j['id']} COORD_SITE={SITE}", "t0=$(date +%s)",
         f"exec > {q(jd)}/log 2>&1 < /dev/null",
         # (the exit file is written only by the job's current runner, jobs/ID/owner its pid: a runner of an earlier attempt -
         # its host lost, the job requeued, the runner TERMed - wrote "0" from its trap after the requeue, and the next
         # attempt was taken as done rc=0 five seconds after it was placed, its result lost: job 599, 2026-12-15)
         f"echo $$ > {q(jd)}/owner",
         f"wx() {{ [ \"$(cat {q(jd)}/owner 2>/dev/null)\" = $$ ] || return 0; echo \"$1 $t0 $(date +%s)\" > {q(jd)}/exit.t.$$ && mv {q(jd)}/exit.t.$$ {q(jd)}/exit; }}",
         # (the job's phase timeline, jobs/ID/phases "NAME EPOCH" a line: where its wall went - checkout, setup, run, fetch -
         # in its record, `coord status` and `coord prof job`; "cold N" the cold compiles its run made, where the repo says how)
         f"ph() {{ echo \"$1 $(date +%s)\" >> {q(jd)}/phases; }}", f": > {q(jd)}/phases", "ph start",   # (a requeued run's own)
         # (any way out writes the exit file: an early exit - a fetch or a setup failing - left none, and the job was
         # taken for a lost runner and placed on the same host again)
         f"trap '[ -f {q(jd)}/exit ] || {{ wx ${{rc:-1}}; }}' EXIT"]
    if h["kind"] == "local":   # (a slot's share of a machine others use: [local.X] nice and cpu_quota ("400%"); a systemd
        # scope where there is one - systemd-run --scope execs in place, so the recorded pid stays the runner's)
        p = cfg["local"][h["name"]]
        if p.get("cpu_quota") or p.get("nice"):
            sc = f"systemd-run --user --scope -q -p CPUQuota={p['cpu_quota']} " if p.get("cpu_quota") else ""
            L.insert(2, f'[ -n "${{COORD_SCOPED:-}}" ] || {{ export COORD_SCOPED=1; {"" if not sc else sc.strip() + " true 2>/dev/null && exec " + sc}'
                        f'nice -n {int(p.get("nice", 0))} sh "$0"; exec nice -n {int(p.get("nice", 0))} sh "$0"; }}')
    if h["kind"] == "local" and not s.get("repo"):
        p = cfg["local"][h["name"]]
        L += [f"cd {q(s.get('cwd') or out)} || exit 1", vars_ + envs]
        if p.get("lock"): L += [f"exec 9> {q(p['lock'])}", "flock -x 9"]
        if "gpu" in p: L += [f"export CUDA_VISIBLE_DEVICES={int(p['gpu'])}"] + preflight(jd, "sh -c", p["gpu"])
        L += ["rc=0"]
        for k, a in enumerate(arms):
            if len(arms) > 1: L += [f"echo '=== arm {k}: {' '.join(a)[:200]}'"]
            L += [f"ph run{k if len(arms) > 1 else ''}", f"timeout {T} {' '.join(q(x) for x in a)} || rc=$?"]
        L += ["ph end"]
        for f in s.get("fetch", []):   # (the files to bring back: into out/, as from an instance)
            L += [f"mkdir -p {q(out)}/\"$(dirname {q(f)})\" && cp {q(f)} {q(out)}/{q(f)} || echo 'coord: no {f}'"]
    else:   # (an instance over ssh; or a local slot with a repo: the same steps, run here, in a checkout of the state dir)
        repo = cfg["repos"].get(s.get("repo") or "", {})
        if h["kind"] == "local":
            p = cfg["local"][h["name"]]
            if p.get("lock"): L += [f"exec 9> {q(p['lock'])}", "flock -x 9"]
            if "gpu" in p: L += [f"export CUDA_VISIBLE_DEVICES={int(p['gpu'])}"] + preflight(jd, "sh -c", p["gpu"])
            W = os.path.join(cfg["state_dir"], "w", f"{s.get('repo')}-{s['sha'][:12]}")
            R = "sh -c"; s = dict(s, secrets=[])   # (a local job reads the site's files itself)
            # (the repo's local_setup / local_pre / local_post / local_env here: the instance ones assume an image's paths)
            repo = {"url": repo.get("url"), "setup": repo.get("local_setup", ""), "pre": repo.get("local_pre", ""),
                    "post": repo.get("local_post", ""), "env": repo.get("local_env", {}), "cold_count": repo.get("local_cold_count", "")}
            L += [f"mkdir -p {q(os.path.dirname(W))}", f"exec 8> {q(W)}.lock", "flock -x 8"]   # (one setup at a time)
        else:
            name = h["name"].split(":", 1)[1]
            S = os.path.join(cfg["state_dir"], "vast", name, "ssh")
            W = f"/root/w/{s.get('repo') or 'job'}-{(s.get('sha') or str(j['id']))[:12]}"
            R = f"sh {q(S)}"
        # (a secret is a file of this job's, DEST.ID, and DEST a link to it: its cleanup removes only its own)
        jid = j["id"]
        unsec = "; ".join(f'rm -f {cfg["secrets"][n]["dest"]}.{jid}; [ "$(readlink {cfg["secrets"][n]["dest"]})" = {cfg["secrets"][n]["dest"]}.{jid} ] && rm -f {cfg["secrets"][n]["dest"]}'
                          for n in s.get("secrets", []))
        # (an instance's /root after the job: what the job made there - top-level names not there before it, but the checkout
        # dir w, the shipped mcc and the kernel cache - removed, unless --keep-files or --keep-warm (its owner's next job wants
        # them). Ink job 1357 failed in 10 s on a full disk: job 1352 had filled q3's 40 GB, 2026-12-19)
        P_ = f"/root/.coord-pre.{jid}"
        kr = "|".join(["w", "cache", "mcc", "mcc-*", "mcc.rev", ".coord-pre.*"] + [x for x in cfg["vast"].get("keep_root") or [] if re.fullmatch(r"[A-Za-z0-9._*-]+", x)])
        clean = (f'[ -f {P_} ] && {{ for e_ in /root/* /root/.[!.]*; do [ -e "$e_" ] || continue; b_=${{e_##*/}}; case $b_ in {kr}) continue;; esac; '
                 f'grep -qxF "$b_" {P_} || rm -rf "$e_"; done; rm -f {P_}; }}; true') if h["kind"] == "vast" and not s.get("keepfiles") and not s.get("keepwarm") else ""
        # (and its free disk after that, in KB, jobs/ID/diskfree: finish() keeps it on the host; fits() reuses it for a job only with room)
        dfl = f"{R} 'df -Pk /root' < /dev/null 2>/dev/null | awk 'NR==2{{print $4}}' > {q(jd)}/diskfree" if h["kind"] == "vast" else ""
        down = "; ".join(x for x in ((kill_jobs(jid) if h["kind"] == "vast" else ""), unsec, clean) if x)
        # (rc starts as 255 - not run, the host's fault: requeued - and is 0 only from the moment the job's own command runs: an
        # early end (ssh refused, a step not reaching the host) recorded "done rc=0" with nothing run, job 169, 2026-12-13)
        L += [f"cd {q(out)} || exit 1", "rc=255",
              # (however the runner ends - done, failed, cancelled (SIGTERM): the job's processes there killed, its secrets gone)
              # (a function, not a trap's quoted text - its quoting nested in the trap's broke the script; and the exit file the
              # first trap wrote: a second EXIT trap replaces the first)
              (f"down() {{ {R} {q(down if R != 'sh -c' else unsec)} < /dev/null; {dfl + '; ' if dfl else ''}[ -f {q(jd)}/exit ] || {{ wx ${{rc:-1}}; }}; }}\n"
               "trap 'down; exit $rc' EXIT INT TERM") if (down if R != "sh -c" else unsec) else "",
              f"echo \"coord: job {j['id']} on {h['name']}\""] + (preflight(jd, R) + fresh(jd, R) if h["kind"] == "vast" else [])
        if clean: L += [f"{R} {q(f'ls -A /root/ > {P_}')} < /dev/null || true"]   # (what /root held before the job)
        for n in s.get("secrets", []):   # (over ssh's stdin into a 600 file: never a command line, env or API body)
            sc = cfg["secrets"][n]; f = os.path.expanduser(sc["file"])
            put = f"umask 077; cat > {sc['dest']}.{jid} && ln -sfn {sc['dest']}.{jid} {sc['dest']}"
            if sc.get("format") == "bearer-header":
                L += [f"{{ printf 'Authorization: Bearer '; cat {q(f)}; echo; }} | {R} \"{put}\" || exit 1"]
            else: L += [f"{R} \"{put}\" < {q(f)} || exit 1"]
        pre = f"export COORD_JOB={j['id']} COORD_SITE={SITE}; " + vars_.replace("\n", "; ")
        if s.get("repo"):
            L += ["ph checkout", f"{R} \"mkdir -p {os.path.dirname(W)} && [ -d {W}/.git ] || {{ rm -rf {W}.t && git init -q {W}.t && cd {W}.t && "
                  f"git fetch -q --depth 1 {repo['url']} {s['sha']} && git checkout -q FETCH_HEAD && cd / && mv {W}.t {W}; }}\""
                  " < /dev/null || { r_=$?; [ $r_ = 255 ] && { echo 'coord: the host did not answer'; rc=255; exit 1; }; echo 'coord: the commit did not fetch (pushed?)'; rc=1; exit 1; }"]
            # (the job's mcc from this machine's install, zstd'd (~6 MB of 24), when the instance has not got it: a pod built it from
            # source (podmcc.sh) on the GPU's clock - minutes, and b864a48 did not build there at all, 2026-12-13. Small compressed
            # code desk->instance is allowed (the user, 2026-12-13); setup then finds /root/mcc.rev = MCC and builds nothing)
            mrev = (s.get("vars") or {}).get("MCC", "")
            md = os.path.expanduser(cfg.get("ship", {}).get("mcc_dir", "~/.local/mcc-{rev}").format(rev=mrev)) if mrev else ""
            # ([ship] release_url, e.g. ".../releases/download/mcc-{rev}/mcc-{rev}-linux-x64.tar.zst": the instance fetches the
            # rev's release build first - a CDN, not this machine's ~130 KB/s uplink - checked against URL.sha256; a rev not
            # released, or a mismatch, falls back to the ship from here)
            rel = cfg.get("ship", {}).get("release_url", "").format(rev=mrev) if mrev else ""
            local = bool(md) and os.path.isfile(os.path.join(md, "mcc"))
            if h["kind"] == "vast" and repo.get("ship_mcc") and re.fullmatch(r"[0-9a-f]{7,40}", mrev) and (local or rel):
                chk = f'[ "$(cat /usr/VERSION 2>/dev/null)" = {mrev} ] || [ "$(cat /root/mcc.rev 2>/dev/null)" = {mrev} ]'
                unp = (f'rm -rf /root/mcc-{mrev}.t && mkdir -p /root/mcc-{mrev}.t && zstd -q -d | tar -C /root/mcc-{mrev}.t -xf - && '
                       f'rm -rf /root/mcc-{mrev} && mv /root/mcc-{mrev}.t/{os.path.basename(md)} /root/mcc-{mrev} && rm -rf /root/mcc-{mrev}.t && '
                       f'ln -sfn /root/mcc-{mrev}/mcc /root/mcc && echo {mrev} > /root/mcc.rev')
                # (the archive made once per rev and kept, at zstd -19: the ship is the transfer, ~130 KB/s from here - 5.5 MB took
                # 42 s a job; and without linux-x64/ext where the image has it (/usr/linux-x64/ext, what podmcc.sh uses too):
                # 2.95 MB. Linked to the image's after unpacking)
                sd = os.path.join(cfg["state_dir"], "ship"); os.makedirs(sd, exist_ok=True)
                A = os.path.join(sd, f"mcc-{mrev}"); bn = os.path.basename(md)
                mk = (f"mk_() {{ [ -s \"$1\" ] || {{ tar -C {q(os.path.dirname(md))} -chf - $2 {q(bn)} | nice -n 19 zstd -q -T2 -19 --long=27 > \"$1.$$\" && mv \"$1.$$\" \"$1\"; }}; }}")
                unpx = unp.replace("zstd -q -d |", "zstd -q -d --long=27 |").replace(
                    f"mv /root/mcc-{mrev}.t/{bn} /root/mcc-{mrev} &&",
                    f"mv /root/mcc-{mrev}.t/{bn} /root/mcc-{mrev} && {{ [ ! -d /root/mcc-{mrev}/linux-x64 ] || [ -e /root/mcc-{mrev}/linux-x64/ext ] || ln -s /usr/linux-x64/ext /root/mcc-{mrev}/linux-x64/ext; }} &&")
                fromrel = ""
                if rel:
                    unpr = unpx.replace(f"/root/mcc-{mrev}.t/{bn} ", f"/root/mcc-{mrev}.t/mcc-{mrev} ")
                    f_ = f"/root/mcc-{mrev}.rel"
                    get = (f"curl -sfL --retry 2 -m 300 -o {f_} {q(rel)} && s_=$(curl -sfL --retry 2 -m 60 {q(rel + '.sha256')} | cut -d' ' -f1) && "
                           f"[ -n \"$s_\" ] && [ \"$(sha256sum {f_} | cut -d' ' -f1)\" = \"$s_\" ] && {{ {unpr}; }} < {f_}; r_=$?; rm -f {f_}; exit $r_")
                    fromrel = (f"if {R} {q(get)} < /dev/null; then echo \"coord: mcc {mrev} from its release ($(( $(date +%s) - t_ )) s)\"; "
                               + ("el" if local else "else echo 'coord: mcc release fetch failed: setup builds it'; fi; ") )
                ship = (f"{mk}; if {R} 'test -d /usr/linux-x64/ext' < /dev/null; then a_={q(A + '.noext.tar.zst')}; mk_ \"$a_\" --exclude={q(bn + '/linux-x64/ext')}; "
                        f"else a_={q(A + '.tar.zst')}; mk_ \"$a_\" ''; fi; "
                        f"{R} {q(unpx)} < \"$a_\" "
                        f"&& echo \"coord: mcc {mrev} shipped ($(( $(date +%s) - t_ )) s)\" || echo 'coord: mcc ship failed: setup builds it'") if local else ""
                body = (fromrel + (f"if true; then {ship}; fi; " if rel else f"{ship}; ")) if local else fromrel
                L += ["ph ship", f"if ! {R} {q(chk)} < /dev/null; then t_=$(date +%s); {body}fi"]
            # (the pinned submodule (nwc_dir, e.g. mega's third_party/nwc) checked against the commit's pin before setup and
            # after it, and the two shas logged: a submodule not at its pin - an earlier or interrupted fetch in a reused
            # instance's checkout - fetched again and rebuilt (.coord-ready dropped); still not at its pin after setup: refused.
            # aab4, 2026-12-14: train results on reused instances were suspected of a stale nwc - the log now says which ran)
            sub = (repo.get("nwc_dir") or "").strip("/")
            if sub:
                su = repo.get("nwc_url") or cfg["repos"].get("nwc", {}).get("url", "")
                fix = (f'p_=$(git rev-parse HEAD:{sub}) && h_=$(git -C {sub} rev-parse HEAD 2>/dev/null); '
                       f'if [ "$h_" != "$p_" ]; then [ -e {sub}/Makefile ] && echo "coord: {sub} at $h_, its pin $p_: fetched again"; '
                       f'rm -rf {sub} .coord-ready && git init -q {sub} && git -C {sub} fetch -q --depth 1 {su} $p_ && git -C {sub} checkout -q FETCH_HEAD; fi')
                chk = (f'p_=$(git rev-parse HEAD:{sub}) && h_=$(git -C {sub} rev-parse HEAD 2>/dev/null); '
                       f'echo "coord: repo $(git rev-parse HEAD), {sub} $h_ (pin $p_)"; [ "$h_" = "$p_" ] || {{ echo "coord: {sub} is not at its pin: refused"; exit 1; }}')
                L += ["ph pin", f"{R} {q(f'cd {W} && {{ {fix}; }} && {chk}')} < /dev/null || {{ r_=$?; [ $r_ = 255 ] && {{ echo 'coord: the host did not answer (pin)'; rc=255; exit 1; }}; rc=1; exit 1; }}"]
            else: L += [f"{R} {q(f'cd {W} && echo "coord: repo $(git rev-parse HEAD)"')} < /dev/null || true"]
            setup = repo.get("setup")
            if setup:
                # (.coord-ready holds the hash of the -v variables setup ran with: other ones - a new MCC - run it again; jobs
                # 95/96 with -v MCC=a8bb7ae ran on the checkout an earlier MCC had set up, its mcc and binaries, 2026-12-11)
                vh = vhash(s)
                L += ["ph setup", f"{R} {q(f'cd {W} && {pre} [ \"$(cat .coord-ready 2>/dev/null)\" = {vh} ] || {{ rm -f .coord-ready; ( {setup} ) > {W}.setup.log 2>&1 && echo {vh} > .coord-ready; }} || {{ tail -20 {W}.setup.log; exit 1; }}')}"
                      " < /dev/null || { r_=$?; [ $r_ = 255 ] && { echo 'coord: the host did not answer (setup)'; rc=255; exit 1; }; echo 'coord: setup failed'; rc=1; exit 1; }"]
                if sub: L += [f"{R} {q(f'cd {W} && {chk}')} < /dev/null || {{ rc=1; exit 1; }}"]
        else: L += [f"{R} 'mkdir -p {W}' < /dev/null || {{ echo 'coord: the host did not answer'; rc=255; exit 1; }}"]
        # (a step that did not reach the host fails the job as the host's (255: requeued), not run on: a job whose files never
        # arrived ran nothing and was recorded done rc=0, 2026-12-13)
        for n in s.get("files", {}): L += [f"{R} 'cat > {W}/{os.path.basename(n)}' < {q(os.path.basename(n))} || {{ echo 'coord: {os.path.basename(n)} did not reach the host'; rc=255; exit 1; }}"]
        hpre, hpost = repo.get("pre"), repo.get("post")
        if hpre: L += ["ph pre", f"{R} {q(f'cd {W} && {pre} {hpre}')} < /dev/null"]
        renv = "".join(f"export {k}={v}\n" for k, v in repo.get("env", {}).items() if k.replace("_", "").isalnum())
        cenv = f"export COORD_JOB={j['id']} COORD_SITE={SITE}; " + (vars_ + renv + envs).replace("\n", "; ")   # (the repo's env values are shell words: $VARS expand there)
        # (cold compiles: the repo's cold_count - a command printing a count, e.g. its kernel cache's files - before and after
        # the run; compiling on a rented GPU's clock is the waste the low-GPU alert sees, this says how much of it was that)
        cc = repo.get("cold_count")
        if cc: L += [f"c0_=$({R} {q(f'cd {W} && {cenv} {cc}')} < /dev/null 2>/dev/null | tail -1)"]
        L += ["rc=0"]   # (the job's command runs from here: its exit code is the job's)
        for k, a in enumerate(arms):
            if len(arms) > 1: L += [f"echo '=== arm {k}: {' '.join(a)[:200]}'"]
            cmd = " ".join(q(x) for x in a)
            L += [f"ph run{k if len(arms) > 1 else ''}", f"{R} {q(f'cd {W} && {cenv} timeout {T} {cmd}')} < /dev/null || rc=$?"]
        if cc: L += [f"c1_=$({R} {q(f'cd {W} && {cenv} {cc}')} < /dev/null 2>/dev/null | tail -1)",
                     'case "$c0_$c1_" in *[!0-9]*|"") ;; *) ph "cold $((c1_ - c0_))" ;; esac']
        L += ["ph fetch"]
        for f in s.get("fetch", []):
            L += [f"mkdir -p \"$(dirname {q(f)})\" && {R} {q(f'cat {W}/{f}')} < /dev/null > {q(f)} || echo 'coord: no {f}'"]
        if hpost: L += ["ph post", f"{R} {q(f'cd {W} && {pre} {hpost}')} < /dev/null"]
        if clean: L += ["ph clean", f"{R} {q(clean)} < /dev/null"]   # (before the exit file: finish() sees the disk after it)
        if dfl: L += [dfl]
    L += ["ph end" if s.get("repo") or h["kind"] != "local" else "", f"wx $rc"]
    open(os.path.join(jd, "run.sh"), "w").write("\n".join(x for x in L if x) + "\n")
    for f in ("exit", "owner", "diskfree"):   # (an earlier attempt's: not this one's result; and its runner no longer the owner)
        try: os.remove(os.path.join(jd, f))
        except FileNotFoundError: pass
    p = subprocess.Popen(["sh", os.path.join(jd, "run.sh")], start_new_session=True, stdin=subprocess.DEVNULL,
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return p.pid

PREFLIGHT = os.path.join(os.path.dirname(os.path.realpath(__file__)), "preflight.sh")
UNHEALTHY = 197   # (a runner's exit code: the host's preflight refused it; the job goes back to the queue)

# (every command a job runs on an instance carries COORD_JOB=ID in its environment: its processes are found by it - a
# cancelled job's training kept running on q5 after the runner was killed, the next job found the GPU full and its secret
# deleted by the first one's cleanup, 2026-12-13)
# (and COORD_SITE: this site's token, from its state directory. A kill takes only processes carrying this site's token -
# job ONLY's, or every job's of this site - never any COORD_JOB= process: a test's fake instance, the desk itself, killed
# five live jobs' runners there with kill -9, 2026-12-15)
SITE = ""
def site_of(cfg):
    import hashlib
    return hashlib.sha1(os.path.realpath(cfg["state_dir"]).encode()).hexdigest()[:12]

def kill_jobs(only=None):   # (a remote shell line: kill the processes of job ONLY, or of every job of this site)
    assert SITE, "kill_jobs before the site is known"
    m = f'grep -qx COORD_JOB={only}' if only else 'grep -q ^COORD_JOB='
    return (f'for p in /proc/[0-9]*; do e_=$( {{ tr "\\0" "\\n" < $p/environ; }} 2>/dev/null); '
            f'printf "%s\\n" "$e_" | grep -qx COORD_SITE={SITE} && printf "%s\\n" "$e_" | {m} && kill -9 ${{p#/proc/}} 2>/dev/null; done; true')

def fresh(jd, R):
    """the runner's lines, before a job on an instance: any earlier job's processes there killed, then the GPUs' memory
    under 1 GB within 90 s - else the host is refused (UNHEALTHY: the job requeued) with the reason in jobs/ID/preflight"""
    w = ('i=0; while :; do u=$(nvidia-smi --query-gpu=memory.used --format=csv,noheader,nounits 2>/dev/null | sort -n | tail -1); '
         '[ "${u:-0}" -lt 1024 ] && break; i=$((i+1)); [ $i -ge 45 ] && { echo "preflight: refused: the GPU still holds ${u} MiB after earlier jobs were killed"; exit 3; }; sleep 2; done')
    return [f"{R} {q(kill_jobs() + '; ' + w)} < /dev/null >> {q(jd)}/preflight 2>&1; if [ $? = 3 ]; then tail -1 {q(jd)}/preflight; "
            f"wx {UNHEALTHY}; exit 0; fi"]

def preflight(jd, R, gpu=""):
    """the runner's lines that run preflight.sh on the host (R: how to run a command there) before the job: refused, the
    runner exits UNHEALTHY, the reason in jobs/ID/preflight"""
    # (to a file there first: an image's sh may have no -s - mbox's has none)
    run = f"{R} {q(f'cat > /tmp/coord-preflight.sh && sh /tmp/coord-preflight.sh {gpu}')} < {q(PREFLIGHT)}" if R != "sh -c" else f"sh {q(PREFLIGHT)} {gpu}"
    return [f"{run} > {q(jd)}/preflight 2>&1; if [ $? = 3 ]; then cat {q(jd)}/preflight; "
            f"wx {UNHEALTHY}; exit 0; fi"]

def unhealthy(cfg, c, h, why):
    """a host whose preflight refused: a local slot is handed nothing until `coord heal` (or a reboot); an instance is
    destroyed and its machine blacklisted (scale)"""
    info = json.loads(h["info"] or "{}"); info["health"] = why[:300]; info["health_t"] = time.time()
    c.execute("UPDATE hosts SET state=?, job=NULL, info=? WHERE name=?",
              ("unhealthy" if h["kind"] == "local" else "lost", json.dumps(info), h["name"]))
    ev(c, f"UNHEALTHY: {why[:200]}", host=h["name"])

def gpus(cfg, s):
    """the GPU names a job may run on: its own (-g), else target_gpus for --target, else default_gpus (the cheap sm_120
    cards) while its memory fits cheap_gb, else any (None). A kind cannot name a GPU: only the job."""
    V = cfg["vast"]
    if s.get("gpu"): return list(s["gpu"])
    if s.get("target") and V.get("target_gpus"): return list(V["target_gpus"])
    if float(s.get("vram") or 0) <= V.get("cheap_gb", 16) and V.get("default_gpus"): return list(V["default_gpus"])
    if float(s.get("vram") or 0) <= V.get("mid_gb", 24) and V.get("mid_gpus"): return list(V["mid_gpus"])
    return None

def fallback(cfg, s):   # (the cards a default-GPU job may take when no default offer passes: [vast] fallback_gpus)
    V = cfg["vast"]
    if s.get("gpu") or s.get("target") or float(s.get("vram") or 0) > V.get("cheap_gb", 16): return None
    return list(V.get("fallback_gpus") or []) or None

def longjob(cfg, s):   # (over [vast] ondemand_over_s, or -t 0 - no limit - or --resume: on-demand)
    t = int(s.get("maxtime") if s.get("maxtime") is not None else 1800)
    return t == 0 or bool(s.get("resume")) or t > cfg["vast"].get("ondemand_over_s", 3600)

def vram_ok(gb, mib):   # (-M GB against a card's MiB, as the renter's filter has it: a "16 GB" card reports 16311 MiB)
    return float(gb or 0) * 1024 * VRAM_SLACK <= float(mib or 1e9)

VRAM_SLACK = 0.97

def fits(cfg, s, h):
    if h["state"] != "idle": return False
    if s["where"] == "local":
        return h["kind"] == "local" and s["kind"] in cfg["local"].get(h["name"], {}).get("kinds", [])
    if h["kind"] != "vast": return False
    info = json.loads(h["info"] or "{}")
    # (the same cards the renter may rent for it: its GPUs, and for a default-card job the fallback ones - a PRO 4000 rented
    # as the fallback and then refused here was rented again every 2 min for job 179, 2026-12-13)
    g = gpus(cfg, s)
    if g and info.get("gpu") not in g + (fallback(cfg, s) or []): return False
    if int(s.get("ngpu") or 1) != int(info.get("num_gpus") or 1): return False
    if not vram_ok(s.get("vram"), info.get("gpu_ram")): return False
    if not set(s.get("require") or []) <= set(info.get("tags") or []): return False
    if float(s.get("disk") or 0) > float(info.get("disk") or 1e9): return False   # (--disk: an instance with less is not its)
    if float(s.get("pcie_bw") or 0) > float(info.get("pcie_bw") or 0): return False   # (--pcie: a slower link is not its)
    # (-R: the host RAM the renter would ask for it - an instance rented for another job has what that job asked: job 1375's
    # -R 192 ran on a 123 GB PRO 6000 rented for a job without -R, and its arm was OOM-killed, 2026-12-19. One recorded before
    # cpu_ram was kept: taken only by jobs within [vast.filters] ram_gb, what every rent asks)
    dm = float(s.get("down_mbps") or 0)   # (--down: the advertised download, and the measured one where there is one)
    if dm > 0 and (float(info.get("inet_down") or 0) < dm or float(info.get("down_meas") if info.get("down_meas") is not None else dm) < dm * float(cfg["vast"].get("speed_frac", 0.5))): return False
    F = cfg["vast"]["filters"]; rn = ram_need(F, s.get("ram"))
    if rn > float(F.get("ram_gb") or 0):
        if info.get("cpu_ram") is None or float(info["cpu_ram"]) < rn * 1024: return False
    if info.get("disk_free_gb") is not None:   # (free disk after its last job: room for this one - its --disk, else [vast] disk_gb, times
        # [vast] reuse_free_frac (0.5: a fresh instance has its image on it too), at least reuse_min_free_gb (5))
        V = cfg["vast"]
        need = max(float(V.get("reuse_min_free_gb", 5)), float(s.get("disk") or V.get("disk_gb") or 0) * float(V.get("reuse_free_frac", 0.5)))
        if float(info["disk_free_gb"]) < need: return False
    if (s.get("ondemand") or longjob(cfg, s)) and info.get("bid"):
        return False   # (preempted once, or a long job: on-demand instances only)
    return True

def vhash(s):   # (a job's -v variables, as setup sees them: the setup it needs, with its repo and sha)
    return hashlib.sha256(json.dumps(sorted((s.get("vars") or {}).items())).encode()).hexdigest()[:12]

def bkey(s): return f'{s.get("repo")}@{s.get("sha")}#{vhash(s)}'   # (a host's builds: set up for exactly this)

def finish(cfg, c, j, rc, t0, t1, state=None):
    jd = jobdir(cfg, j["id"]); s = json.loads(j["spec"]); os.makedirs(jd, exist_ok=True)
    h = c.execute("SELECT * FROM hosts WHERE name=?", (j["host"],)).fetchone()
    cost = (h["rate"] if h else 0) * max(t1 - t0, 0) / 3600
    outs = {}
    for root, _, fs in os.walk(os.path.join(jd, "out")):
        for f in fs:
            p = os.path.join(root, f)
            if os.path.basename(f) in s.get("files", {}): continue
            outs[os.path.relpath(p, os.path.join(jd, "out"))] = hashlib.sha256(open(p, "rb").read()).hexdigest()
    info = json.loads(h["info"] or "{}") if h else {}
    rec = {"id": j["id"], "owner": j["owner"], "kind": j["kind"], "repo": s.get("repo"), "sha": s.get("sha"),
           "vars": s.get("vars"), "env": redact(s.get("env", {})), "host": j["host"], "gpu": info.get("gpu") or (h["type"] if h else None),
           "machine": info.get("machine"), "driver": info.get("driver"), "rc": rc, "wall": t1 - t0, "cost": cost,
           "outputs": outs}
    ph, cold = phases(jd)
    if ph: rec["phases"] = ph
    if cold is not None: rec["cold"] = cold
    json.dump(rec, open(os.path.join(jd, "record.json"), "w"), indent=1)
    st = state or ("done" if rc == 0 else "failed")
    c.execute("UPDATE jobs SET state=?, rc=?, ended=?, cost=?, record=? WHERE id=?", (st, rc, t1, cost, json.dumps(rec), j["id"]))
    if h:
        key = bkey(s)
        b = h["builds"] if not s.get("sha") or key in h["builds"].split() else (h["builds"] + " " + key).strip()
        c.execute("UPDATE hosts SET state=CASE WHEN state='busy' THEN 'idle' WHEN state='busydrain' THEN 'draining' ELSE state END, job=NULL, used=?, builds=? WHERE name=?",
                  (time.time(), b, h["name"]))
        if s.get("keepwarm") and h["kind"] == "vast":   # (submit --keep-warm: kept for its owner's next job, not the idle limit)
            hi = json.loads(h["info"] or "{}"); hi.update(keep_until=time.time() + 60 * s["keepwarm"], keep_owner=j["owner"])
            c.execute("UPDATE hosts SET info=? WHERE name=?", (json.dumps(hi), h["name"]))
        try: fk = int(open(os.path.join(jd, "diskfree")).read().split()[0])
        except (OSError, ValueError, IndexError): fk = None
        if fk is not None and h["kind"] == "vast":   # (the instance's free disk after the job: fits() reads it)
            r_ = c.execute("SELECT info FROM hosts WHERE name=?", (h["name"],)).fetchone()
            hi = json.loads((r_[0] if r_ else None) or "{}"); hi.update(disk_free_gb=round(fk * 1024 / 1e9, 1), disk_free_t=time.time())
            c.execute("UPDATE hosts SET info=? WHERE name=?", (json.dumps(hi), h["name"]))
    dd = os.path.join(cfg["state_dir"], "done", j["owner"]); os.makedirs(dd, exist_ok=True)
    open(os.path.join(dd, str(j["id"])), "w").write(f"{st} {rc} {jd}/out\n")
    ev(c, f"{st} rc={rc} ${cost:.3f}" + (f" ({phase_line(ph)})" if ph else ""), j["id"], j["host"])
    # (many cold compiles on a rented GPU: the owner flagged, as for low GPU use - seed the job's cache, or compile first
    # on a CPU host; [insight] cold_flag, default 200 kernels)
    lim = cfg.get("insight", {}).get("cold_flag", 200)
    if cold is not None and cold >= lim and h and h["kind"] == "vast":
        ev(c, f"{cold} cold compiles on a rented GPU ({info.get('gpu') or h['type']}, ${cost:.3f})", j["id"], j["host"])
        fd = os.path.join(cfg["state_dir"], "flags", j["owner"] or "unknown"); os.makedirs(fd, exist_ok=True)
        fp = os.path.join(fd, f"{j['id']}.cold")
        if not os.path.exists(fp):
            open(fp, "w").write(f"{time.strftime('%Y-%m-%d %H:%M')} job {j['id']} on {j['host']}: {cold} cold compiles on a rented GPU "
                                f"({phase_line(ph)}) - seed its kernel cache or compile on a CPU host first\n")

def phases(jd):
    """jobs/ID/phases: [[name, seconds], ...] in order (each phase to the next mark), and the cold compile count or None"""
    try: ls = [l.split() for l in open(os.path.join(jd, "phases"))]
    except OSError: return [], None
    cold = None; marks = []
    for p in ls:
        if len(p) == 3 and p[0] == "cold" and p[1].lstrip("-").isdigit(): cold = int(p[1])
        elif len(p) == 2 and p[1].isdigit(): marks.append((p[0], int(p[1])))
    out = [[a[0], b[1] - a[1]] for a, b in zip(marks, marks[1:]) if a[0] != "end"]
    return out, cold

def phase_line(ph):
    """[[name, s], ...] -> "start 3 s, checkout 2 s, setup 41 s, run 300 s" (phases of 0 s left out)"""
    return ", ".join(f"{n} {s} s" for n, s in ph if s > 0)

def reap(cfg, c, vs):
    for j in c.execute("SELECT * FROM jobs WHERE state IN ('running','cancelling')").fetchall():
        ef = os.path.join(jobdir(cfg, j["id"]), "exit")
        h = c.execute("SELECT * FROM hosts WHERE name=?", (j["host"],)).fetchone()
        lost = h and h["kind"] == "vast" and vs is not None and h["name"].split(":", 1)[1] not in \
            {n for n, v in vs.items() if v[0] in ("running", "loading")}
        if os.path.exists(ef) and not (lost and j["state"] == "running"):
            rc, t0, t1 = (int(x) for x in open(ef).read().split())
            if rc == 255 and h and h["kind"] == "vast" and j["state"] == "running" and (vs is None or time.time() - os.path.getmtime(ef) < 90):
                continue   # (decided on vast's view, up to 90 s on: an outbid instance stopped drops ssh before vast's 30 s
                # poll shows it - jobs 76, 105, 115 on interruptible 5090s were taken as ssh failures: their machines
                # banned, re-rented interruptible, 2026-12-11. A stopped one is lost (below: preempted -> on-demand))
            res = bool(json.loads(j["spec"]).get("resume")) and j["tries"] < cfg["vast"].get("max_resumes", 50)
            if rc == 255 and h and h["kind"] == "vast" and j["state"] == "running" and (j["tries"] < 2 or res):
                # (ssh's own failure - the instance refused or dropped the connection: the host's fault, not the job's;
                # requeued, the host taken as lost and destroyed)
                os.remove(ef)
                hi = json.loads(h["info"] or "{}"); hi.update(lost="ssh", lost_t=time.time(), lost_job=j["id"])
                c.execute("UPDATE jobs SET state='queued', host=NULL, tries=tries+1, created=created-86400 WHERE id=?", (j["id"],))
                c.execute("UPDATE hosts SET state='lost', job=NULL, preempts=preempts+1, info=? WHERE name=?", (json.dumps(hi), h["name"]))
                # (--resume: requeued as often as it is lost, same spec - env, GPUs, CMD - up to [vast] max_resumes (50); its CMD
                # resumes from its own checkpoint)
                ev(c, f"LOST mid-job: ssh failed (job {j['id']})", j["id"], h["name"]); continue
            if rc == UNHEALTHY and h and j["state"] == "running":
                try: why = [l for l in open(os.path.join(jobdir(cfg, j["id"]), "preflight")).read().splitlines() if "refused" in l][-1]
                except Exception: why = "preflight refused"
                unhealthy(cfg, c, h, why.replace("preflight: refused: ", ""))
                os.remove(ef)
                c.execute("UPDATE jobs SET state='queued', host=NULL, created=created-86400 WHERE id=?", (j["id"],))
                ev(c, "host unhealthy: requeued", j["id"], j["host"]); continue
            finish(cfg, c, j, rc, t0, t1, "cancelled" if j["state"] == "cancelling" else None)
        elif lost or not alive(j["pid"], j["pstart"]):
            # (the host preempted or gone, or the runner killed: the job goes back to the head of the queue, twice at most)
            if alive(j["pid"], j["pstart"]):
                try: os.killpg(j["pid"], 15)
                except ProcessLookupError: pass
            why = vs.get(h["name"].split(":", 1)[1], ("gone",))[0] if lost and h else None
            if why == "preempted" and j["state"] == "running":
                # (outbid on an interruptible instance: not the job's fault, so not one of its tries; its next placement is
                # an on-demand instance of the same GPU class, which cannot be outbid)
                sp = json.loads(j["spec"]); sp["ondemand"] = True
                c.execute("UPDATE jobs SET state='queued', host=NULL, spec=?, created=created-86400 WHERE id=?", (json.dumps(sp), j["id"]))
                ev(c, "host preempted: requeued for an on-demand instance", j["id"], j["host"])
                try: os.remove(os.path.join(jobdir(cfg, j["id"]), "exit"))
                except FileNotFoundError: pass
            elif (j["tries"] < 2 or (json.loads(j["spec"]).get("resume") and j["tries"] < cfg["vast"].get("max_resumes", 50))) and j["state"] == "running":
                c.execute("UPDATE jobs SET state='queued', host=NULL, tries=tries+1, created=created-86400 WHERE id=?", (j["id"],))
                ev(c, "host lost: requeued" if lost else "runner lost: requeued", j["id"], j["host"])
            else: finish(cfg, c, j, -1, j["started"] or time.time(), time.time(), "cancelled" if j["state"] == "cancelling" else "failed")
            if h:
                if lost:   # (why, for the ban and the alert: offline - the machine dropped - or preempted, exited, gone)
                    hi = json.loads(h["info"] or "{}"); hi["lost"] = vs.get(h["name"].split(":", 1)[1], ("gone",))[0]; hi["lost_t"] = time.time(); hi["lost_job"] = j["id"]
                    vi = (vs.get(h["name"].split(":", 1)[1]) or (None, None, {}))[2] or {}   # (vast's own word, kept: it is gone once destroyed)
                    hi["vast_status"] = {k: vi.get(k) for k in ("actual_status", "intended_status", "cur_state", "status_msg", "machine_id", "host_id", "cpu_ram", "disk_space", "is_bid")}
                    c.execute("UPDATE hosts SET state='lost', job=NULL, preempts=preempts+1, info=? WHERE name=?", (json.dumps(hi), h["name"]))
                    vst = hi["vast_status"]
                    ev(c, f"LOST mid-job: {hi['lost']} (job {j['id']}; vast: {vst.get('actual_status')}/{vst.get('intended_status')} "
                          f"{(vst.get('status_msg') or '')[:80]!r}, machine {vst.get('machine_id')}{', interruptible' if vst.get('is_bid') else ''})", j["id"], h["name"])
                else: c.execute("UPDATE hosts SET state='idle', job=NULL, fails=fails+1 WHERE name=?", (h["name"],))

def shape_of(cfg, s):
    """what a rental for job spec s asks (the key of BACKOFF, CAPWAIT and NOOFFER with its kind)"""
    return (tuple(gpus(cfg, s) or ()), int(s.get("ngpu") or 1), float(s.get("vram") or 0), tuple(sorted(s.get("require") or ())),
            bool(s.get("ondemand")))

def place(cfg, c):
    qd = c.execute("SELECT * FROM jobs WHERE state='queued'").fetchall()
    if not qd: return []
    run = {r["owner"]: r["n"] for r in c.execute("SELECT owner, count(*) n FROM jobs WHERE state='running' GROUP BY owner")}
    done = {r["id"] for r in c.execute("SELECT id FROM jobs WHERE state='done'")}
    bad = {r["id"] for r in c.execute("SELECT id FROM jobs WHERE state IN ('failed','cancelled')")}
    K = cfg["kinds"]; want = []
    for j in qd:   # (a job after one that failed fails too)
        if any(a in bad for a in json.loads(j["spec"]).get("after", [])):
            finish(cfg, c, j, -1, time.time(), time.time(), "failed")
    qd = [j for j in qd if all(a in done for a in json.loads(j["spec"]).get("after", []))]
    qd.sort(key=lambda j: (K.get(j["kind"], {}).get("prio", 9), run.get(j["owner"], 0), j["created"]))
    waiting = {j["kind"] for j in qd}
    # (an instance rented for a job still queued is that job's: 221, requeued, took the 5090 rented for 237, and 237 rented
    # another - two instances rented for nothing, idle until released, 2026-12-14)
    queued = {j["id"] for j in qd}
    def mine(h, jid):
        rj = json.loads(h["info"] or "{}").get("job")
        return h["kind"] != "vast" or rj in (None, jid) or rj not in queued
    # (a full pool and a job that must rent: a job of a lower priority class does not take a free instance - it is left
    # idle, released after idle_destroy, and the slot rents for the waiting job. S2 pilot 1432 (train) waited behind
    # 5060 Ti perf jobs that took every instance freed, 2026-12-19)
    full = c.execute("SELECT count(*) FROM hosts WHERE kind='vast'").fetchone()[0] >= cfg["vast"].get("max_instances", 8)
    starve = None
    for j in qd:
        s = json.loads(j["spec"])
        pr = K.get(j["kind"], {}).get("prio", 9)
        hosts = [h for h in c.execute("SELECT * FROM hosts").fetchall() if fits(cfg, s, h) and mine(h, j["id"])
                 and json.loads(h["info"] or "{}").get("for") in (None, s["kind"], *([] if json.loads(h["info"] or "{}").get("for") in waiting else [json.loads(h["info"] or "{}").get("for")]))]
        # (an instance rented for a kind serves that kind while it has jobs waiting; others only when it has none)
        if s["where"] == "local":   # (the slot's kinds in priority order: a slot goes first to the kind listed first)
            hosts.sort(key=lambda h: cfg["local"][h["name"]]["kinds"].index(s["kind"]))
        else:
            key = bkey(s)
            hosts.sort(key=lambda h: (key not in h["builds"].split(), h["rate"]))
        if starve is not None and pr > starve: hosts = [h for h in hosts if h["kind"] != "vast"]
        if not hosts:
            if s["where"] == "vast":
                want.append((j, s))
                if full and starve is None and NOOFFER.get((s["kind"], json.dumps(list(shape_of(cfg, s)))), 0) < 3: starve = pr
            continue
        h = hosts[0]
        pid = write_runner(cfg, j, h)
        s["ran_gpu"] = h["type"]   # (what it got, beside what it asked: the dashboard shows both)
        c.execute("UPDATE jobs SET state='running', host=?, started=?, pid=?, pstart=?, spec=? WHERE id=?",
                  (h["name"], time.time(), pid, pstart(pid), json.dumps(s), j["id"]))
        c.execute("UPDATE hosts SET state='busy', job=?, used=?, info=json_set(coalesce(info,'{}'), '$.served', 1) WHERE name=?", (j["id"], time.time(), h["name"]))
        ev(c, f"placed on {h['name']}", j["id"], h["name"]); run[j["owner"]] = run.get(j["owner"], 0) + 1
    return want

CAPWAIT = {}   # (kind, shape) -> (its kind's instance count, time) when a spend cap refused it: tried again once that count
# falls, or after capwait_s (300: the ledger's approval window) - the refusal can come from what the count does not see (a
# renter's approval, a superseded or unknown instance, another label's rate in the total), and then the count never falls
# (2026-12-14: two 5060 Ti jobs waited 90 min behind one long perf job after the 5090s that filled the cap were gone)

def n_kind(c, k):
    # (instances up - not renters: one failing would read as a release)
    return sum(1 for x in c.execute("SELECT info FROM hosts WHERE kind='vast' AND state IN ('idle','busy','busydrain','draining','lost')").fetchall()
               if json.loads(x["info"] or "{}").get("for") == k)

NOOFFER = {}   # (kind, shape) -> its rentals failed in a row (no offer, none came up): past 3 it no longer holds free
# instances back from lower classes (a train job no offer passed held the pool's freed slots, 2026-12-20)
BACKOFF = {}   # (kind, shape) -> time before which it does not rent again (its last rental failed)

def rent_main(cfg, name, want, purpose):   # (the renter process: blocking; the daemon reads create.json and ssh after)
    from coordinator.vast import Vast
    try: Vast(cfg).rent(name, want, purpose); return 0
    except Exception as e: print(f"coord: rent {name}: {e}", file=sys.stderr); return 1

def held(cfg, c, now):
    """idle vast instances kept past the idle limit: those in a --keep-warm window, and one each for the queued jobs that
    fit an idle instance but wait on their dependencies (about to need it: destroyed now, it would be rented again in
    minutes). Up with no job was 36% of the coordinator's instance time, 2026-12-11, at a 10 min limit."""
    idle = sorted(c.execute("SELECT * FROM hosts WHERE kind='vast' AND state='idle'").fetchall(), key=lambda h: -(h["used"] or 0))
    out = {h["name"] for h in idle if json.loads(h["info"] or "{}").get("keep_until", 0) > now}
    for r in c.execute("SELECT spec FROM jobs WHERE state='queued' ORDER BY created"):
        s = json.loads(r["spec"])
        if not s.get("after") or s.get("where") != "vast": continue
        h = next((h for h in idle if h["name"] not in out and fits(cfg, s, h)), None)
        if h: out.add(h["name"])
    return out

def norent(cfg, c, h):
    """a host rented for a job and destroyed without ever serving it: counted against the job; the second time the job is
    held (not rented for again) and its owner flagged - job 179's PRO 4000s were rented and refused every 2 min, 2026-12-13"""
    hi = json.loads(h["info"] or "{}")
    if hi.get("served") or not hi.get("job"): return
    j = c.execute("SELECT * FROM jobs WHERE id=? AND state='queued'", (hi["job"],)).fetchone()
    if not j: return
    s = json.loads(j["spec"]); s["unserved"] = int(s.get("unserved") or 0) + 1
    if s["unserved"] < 2:
        c.execute("UPDATE jobs SET spec=? WHERE id=?", (json.dumps(s), j["id"])); return
    c.execute("UPDATE jobs SET state='held', spec=? WHERE id=?", (json.dumps(s), j["id"]))
    why = f"held: two instances rented for it ({hi.get('gpu')}) were never given it - its spec and the placement disagree"
    ev(c, why, j["id"], h["name"])
    fd = os.path.join(cfg["state_dir"], "flags", j["owner"] or "unknown"); os.makedirs(fd, exist_ok=True)
    open(os.path.join(fd, str(j["id"])), "w").write(f"{time.strftime('%Y-%m-%d %H:%M')} job {j['id']} {why}; coord cancel and resubmit\n")

def scale(cfg, c, want, vs):
    if not cfg["vast"]["enabled"]: return
    from coordinator.vast import Vast
    V = cfg["vast"]; now = time.time()
    HELD = held(cfg, c, now)
    vh = c.execute("SELECT * FROM hosts WHERE kind='vast'").fetchall()
    for h in vh:   # (renters that ended: up, or failed)
        n = h["name"].split(":", 1)[1]
        if h["state"] == "renting" and not alive(h["pid"], h["pstart"]):
            d = os.path.join(cfg["state_dir"], "vast", n)
            if os.path.exists(os.path.join(d, "ssh")) and os.path.exists(os.path.join(d, "create.json")):
                hi0 = json.loads(h["info"] or "{}")
                info = dict(json.load(open(os.path.join(d, "create.json"))), **{"for": hi0.get("for"), "job": hi0.get("job")})
                c.execute("UPDATE hosts SET state='idle', rate=?, type=?, used=?, info=? WHERE name=?",
                          (info.get("rate", 0), info.get("gpu"), now, json.dumps(info), h["name"]))
                ev(c, f"up: {info.get('gpu')} x{info.get('num_gpus')} ${info.get('rate', 0):.3f}/h, created {int(info.get('t') or now)}", host=h["name"])
                NOOFFER.pop((hi0.get("for"), json.dumps(hi0.get("want"))), None)
            else:
                # (its reason, the renter's last line - a spend cap, no offer, none came up: the event said only "rental failed"
                # and it repeated every 2 min for hours, 2026-12-13)
                try: why = [l for l in open(os.path.join(cfg["state_dir"], "rent", n + ".log")).read().splitlines() if l.strip()][-1]
                except Exception: why = "?"
                why = why.replace(f"coord: rent {n}: ", "")
                hi = json.loads(h["info"] or "{}"); c.execute("DELETE FROM hosts WHERE name=?", (h["name"],))
                m_ = re.search(r"spend: (\S+) \+\$([0-9.]+)/h passes its cap \$([0-9.]+)", why)
                if m_:   # (a spend cap: working as designed - it waits for an instance of its kind to be released, not a retry every 2 min)
                    used = sum(x["rate"] or 0 for x in c.execute("SELECT rate, info FROM hosts WHERE kind='vast'").fetchall()
                               if json.loads(x["info"] or "{}").get("for") == hi.get("for"))
                    ev(c, f"waiting: {m_.group(1)} cap (${used:.2f} of ${float(m_.group(3)):.2f}/h used, needs +${float(m_.group(2)):.2f}/h)", host=h["name"])
                    CAPWAIT[(hi.get("for"), json.dumps(hi.get("want")))] = (n_kind(c, hi.get("for")), now)
                else:   # (no offer, none came up: that kind and shape not again for 2 min)
                    ev(c, f"rental failed: {why[:200]}", host=h["name"])
                    BACKOFF[(hi.get("for"), json.dumps(hi.get("want")))] = now + V.get("backoff", 120)
                    k_ = (hi.get("for"), json.dumps(hi.get("want"))); NOOFFER[k_] = NOOFFER.get(k_, 0) + 1
        elif h["state"] == "idle" and vs is not None and vs.get(n, ("gone",))[0] not in ("running", "loading"):
            # (an idle instance outbid, exited or gone: destroyed at once - a stopped one still bills its disk)
            DESTROY.append(n); c.execute("DELETE FROM hosts WHERE name=?", (h["name"],))
            c.execute("UPDATE hosts SET preempts=preempts+1 WHERE name=?", (h["name"],))
            ev(c, f"destroyed: {vs.get(n, ('gone',))[0]} while idle", host=h["name"])
        elif h["state"] == "idle" and h["fails"] < 3 and now - (h["used"] or 0) > V["idle_destroy"] and h["name"] in HELD:
            pass   # (kept: a --keep-warm window, or a queued job that fits it waits on its dependencies)
        elif h["state"] in ("idle", "lost") and (now - (h["used"] or 0) > V["idle_destroy"] or h["fails"] >= 3 or h["state"] == "lost"):
            hi = json.loads(h["info"] or "{}")
            if hi.get("health") and hi.get("machine"):   # (its preflight refused: that machine is not rented again)
                Vast(cfg).ban(hi["machine"]); ev(c, f"blacklisted machine {hi['machine']}: unhealthy", host=h["name"])
            elif hi.get("lost") in ("offline", "gone", "ssh") and hi.get("machine"):   # (dropped mid-job: left out as a slow start is)
                Vast(cfg).ban(hi["machine"], hours=V.get("slow_ban_hours", 2)); ev(c, f"left out machine {hi['machine']} {V.get('slow_ban_hours', 2)} h: {hi['lost']} mid-job", host=h["name"])
            DESTROY.append(n); c.execute("DELETE FROM hosts WHERE name=?", (h["name"],))
            ev(c, "destroyed: " + ("lost" if h["state"] == "lost" else "failing" if h["fails"] >= 3 else "idle"), host=h["name"])
            norent(cfg, c, h)
    # (a kind over its max_instances - the max lowered, or hosts adopted: its extra instances drain - no new jobs,
    # destroyed once their job ends)
    vh = c.execute("SELECT * FROM hosts WHERE kind='vast' AND state IN ('idle','busy')").fetchall()
    for k in {json.loads(h["info"] or "{}").get("for") for h in vh} - {None}:
        km = cfg["kinds"].get(k, {}).get("max_instances", V["max_instances"])
        hk = sorted([h for h in vh if json.loads(h["info"] or "{}").get("for") == k], key=lambda h: (h["state"] == "busy", -h["rate"]))
        for h in hk[:max(0, len(hk) - km)]:
            c.execute("UPDATE hosts SET state='draining' WHERE name=? AND state='idle'", (h["name"],))
            c.execute("UPDATE hosts SET state='busydrain' WHERE name=? AND state='busy'", (h["name"],))
            ev(c, f"draining: {k} over its {km} instance(s)", host=h["name"])
    for h in c.execute("SELECT * FROM hosts WHERE kind='vast' AND state='draining'").fetchall():
        DESTROY.append(h["name"].split(":", 1)[1]); c.execute("DELETE FROM hosts WHERE name=?", (h["name"],))
        ev(c, "destroyed: drained", host=h["name"])
    if vs is not None:   # (ours on vast that the database does not know - a crash between rent and record: destroyed)
        known = {h["name"].split(":", 1)[1] for h in c.execute("SELECT name FROM hosts WHERE kind='vast'")}
        for n, (st, rate, i) in vs.items():
            age = now - (i.get("start_date") or now)
            if "#" in n and age > 120:   # (superseded under its name: a stopped or preempted one, its name rented again)
                DESTROY.append(n); ev(c, f"destroyed: superseded instance {n.split('#', 1)[1]} ({st}) of {n.split('#', 1)[0]}", host="vast:" + n.split("#", 1)[0])
            elif "#" not in n and n not in known and age > 900:
                DESTROY.append(n); ev(c, "destroyed: unknown to the database", host="vast:" + n)
    vh = c.execute("SELECT * FROM hosts WHERE kind='vast'").fetchall()
    renting = sum(1 for h in vh if h["state"] == "renting")
    seen = set(); why = []
    for j, s in want:
        shape = shape_of(cfg, s)
        if shape in seen: continue   # (one rental per shape a pass: the next pass sees it renting)
        why.append(f"job {j['id']} ({s['kind']} {shape}): ")
        if any(fits(cfg, s, h) for h in vh): why[-1] += "a host fits"; continue   # (a host came up this pass: the next pass places the job there)
        if any(h["state"] == "renting" and json.loads(h["info"] or "{}").get("want") == json.loads(json.dumps(list(shape))) for h in vh): continue
        # (per kind: at most its max_instances (kinds.K.max_instances); and a kind with work but no instance may rent past
        # the pool's max by one - no class waits behind another's long queue)
        bk = (s["kind"], json.dumps(list(shape)))
        if BACKOFF.get(bk, 0) > now: why[-1] += f"backoff {BACKOFF[bk] - now:.0f} s"; continue
        if bk in CAPWAIT:
            n0, t0 = CAPWAIT[bk]; cw = V.get("capwait_s", 300)
            if n_kind(c, s["kind"]) >= n0 and now - t0 < cw:
                why[-1] += f"waiting for the spend cap: no instance of its kind released yet (asks again in {t0 + cw - now:.0f} s)"; continue
            del CAPWAIT[bk]
        mine = sum(1 for h in vh if json.loads(h["info"] or "{}").get("for") == s["kind"])
        kmax = cfg["kinds"].get(s["kind"], {}).get("max_instances", V["max_instances"])
        if mine >= kmax: why[-1] += f"kind at its {kmax}"; continue
        if renting >= V["max_renting"] and mine > 0: why[-1] += "renting max"; continue
        if len(vh) >= V["max_instances"] + (1 if mine == 0 else 0): why[-1] += "pool full"; continue
        why[-1] += "renting"
        seen.add(shape)
        # (not a name vast still lists, nor one destroyed this pass: a destroy runs after the commit, and renting its name
        # again at once failed "q3 exists already", job 105 2026-12-11)
        names = {h["name"] for h in vh} | {"vast:" + n for n in (vs or {})} | {"vast:" + n for n in DESTROY}; k = 0
        while f"vast:q{k}" in names: k += 1
        name = f"q{k}"
        kd = cfg["kinds"].get(s["kind"], {})
        # (on-demand for a long job: an outbid interruptible loses its hours - the 5090s were outbid within minutes, 2026-12-11)
        long_ = longjob(cfg, s)
        want_ = {"ondemand": bool(s.get("ondemand")) or long_, "ram": s.get("ram"), "fallback": fallback(cfg, s), "disk": s.get("disk"), "gpu": gpus(cfg, s), "ngpu": s.get("ngpu"), "vram": s.get("vram"), "pcie_bw": s.get("pcie_bw"), "down_mbps": s.get("down_mbps"), "in_gb": s.get("in_gb"), "profile": kd.get("profile"),
                 "require": s.get("require") or []}
        os.makedirs(os.path.join(cfg["state_dir"], "rent"), exist_ok=True)
        try: os.remove(os.path.join(cfg["state_dir"], "vast", name, "ssh"))
        except FileNotFoundError: pass
        p = subprocess.Popen([sys.executable, "-c", "import sys,json; sys.path.insert(0, sys.argv[1]); "
                              "from coordinator import config, daemon; "
                              "sys.exit(daemon.rent_main(config.load(), sys.argv[2], json.loads(sys.argv[3]), sys.argv[4]))",
                              os.path.dirname(os.path.dirname(os.path.realpath(__file__))), name, json.dumps(want_),
                              kd.get("purpose", "general")],
                             start_new_session=True, stdin=subprocess.DEVNULL,
                             stdout=open(os.path.join(cfg["state_dir"], "rent", name + ".log"), "a"), stderr=subprocess.STDOUT)
        c.execute("INSERT INTO hosts(name,kind,type,state,created,pid,pstart,info) VALUES(?,?,?,?,?,?,?,?)",
                  ("vast:" + name, "vast", "/".join(gpus(cfg, s) or []) or "any", "renting", now, p.pid, pstart(p.pid),
                   json.dumps({"want": list(shape), "for": s["kind"], "job": j["id"]})))
        ev(c, f"renting for job {j['id']} ({s['kind']})", j["id"], "vast:" + name)
        renting += 1; vh = c.execute("SELECT * FROM hosts WHERE kind='vast'").fetchall()
    open(os.path.join(cfg["state_dir"], "scale.txt"), "w").write(time.strftime("%H:%M:%S ") + "\n".join(why[:40]) + "\n")

HEALTH = {}   # local slot -> its running preflight (Popen, output file); every 60 s

def health(cfg, c):
    """the local GPU slots' preflight, every 60 s, in the background: one refused goes unhealthy (an idle one at once, a busy
    one when its job ends); STATE/health.json keeps the last result of each, and the Xid counts per GPU, for the dashboard"""
    d = os.path.join(cfg["state_dir"], "health"); os.makedirs(d, exist_ok=True)
    hj = os.path.join(cfg["state_dir"], "health.json")
    try: H = json.load(open(hj))
    except Exception: H = {}
    for n, p in cfg["local"].items():
        if "gpu" not in p: continue
        r = HEALTH.get(n)
        if r and r[0].poll() is not None:
            out = open(r[1]).read(); HEALTH.pop(n)
            ref = [l[len("preflight: refused: "):] for l in out.splitlines() if l.startswith("preflight: refused: ")]
            xid = {l.split()[2]: int(l.split()[3]) for l in out.splitlines() if l.startswith("xid GPU ") and len(l.split()) == 4}
            clear = 0 if ref else H.get(n, {}).get("clear", 0) + 1
            H[n] = {"t": time.time(), "gpu": p["gpu"], "ok": not ref, "why": ref[0] if ref else "", "xid": xid, "clear": clear}
            h = c.execute("SELECT * FROM hosts WHERE name=?", (n,)).fetchone()
            if ref and h and h["state"] == "idle": unhealthy(cfg, c, h, ref[0])
            # (a slot refused for a process held in D state, or for hung-task reports by processes holding no NVIDIA device -
            # passing, and not the GPU's - is handed out again after two clear preflights in a row; an Xid, or a hung task
            # with an NVIDIA device open, still waits for `coord heal`)
            hw = json.loads(h["info"] or "{}").get("health", "") if h else ""
            if h and h["state"] == "unhealthy" and clear >= 2 and ("in D state" in hw or "holding no NVIDIA device" in hw):
                c.execute("UPDATE hosts SET state='idle' WHERE name=? AND state='unhealthy'", (n,))
                ev(c, f"healed: two clear preflights (was: {hw[:120]})", host=n)
        elif r and time.time() - r[2] > 120:
            try: os.killpg(r[0].pid, 9)
            except ProcessLookupError: pass
            HEALTH.pop(n); H[n] = {"t": time.time(), "gpu": p["gpu"], "ok": False, "why": "preflight hung over 120 s", "xid": {}}
            h = c.execute("SELECT * FROM hosts WHERE name=?", (n,)).fetchone()
            if h and h["state"] == "idle": unhealthy(cfg, c, h, "preflight hung over 120 s")
        elif not r and time.time() - H.get(n, {}).get("t", 0) > cfg.get("health_every", 60):
            f = os.path.join(d, n)
            HEALTH[n] = (subprocess.Popen(["sh", PREFLIGHT, str(p["gpu"])], stdout=open(f, "w"), stderr=subprocess.STDOUT,
                                          stdin=subprocess.DEVNULL, start_new_session=True), f, time.time())
    json.dump(H, open(hj + ".t", "w")); os.replace(hj + ".t", hj)

# (vast's destroy calls, made after the tick's COMMIT: no network I/O inside q.db's write lock - a slow API call there kept
# every other writer waiting; a destroy that fails leaves an instance the database does not know, which the next ticks'
# stray sweep destroys)
DESTROY = []

def begin(c, what="tick"):
    """BEGIN IMMEDIATE, or False when q.db's write lock stayed busy through the busy wait (the caller skips its work and
    comes back): a crash here restarted the daemon into the same lock, 2026-12-11"""
    try: c.execute("BEGIN IMMEDIATE"); return True
    except sqlite3.OperationalError as e:
        if "locked" not in str(e) and "busy" not in str(e): raise
        print(f"coord: q.db busy ({what}): skipped", flush=True); return False

def daemon(cfg):
    c = db(cfg["state_dir"])
    for t in range(60):   # (the start's writes: retried while q.db is busy, not a crash and a restart)
        try: _start(cfg, c); break
        except sqlite3.OperationalError as e:
            if "locked" not in str(e): raise
            print("coord: q.db busy at start: retrying", flush=True); time.sleep(min(60, 5 * (t + 1)))
    _loop(cfg, c)

def _start(cfg, c):
    for n in cfg["local"]:
        p = cfg["local"][n]
        c.execute("INSERT OR IGNORE INTO hosts(name,kind,type,state,created,used) VALUES(?,?,?,?,?,?)",
                  (n, "local", p.get("type") or ("gpu" if "gpu" in p else "cpu"), "idle", time.time(), time.time()))
    boot = open("/proc/sys/kernel/random/boot_id").read().strip()
    for h in c.execute("SELECT * FROM hosts WHERE kind='local' AND state='unhealthy'").fetchall():   # (a reboot heals)
        if json.loads(h["info"] or "{}").get("boot") != boot:
            c.execute("UPDATE hosts SET state='idle' WHERE name=?", (h["name"],)); ev(c, "healthy again: the host rebooted", host=h["name"])
    c.execute("UPDATE hosts SET info=json_set(coalesce(info,'{}'), '$.boot', ?) WHERE kind='local'", (boot,))
    c.execute(f"DELETE FROM hosts WHERE kind='local' AND name NOT IN ({','.join('?' * len(cfg['local'])) or 'NULL'})", tuple(cfg["local"]))
    from coordinator import gate as _g; _g.schema(c)
    from coordinator import runs as _r; _r.schema(c)

def _loop(cfg, c):
    from coordinator import runs as _r; from coordinator.vast import Vast; lastfeed = 0; busy = 0
    print(f"coord daemon {os.getpid()}: state {cfg['state_dir']}, config {cfg['_path']}", flush=True)
    V = None; last = 0; cflush = None; lastcf = 0
    try: cmt = os.path.getmtime(cfg["_path"])
    except OSError: cmt = 0
    while True:
        try:
            # (the [vast] and [kinds] tables re-read when the config file changes - pool size, caps, GPU lists - so an
            # edit takes without a restart; the rest needs one. A file that does not parse keeps the old values. 2026-12-14:
            # max_instances 4 -> 8 sat unread for 20 min with 6 jobs queued)
            try: m = os.path.getmtime(cfg["_path"])
            except OSError: m = cmt
            if m != cmt:
                cmt = m
                try:
                    from coordinator import config as _cm; nc = _cm.load()
                    for k in ("vast", "kinds"):
                        cfg[k].clear(); cfg[k].update(nc[k])
                    print(f"coord: config re-read: [vast] max_instances {cfg['vast'].get('max_instances')}, max_renting "
                          f"{cfg['vast'].get('max_renting')}, caps {cfg['vast'].get('caps')}", flush=True)
                except Exception as e: print(f"coord: config re-read failed, old values kept: {e}", flush=True)
            while True:   # (the runners' and renters' exits: no zombies)
                try:
                    if os.waitpid(-1, os.WNOHANG)[0] == 0: break
                except ChildProcessError: break
            vs = None
            if cfg["vast"]["enabled"] and time.time() - last > 30:   # (vast's view every 30 s: preemptions, strays)
                from coordinator.vast import Vast
                V = V or Vast(cfg)
                try: vs = V.refresh(); last = time.time()
                except Exception as e: print(f"coord: vast: {e}", flush=True)
            if not begin(c):
                busy += 1; time.sleep(min(60, cfg["tick"] * 2 ** busy)); continue
            busy = 0; t0 = time.time()
            reap(cfg, c, vs)
            from coordinator import gate; gate.tick(cfg, c)
            health(cfg, c)
            want = place(cfg, c); scale(cfg, c, want, vs)
            c.execute("COMMIT")
            if time.time() - t0 > 5: print(f"coord: a tick held q.db's write lock {time.time() - t0:.1f} s", flush=True)
            while DESTROY:
                n = DESTROY.pop(0)
                try: Vast(cfg).destroy(n)
                except Exception as e: print(f"coord: destroy {n}: {e} (the stray sweep retries)", flush=True)
            k = cfg.get("cache", {})
            if k.get("repo") and k.get("dir") and time.time() - lastcf > 300 and (cflush is None or cflush.poll() is not None):
                # (coord cache: what puts left pending - HF's commit rate - committed every 5 min, in the background)
                lastcf = time.time()
                pf = os.path.join(os.path.expanduser(k["dir"]), "pending")
                if os.path.exists(pf) and os.path.getsize(pf):
                    env = dict(os.environ, COORD_CACHE_DIR=os.path.expanduser(k["dir"]), COORD_CACHE_REPO=k["repo"])
                    if k.get("token_file"): env["HF_TOKEN_FILE"] = os.path.expanduser(k["token_file"])
                    cflush = subprocess.Popen(["sh", os.path.join(os.path.dirname(os.path.realpath(__file__)), "cache.sh"), "flush"], env=env,
                                              stdin=subprocess.DEVNULL)
            if cfg.get("runs", {}).get("feeds") and time.time() - lastfeed > 10:   # (the run feeds, a transaction of their own)
                lastfeed = time.time()
                if begin(c, "feeds"): _r.tail_feeds(c, cfg["runs"]["feeds"]); c.execute("COMMIT")
        except Exception as e:
            try: c.execute("ROLLBACK")
            except Exception: pass
            import traceback; traceback.print_exc(); sys.stdout.flush()
        time.sleep(cfg["tick"])
