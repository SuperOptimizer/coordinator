#!/usr/bin/env python3
"""coord: one queue for every agent's jobs across local GPU slots and rented instances (docs/design.md).

  coord submit [options] -- CMD...      queue a job; prints its id at once
      -k KIND      job kind (config [kinds]: gate, train, service, perf, tune, cpu by default)
      -o OWNER     the submitting agent (default $COORD_OWNER, else $USER)
      -w WHERE     local | vast | any (default any: a local slot that takes the kind, else vast)
      -r REPO      a repository of the config's [repos], checked out at -s SHA on the instance and set up there
      -s SHA       the commit (pushed: the instance fetches it)
      -v K=V       a variable for the repo's setup/pre/post hooks and the command (e.g. -v MCC=abc1234)
      -e K=V       an environment variable for the command
      -g, --gpu GPU,...  acceptable GPU names ("RTX 5090", or "5090"). Without it: the site's cheap default GPUs
                 ([vast] default_gpus) while -M fits cheap_gb, else any that fits   -n N   GPUs (one box)
    --disk GB    the instance's disk (default [vast] disk_gb: 40; data-heavy runs ask more)
    --down Mb/s  min download: the offer's advertised, and measured on the instance before it is taken ([vast] speedtest_url;
                 under speed_frac (0.5) of it: destroyed, the machine left out). --in GB: what the job fetches - each offer
                 charged its download time at its rate, so a fast host wins when the data is big (jobs fetching a 40+ GB bank)
    --pcie GB/s  min host-to-GPU link (vast's pcie_bw; default [vast.filters] pcie_bw_min: 0, any). Jobs that offload to host
                 memory every step want 45 (PCIe 5 x16 hosts read 52-55, the slow ones 24-28 at the same price)
    -M, --mem GB min VRAM per GPU  -R GB  min host RAM (default: [vast.filters] ram_gb; jobs over 1 h rent on-demand)          --target   timing that decides a setup: the site's target_gpus
      -t SECS      max run time (default 1800; 0: none)  --resume  requeued (same CMD, env, GPUs) whenever its instance is lost        -d KEY   dedupe key     -a ID   after job ID (repeatable)
      -f FILE      a small file (<= 64 KB) shipped into the checkout         -F PATH  a file to fetch back (repeatable)
      -T TAG       a host capability the job needs (repeatable): prof (GPU counters open), bar1-large, drv-NNN
      -S SECRET    a configured secret put on the instance for the job (ssh stdin, mode 600, deleted after)
      --keep-warm MIN  keep its instance up to MIN (<= 15) minutes after it, for your next job (submit
                   again soon: it lands warm, no boot or setup). Without it an idle instance goes after [vast] idle_destroy
      --keep-files  keep what it made in the instance's /root (default: removed after it, but the checkout, mcc and
                   kernel cache; --keep-warm keeps them too). An instance is reused only with free disk for the job
      --why REASON  required with -g 5090 / PRO 6000 (over 24 GB in one card, its timing, a bug only it shows): kept in the
                   spec and the job's events. Without -g the job gets the default card (5060 Ti up to 16 GB, mid_gpus up to 24)
      -A           every further `--` group is one arm of an A/B: arms run in turn on one host
      --json FILE|-   the spec as JSON (merged under the options)    --wait   wait and stream the log
  coord ls [--all] [--mine] | status ID | wait [-f] ID... | logs ID [-f] | fetch ID [DIR] | cancel ID | pools | heal SLOT
  coord note AGENT TEXT               an agent's status line (the dashboard's agents panel)
  coord eff [--day YYYY-MM-DD | --days N] [--json]
                                      GPU efficiency: GPU-busy h / billed h per instance and job, where the rest went
  coord prof [owner|gpu|job|phases] [--days=N]
                                      $ by phase and owner, GPU or job; phases: the jobs' own timelines (checkout,
                                      ship, setup, run, fetch) and cold compiles ([repos.R] cold_count)
  coord flags                         the owners' flags: low GPU use, many cold compiles on a rented GPU
  coord cache has [--key] | get [--key] K [FILE|-] | put [--key K] [FILE|-] | flush
                                      microbuild's remote cache (MICROBUILD_REMOTE="coord cache"): a local layer and
                                      the site's private HF repo ([cache]); coordinator/cache.sh runs alone on an image
  coord run new ID -p PROJECT -k KIND [--parent R] [--job J] [--sha REPO=SHA] [--lock H] [--data NAME=SHA256] [--tag T]
            [--config FILE] | ls [-p P] [-k K] [--tag T] | show ID | diff A B | tag ID T... | note ID TEXT
            | art ID URL SHA256 [--kind ckpt] [--step N] | harness ID CKPT JSON|- [--step N]
            | best --harness ITEM.COL|mean(ITEM.COL,...) | --metric NAME [--max] [-p P]
  coord metric RUN K=V ... [--step N]  metrics of a run (also fed from JSON-lines files: config [runs] feeds)
  coord gate submit -r REPO -s SHA [-R SRC] [-v K=V] [--land|--shadow] | ls | wait gID...
                                      gate a commit (merged with the queued others onto main; lands on a pass if the
                                      site's [gates.REPO] land is on, else a shadow verdict only)
  coord daemon                        the scheduler (one per site; systemd --user)
  coord web                           the read-only dashboard on 127.0.0.1 (config [web] port)
"""
import re, json, os, shlex, signal, sqlite3, subprocess, sys, time, hashlib

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.realpath(__file__))))
from coordinator import config as cfgmod

CFG = cfgmod.load()
D = CFG["state_dir"]
from coordinator.common import db, ev, pstart, alive, redact

def me(): return os.environ.get("COORD_OWNER") or os.environ.get("USER", "?")
def kinds(): return CFG["kinds"]

# (each GPU's memory, GB, by vast's name or the start of it: "RTX PRO 6000" covers "RTX PRO 6000 WS")
GB = {"RTX 5060 Ti": 16, "RTX 5070 Ti": 16, "RTX 5080": 16, "RTX 5090": 32, "RTX PRO 4000": 24, "RTX PRO 6000": 96, "B200": 180,
      "H100 SXM": 80, "H200": 141}

def gb_of(n):
    return next((v for k, v in GB.items() if n == k or n.startswith(k + " ")), None)

def gpu_expand(spec):
    """-g's names as vast spells them, matched exactly by the renter: a [web] market entry's name its GPUs ("PRO 6000": the
    four RTX PRO 6000 names, and the entry's ngpu), a name that is part of configured ones those ones; one no configured
    name knows is refused (jobs 996 and 1001: -g "PRO 6000" matched no offer, "no offer passes the filters", 2 h). "=NAME":
    NAME as it is (a vast name nothing here lists)."""
    V = CFG.get("vast") or {}; mk = (CFG.get("web") or {}).get("market") or []
    known = set()
    for k in ("default_gpus", "fallback_gpus", "mid_gpus", "target_gpus", "gpu_names", "all_gpus", "paused_gpus", "paused_bid_gpus"):
        known |= set(V.get(k) or [])
    for m in mk: known |= set(m.get("gpu") or [])
    out = []
    for n in spec.get("gpu") or []:
        if n.startswith("="): out.append(n[1:]); continue
        e = next((m for m in mk if m.get("name", "").lower() == n.lower()), None)
        if e and e.get("gpu"):
            out += list(e["gpu"])
            if int(e.get("ngpu") or 1) > 1 and int(spec.get("ngpu") or 1) == 1: spec["ngpu"] = int(e["ngpu"])
            continue
        if n in known: out.append(n); continue
        part = sorted(k for k in known if n.lower() in k.lower()) or ([n] if n in GB else [])
        if not part: sys.exit(f"coord: -g {n}: no configured GPU is named so - vast matches names exactly ({', '.join(sorted(known | set(GB)))}; "
                              f"market: {', '.join(m.get('name', '') for m in mk)}; -g ={n} to ask vast for it as it is)")
        out += part
    spec["gpu"] = list(dict.fromkeys(out))
    if spec["gpu"]: print(f"coord: -g: {', '.join(spec['gpu'])}" + (f" x{spec['ngpu']}" if int(spec.get("ngpu") or 1) > 1 else ""), file=sys.stderr)

# ------------------------------------------------------------------ CLI
def submit(a):
    spec = {"kind": "perf", "owner": me(), "where": "any", "maxtime": 1800, "gpu": [], "ngpu": 1, "vram": 0,
            "files": {}, "fetch": [], "secrets": [], "after": [], "env": {}, "vars": {}, "arms": []}
    wait = False; i = 0; armed = False
    while i < len(a):
        x = a[i]
        if x == "--":
            rest = a[i + 1:]
            if armed:   # (arms: -- A... -- B...)
                arm = []
                for w in rest + ["--"]:
                    if w == "--":
                        if arm: spec["arms"].append(arm)
                        arm = []
                    else: arm.append(w)
            else: spec["cmd"] = rest
            break
        if x == "--json":
            spec.update(json.loads(sys.stdin.read() if a[i + 1] == "-" else open(a[i + 1]).read())); i += 2; continue
        if x == "--wait": wait = True; i += 1; continue
        if x == "-A": armed = True; i += 1; continue
        if x == "--target": spec["target"] = True; i += 1; continue
        if x == "--resume": spec["resume"] = True; i += 1; continue
        if x == "--keep-files": spec["keepfiles"] = True; i += 1; continue   # (what it made in the instance's /root kept after it)
        if x == "--why": spec["why"] = a[i + 1]; i += 2; continue   # (why it names a costly GPU: -g 5090)   # (a lost or preempted instance: requeued, same CMD and spec)
        v = a[i + 1]
        k = {"-k": "kind", "-o": "owner", "-w": "where", "-t": "maxtime", "-s": "sha", "-d": "dedupe", "-r": "repo",
             "-n": "ngpu", "-M": "vram", "--mem": "vram", "-C": "cwd", "-R": "ram", "--disk": "disk", "--pcie": "pcie_bw", "--down": "down_mbps", "--in": "in_gb"}.get(x)
        if k: spec[k] = int(v) if k in ("maxtime", "ngpu") else float(v) if k in ("vram", "ram", "disk", "pcie_bw", "down_mbps", "in_gb") else v
        elif x in ("-g", "--gpu"):   # ("5090" means "RTX 5090")
            spec["gpu"] = [n if not re.fullmatch(r"\d{4}( Ti)?", n) else "RTX " + n for n in v.split(",")]
        elif x == "-a": spec["after"].append(int(v))
        elif x == "--keep-warm":   # (minutes its instance is kept after it, for the owner's next job: at most 15)
            spec["keepwarm"] = max(0.0, min(15.0, float(v)))
        elif x == "-F": spec["fetch"].append(v)
        elif x == "-S": spec["secrets"].append(v)
        elif x == "-T": spec.setdefault("require", []).append(v)
        elif x in ("-e", "-v"): kk, vv = v.split("=", 1); spec["env" if x == "-e" else "vars"][kk] = vv
        elif x == "-f":
            if os.path.getsize(v) > 65536: sys.exit(f"coord: {v} is over 64 KB: put data on a fetchable URL")
            spec["files"][os.path.basename(v)] = open(v).read()
        else: sys.exit(f"coord: unknown option {x}")
        i += 2
    if spec["arms"]: spec["cmd"] = spec["arms"][0]
    gpu_expand(spec)
    # (5090s only for a stated need: over 24 GB in one card (-M), 5090 timing (--target, or --why naming timing). Without
    # one, -g 5090 is rewritten to the default for its memory - the 5060 Ti up to 16 GB - and the submit says so. The user:
    # "5090s are only for when we actually need them", 2026-12-13)
    big = [g for g in spec.get("gpu") or [] if g == "RTX 5090" or g.startswith("RTX PRO 6000")]
    if big:
        why = spec.get("why", "")
        if not why: sys.exit(f"coord: -g {','.join(big)} needs --why REASON (over 24 GB in one card, or its timing); "
                             f"without -g the job gets the cheapest card that fits its -M")
        # (a stated reason is honoured - the owner knows the need: job 189, a bug only 32 GB cards show, was rewritten to a
        # 5060 Ti by a word test of its reason and reproduced nothing, 2026-12-13. The reason goes in the spec and its events)
        print(f"coord: -g {','.join(big)}: {why}", file=sys.stderr)
    if not spec.get("cmd"): sys.exit("coord submit: no command (-- CMD...)")
    if spec["kind"] not in kinds(): sys.exit(f"coord: kind is one of {' '.join(kinds())}")
    local_ok = any(spec["kind"] in p.get("kinds", []) for p in CFG["local"].values())
    if spec["where"] == "any": spec["where"] = "local" if local_ok else "vast"
    if spec["where"] == "local":
        if not local_ok: sys.exit(f"coord: no local slot takes kind {spec['kind']}: -w vast")
        spec.setdefault("cwd", os.getcwd())
    elif spec["where"] == "vast":
        if not CFG["vast"]["enabled"]: sys.exit("coord: vast is not enabled in the config")
        # (-M is each GPU's memory: more than any GPU named has can never be rented - job 110 waited on -g 5090 -n 4 -M 64)
        g = spec.get("gpu") or []
        if g and all(gb_of(x) for x in g) and float(spec.get("vram") or 0) > max(gb_of(x) for x in g):
            sys.exit(f"coord: -M {spec['vram']:g} GB is per GPU; {', '.join(g)} has at most {max(gb_of(x) for x in g)} GB"
                     + (f" (for {spec['vram']:g} GB over {spec['ngpu']} GPUs: -M {spec['vram'] / spec['ngpu']:g})" if int(spec.get("ngpu") or 1) > 1 else ""))
        if spec.get("repo") and spec["repo"] not in CFG["repos"]: sys.exit(f"coord: repo {spec['repo']} is not configured")
        if spec.get("repo") and not spec.get("sha"): sys.exit("coord: a repo job needs -s SHA")
    for s in spec["secrets"]:
        if s not in CFG["secrets"]: sys.exit(f"coord: secret {s} is not configured")
    c = db(); c.execute("BEGIN IMMEDIATE")
    if spec.get("dedupe"):
        r = c.execute("SELECT id FROM jobs WHERE dedupe=? AND (state IN ('queued','running') OR (state='done' AND ended>?))",
                      (spec["dedupe"], time.time() - 86400)).fetchone()
        if r:
            c.execute("COMMIT"); print(r["id"]); return waitjobs([r["id"]], logs=True) if wait else 0
    spec["submitted"] = time.time()   # (created moves when a job is requeued to the head; this does not)
    jid = c.execute("INSERT INTO jobs(owner,kind,spec,state,created,dedupe) VALUES(?,?,?,?,?,?)",
                    (spec["owner"], spec["kind"], json.dumps(spec), "queued", time.time(), spec.get("dedupe"))).lastrowid
    ev(c, "submitted" + (f" (-g {",".join(spec["gpu"])}: {spec["why"][:150]})" if spec.get("why") else ""), jid); c.execute("COMMIT")
    print(jid, flush=True)
    return waitjobs([jid], logs=True) if wait else 0

def row(r):
    s = json.loads(r["spec"]); t = max((r["ended"] or time.time()) - (r["started"] or s.get("submitted") or r["created"]), 0)
    return (f'{r["id"]:>5} {r["state"]:<9} {r["owner"]:<12} {r["kind"]:<6} {r["host"] or "-":<10} {t / 60:6.1f}m '
            f'${r["cost"] or 0:.3f} rc={r["rc"] if r["rc"] is not None else "-"}  {" ".join(s["cmd"])[:70]}')

def ls(a):
    c = db(); now = time.time()
    for r in c.execute("SELECT * FROM jobs ORDER BY id"):
        if "--all" not in a and r["state"] not in ("queued", "running", "cancelling") and (r["ended"] or 0) < now - 3600: continue
        if "--mine" in a and r["owner"] != me(): continue
        print(row(r))
    return 0

def status(a):
    r = db().execute("SELECT * FROM jobs WHERE id=?", (int(a[0]),)).fetchone()
    if not r: sys.exit("coord: no such job")
    print(row(r))
    if r["record"]: print(json.dumps(json.loads(r["record"]), indent=1))
    return 0

def waitjobs(ids, logs=False):
    c = db(); rc = 0
    for jid in ids:
        lf = os.path.join(D, "jobs", str(jid), "log"); off = 0
        while True:
            r = c.execute("SELECT state, rc FROM jobs WHERE id=?", (jid,)).fetchone()
            if not r: sys.exit(f"coord: no job {jid}")
            if logs and os.path.exists(lf):
                with open(lf, "rb") as f:
                    f.seek(off); b = f.read(); off += len(b); sys.stdout.write(b.decode(errors="replace")); sys.stdout.flush()
            if r["state"] not in ("queued", "running", "cancelling"): break
            time.sleep(2)
        if r["state"] != "done" or r["rc"]: rc = r["rc"] if r["rc"] not in (None, 0) else 1
        print(f"coord: job {jid} {r['state']} rc={r['rc']}", file=sys.stderr)
    return rc

def logs(a):
    if "-f" in a: return waitjobs([int(a[0])], logs=True)
    lf = os.path.join(D, "jobs", a[0], "log")
    sys.stdout.write(open(lf, errors="replace").read() if os.path.exists(lf) else ""); return 0

def fetch(a):
    src = os.path.join(D, "jobs", a[0]); dst = a[1] if len(a) > 1 else f"coord-{a[0]}"
    os.makedirs(dst, exist_ok=True)
    subprocess.run(["cp", "-r"] + [os.path.join(src, f) for f in ("out", "log", "record.json") if os.path.exists(os.path.join(src, f))] + [dst])
    print(dst); return 0

def cancel(a):
    c = db(); c.execute("BEGIN IMMEDIATE")
    r = c.execute("SELECT * FROM jobs WHERE id=?", (int(a[0]),)).fetchone()
    if not r: c.execute("ROLLBACK"); sys.exit("coord: no such job")
    if r["owner"] != me() and os.environ.get("COORD_ADMIN") != "1": c.execute("ROLLBACK"); sys.exit(f"coord: job {a[0]} is {r['owner']}'s")
    if r["state"] in ("queued", "held"): c.execute("UPDATE jobs SET state='cancelled', ended=? WHERE id=?", (time.time(), r["id"]))
    elif r["state"] == "running":
        if alive(r["pid"], r["pstart"]): os.killpg(r["pid"], signal.SIGTERM)   # (the runner's own session, recorded)
        c.execute("UPDATE jobs SET state='cancelling' WHERE id=?", (r["id"],))
    ev(c, "cancelled by " + me(), r["id"]); c.execute("COMMIT"); return 0

def pools(a):
    c = db(); now = time.time()
    for h in c.execute("SELECT * FROM hosts ORDER BY name"):
        print(f'{h["name"]:<10} {h["state"]:<9} {h["type"] or "-":<16} ${h["rate"]:.3f}/h job={h["job"] or "-":<5} '
              f'idle {(now - (h["used"] or now)) / 60:.0f}m fails {h["fails"]} preempts {h["preempts"]}' +
              (f'  UNHEALTHY: {json.loads(h["info"] or "{}").get("health", "")}' if h["state"] in ("unhealthy",) else ""))
    q = c.execute("SELECT kind, count(*) n FROM jobs WHERE state='queued' GROUP BY kind").fetchall()
    print("queued: " + (", ".join(f'{r["kind"]} {r["n"]}' for r in q) or "none"))
    if CFG["vast"]["enabled"]:
        from coordinator.vast import Vast
        m = Vast(CFG).money()
        print(f'vast: credit ${m["credit"]:.2f}, burn ${m["burn"]:.3f}/h ' +
              " ".join(f'{k} ${v:.3f}' for k, v in m["by_purpose"].items()) +
              (f'; budget {m["budget"]["phase"]} ${m["budget"]["spent"]:.2f} of ${m["budget"]["dollars"]:.0f}' if m["budget"]["dollars"] else ""))
    return 0

def heal(a):   # a local slot an operator has seen to (the GPU reset): handed out again
    c = db(); c.execute("BEGIN IMMEDIATE")
    n = c.execute("UPDATE hosts SET state='idle' WHERE name=? AND state='unhealthy'", (a[0],)).rowcount
    if n: ev(c, "healed by " + me(), host=a[0])
    c.execute("COMMIT"); print(f"{a[0]}: " + ("idle again" if n else "not unhealthy")); return 0 if n else 1

def note(a):
    if len(a) < 2 or a[0].startswith("-"): print("coord note AGENT TEXT...   (the agent's latest note: shown on the dashboard)"); return 2
    c = db(); t = time.time(); x = " ".join(a[1:])[:500]
    c.execute("INSERT OR REPLACE INTO notes VALUES(?,?,?)", (a[0], t, x))
    c.execute("INSERT INTO notes_hist VALUES(?,?,?)", (a[0], t, x)); return 0

# ------------------------------------------------------------------ the scheduler
from coordinator.daemon import daemon   # noqa: E402

def main(a):
    if not a or a[0] in ("-h", "--help", "help"): print(__doc__); return 0 if a else 2
    if a[0] in ("daemon", "web"):   # (kill -USR1 PID: every thread's stack to the journal - ptrace is off on the desk)
        import faulthandler, signal; faulthandler.register(signal.SIGUSR1, all_threads=True)
        # (a stop ends the process at once: Python's own exit froze the web's poller thread mid-write on q.db - the main
        # thread gone, the process a zombie holding q.db's write lock and the port until killed; the daemon locked out
        # and the dashboard down at every restart, 2026-12-11. An interrupted write is rolled back by SQLite)
        signal.signal(signal.SIGTERM, lambda *_: os._exit(0)); signal.signal(signal.SIGINT, lambda *_: os._exit(130))
    if a[0] in ("run", "metric"):
        from coordinator import runs; return runs.cli(CFG, db, a[1:] if a[0] == "run" else ["metric"] + a[1:])
    if a[0] == "gate":
        from coordinator import gate; return gate.cli(CFG, a[1:])
    if a[0] == "web":
        from coordinator import web; return web.serve(CFG)
    if a[0] == "cache":   # (the site's [cache] into cache.sh's environment; what is set already wins - an instance's own)
        k = CFG.get("cache", {}); env = dict(os.environ)
        for e, v in (("COORD_CACHE_DIR", k.get("dir")), ("COORD_CACHE_REPO", k.get("repo")), ("HF_TOKEN_FILE", k.get("token_file"))):
            if v and not env.get(e): env[e] = os.path.expanduser(v)
        os.execve("/bin/sh", ["sh", os.path.join(os.path.dirname(os.path.realpath(__file__)), "cache.sh")] + a[1:], env)
    if a[0] == "eff":
        from coordinator import eff; c = db(); eff.schema(c); return eff.cli(CFG, c, a[1:])
    if a[0] == "prof":   # (coord prof [owner|gpu|job|phases] [--days=N]: $ by phase and by owner, GPU or job; phases: the jobs' timelines)
        from coordinator import eff; c = db(); eff.schema(c); return eff.prof_cli(CFG, c, a[1:])
    if a[0] == "flags":   # (the low-GPU flags, by owner: state/flags/OWNER/JOB)
        fd = os.path.join(CFG["state_dir"], "flags")
        for o in sorted(os.listdir(fd)) if os.path.isdir(fd) else []:
            for f in sorted(os.listdir(os.path.join(fd, o))): print(o, open(os.path.join(fd, o, f)).read().strip())
        return 0
    f = {"submit": submit, "ls": ls, "status": status, "wait": lambda x: waitjobs([int(i) for i in x if i != "-f"], logs="-f" in x), "logs": logs,   # (wait -f: the log streamed meanwhile, as run.sh asks)
         "fetch": fetch, "cancel": cancel, "pools": pools, "heal": heal, "note": note, "daemon": lambda x: daemon(CFG)}.get(a[0])
    if not f: print(__doc__); return 2
    return f(a[1:])

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]) or 0)
