"""Gates: the only route to a repository's main. Requests (a pushed or local commit each) queue per repository; a batch
merges the queued ones onto main, pushes the merge to a temporary ref (instances fetch it), and runs each job of the
repository's gate file (coord-gate.toml at the gated commit, or the site's fallback) as a job of its own. On a pass it
lands: main fast-forwarded to the merge, or - main moved meanwhile - main merged in and pushed, unless main's new commits
touched the batch's files (then gated again). On a failure a batch of several is split in halves (bisection) and each
half gated again; one alone fails. Known failures (the gate file's `known`: "JOB REASON" lines) do not fail a gate.

Site config, per repository: [gates.NAME] workdir (a clone the scheduler's machine can push from), main ("main"),
url (the push URL, default the repo's), ref_prefix ("coord-gate/"), land (false: shadow - verdicts only), file (a fallback gate file), files (scripts shipped to
each job), kind ("gate"), max_members (8)."""
import json, os, re, shlex, subprocess, sys, time, tomllib
from coordinator.common import db, ev, pstart, alive

def gcfg(cfg, repo):
    g = dict({"main": "main", "ref_prefix": "coord-gate/", "land": False, "file": "", "files": [], "kind": "gate",
              "max_members": 8, "where": "vast"}, **cfg.get("gates", {}).get(repo, {}))
    g["workdir"] = os.path.expanduser(g.get("workdir") or os.path.join(cfg["state_dir"], "gate", repo))
    return g

def schema(c):
    c.executescript("""
    CREATE TABLE IF NOT EXISTS gates(id INTEGER PRIMARY KEY, repo TEXT, sha TEXT, src TEXT, owner TEXT, land INTEGER,
        vars TEXT, state TEXT, grp INTEGER DEFAULT 0, batch INTEGER, created REAL, ended REAL, msg TEXT);
    CREATE TABLE IF NOT EXISTS batches(id INTEGER PRIMARY KEY, repo TEXT, members TEXT, state TEXT, base TEXT, sha TEXT,
        children TEXT DEFAULT '[]', pid INTEGER, pstart TEXT, created REAL, ended REAL, msg TEXT, land INTEGER);
    """)

def git(w, *a, check=True):
    r = subprocess.run(["git", "-C", w] + list(a), capture_output=True, text=True)
    if check and r.returncode: raise RuntimeError(f"git {' '.join(a[:3])}: {r.stderr.strip()[:300]}")
    return r.stdout.strip()

# ---------------------------------------------------------------- the CLI: coord gate submit|ls|wait
def cli(cfg, a):
    c = db(cfg["state_dir"]); schema(c)
    if not a or a[0] == "ls":
        for r in c.execute("SELECT * FROM gates ORDER BY id DESC LIMIT 40"):
            print(f'g{r["id"]:<4} {r["state"]:<9} {r["repo"]:<8} {r["sha"][:10]} {r["owner"]:<12} batch {r["batch"] or "-":<4} '
                  f'{"land" if r["land"] else "shadow"}  {r["msg"] or ""}')
        for r in c.execute("SELECT * FROM batches ORDER BY id DESC LIMIT 10"):
            print(f'b{r["id"]:<4} {r["state"]:<9} {r["repo"]:<8} {(r["sha"] or "")[:10]} members {r["members"]} {r["msg"] or ""}')
        return 0
    if a[0] == "submit":
        repo = sha = None; land = None; vars_ = {}; src = os.getcwd(); i = 1
        while i < len(a):
            x = a[i]
            if x == "--land": land = 1; i += 1; continue
            if x == "--shadow": land = 0; i += 1; continue
            v = a[i + 1]
            if x == "-r": repo = v
            elif x == "-s": sha = v
            elif x == "-R": src = v
            elif x == "-v": k, vv = v.split("=", 1); vars_[k] = vv
            else: sys.exit(f"coord gate: unknown option {x}")
            i += 2
        if not repo or repo not in cfg["repos"]: sys.exit("coord gate submit: -r REPO (a configured repo)")
        if not sha: sys.exit("coord gate submit: -s SHA")
        g = gcfg(cfg, repo)
        if land is None or not g["land"]: land = 1 if (land and g["land"]) else 0   # (the site's land switch rules)
        if os.path.isdir(src):   # (a local repository: the sha resolved there, fetched from there by the batch)
            r = subprocess.run(["git", "-C", src, "rev-parse", "--verify", sha + "^{commit}"], capture_output=True, text=True)
            if r.returncode == 0: sha = r.stdout.strip()
        c.execute("BEGIN IMMEDIATE")
        gid = c.execute("INSERT INTO gates(repo,sha,src,owner,land,vars,state,created) VALUES(?,?,?,?,?,?,?,?)",
                        (repo, sha, src, os.environ.get("COORD_OWNER") or os.environ.get("USER", "?"), land,
                         json.dumps(vars_), "queued", time.time())).lastrowid
        ev(c, f"gate g{gid} submitted: {repo} {sha[:10]} ({'land' if land else 'shadow'})"); c.execute("COMMIT")
        print(f"g{gid}"); return 0
    if a[0] == "wait":
        for x in a[1:]:
            gid = int(x.lstrip("g"))
            while True:
                r = c.execute("SELECT * FROM gates WHERE id=?", (gid,)).fetchone()
                if r["state"] in ("passed", "landed", "failed", "conflict"): break
                time.sleep(10)
            print(f"g{gid} {r['state']} {r['msg'] or ''}")
        return 0
    sys.exit("coord gate: submit | ls | wait")

# ---------------------------------------------------------------- the daemon's part: batches started, controllers kept alive
def tick(cfg, c):   # (inside the daemon's transaction: no schema here - executescript would commit it)
    for b in c.execute("SELECT * FROM batches WHERE state IN ('merging','running','landing')").fetchall():
        if not alive(b["pid"], b["pstart"]):   # (a controller lost - a restart: started again, it resumes from the database)
            spawn(cfg, c, b["id"])
    busy = {r["repo"] for r in c.execute("SELECT repo FROM batches WHERE state IN ('merging','running','landing')")}
    for repo in {r["repo"] for r in c.execute("SELECT repo FROM gates WHERE state='queued'")} - busy:
        q = c.execute("SELECT * FROM gates WHERE repo=? AND state='queued' ORDER BY grp DESC, id", (repo,)).fetchall()
        grp = q[0]["grp"]   # (a bisection's halves first, newest split first: they hold a known failure)
        mem = [r for r in q if r["grp"] == grp][:gcfg(cfg, repo)["max_members"]]
        land = 1 if all(r["land"] for r in mem) else 0
        bid = c.execute("INSERT INTO batches(repo,members,state,created,land) VALUES(?,?,?,?,?)",
                        (repo, json.dumps([r["id"] for r in mem]), "merging", time.time(), land)).lastrowid
        for r in mem: c.execute("UPDATE gates SET state='batched', batch=? WHERE id=?", (bid, r["id"]))
        ev(c, f"gate batch b{bid}: {repo} g{' g'.join(str(r['id']) for r in mem)}")
        spawn(cfg, c, bid)

def spawn(cfg, c, bid):
    os.makedirs(os.path.join(cfg["state_dir"], "gate"), exist_ok=True)
    p = subprocess.Popen([sys.executable, "-c", "import sys; sys.path.insert(0, sys.argv[1]); from coordinator import config, gate; "
                          "sys.exit(gate.controller(config.load(), int(sys.argv[2])))",
                          os.path.dirname(os.path.dirname(os.path.realpath(__file__))), str(bid)],
                         start_new_session=True, stdin=subprocess.DEVNULL,
                         stdout=open(os.path.join(cfg["state_dir"], "gate", f"b{bid}.log"), "a"), stderr=subprocess.STDOUT)
    c.execute("UPDATE batches SET pid=?, pstart=? WHERE id=?", (p.pid, pstart(p.pid), bid))

# ---------------------------------------------------------------- one batch's controller
def say(*a): print(time.strftime("%H:%M:%S"), *a, flush=True)

def gatefile(cfg, g, w, sha):
    r = subprocess.run(["git", "-C", w, "show", f"{sha}:coord-gate.toml"], capture_output=True, text=True)
    if r.returncode == 0: return tomllib.loads(r.stdout)
    if g["file"]: return tomllib.load(open(os.path.expanduser(g["file"]), "rb"))
    raise RuntimeError("no coord-gate.toml at the commit and no fallback gate file")

def resolve_vars(w, sha, spec, given):
    out = {}
    for k, v in (spec or {}).items():
        if isinstance(v, dict):
            t = git(w, "show", f"{sha}:{v['file']}", check=False); m = re.search(v["regex"], t)
            if m: out[k] = m.group(1)
        else: out[k] = str(v)
    out.update(given); return out

def controller(cfg, bid):
    c = db(cfg["state_dir"]); schema(c)
    b = c.execute("SELECT * FROM batches WHERE id=?", (bid,)).fetchone()
    g = gcfg(cfg, b["repo"]); w = g["workdir"]; url = g.get("url") or cfg["repos"][b["repo"]]["url"]   # (url: one this machine pushes to)
    mem = [c.execute("SELECT * FROM gates WHERE id=?", (i,)).fetchone() for i in json.loads(b["members"])]
    say(f"batch b{bid}: {b['repo']} {len(mem)} member(s), state {b['state']}")
    def setb(**kw):
        c.execute(f"UPDATE batches SET {', '.join(k + '=?' for k in kw)} WHERE id=?", tuple(kw.values()) + (bid,))
    def setg(r, state, msg=""):
        c.execute("UPDATE gates SET state=?, msg=?, ended=? WHERE id=?", (state, msg, time.time(), r["id"]))
        if state in ("passed", "landed", "failed", "conflict"):
            d = os.path.join(cfg["state_dir"], "done", r["owner"]); os.makedirs(d, exist_ok=True)
            open(os.path.join(d, f"g{r['id']}"), "w").write(f"{state} {msg}\n")
        ev(c, f"gate g{r['id']} {state} {msg}".strip())
    try:
        if not os.path.isdir(os.path.join(w, ".git")):
            os.makedirs(os.path.dirname(w), exist_ok=True); subprocess.run(["git", "clone", "-q", url, w], check=True)
        ref = g["ref_prefix"] + f"b{bid}"
        if b["state"] == "merging":
            git(w, "fetch", "-q", "origin", g["main"]); base = git(w, "rev-parse", "FETCH_HEAD")
            git(w, "checkout", "-q", "--detach", base); git(w, "reset", "-q", "--hard", base)
            ok = []
            for r in mem:
                src = r["src"] if r["src"] and os.path.isdir(r["src"]) else "origin"
                if git(w, "fetch", "-q", src, r["sha"], check=False) == "" and \
                        subprocess.run(["git", "-C", w, "cat-file", "-e", r["sha"] + "^{commit}"]).returncode:
                    setg(r, "failed", "commit not found"); continue
                m = subprocess.run(["git", "-C", w, "-c", "user.name=coordinator", "-c", "user.email=coordinator@users.noreply.github.com",
                                    "merge", "-q", "--no-ff", "--no-edit", "-m", f"coord gate b{bid}: merge {r['sha'][:10]}", r["sha"]],
                                   capture_output=True, text=True)
                if m.returncode:
                    subprocess.run(["git", "-C", w, "merge", "--abort"], capture_output=True)
                    setg(r, "conflict", "does not merge onto main with the batch: merge main into it"); continue
                ok.append(r)
            if not ok: setb(state="done", ended=time.time(), msg="nothing merged"); return 0
            sha = git(w, "rev-parse", "HEAD")
            git(w, "push", "-q", "-f", "origin", f"{sha}:refs/heads/{ref}")
            setb(state="running", base=base, sha=sha, members=json.dumps([r["id"] for r in ok]))
            mem = ok; b = c.execute("SELECT * FROM batches WHERE id=?", (bid,)).fetchone()
            say(f"merged {len(ok)} onto {base[:10]}: {sha[:10]} pushed as {ref}")
        sha, base = b["sha"], b["base"]
        kids = json.loads(b["children"] or "[]")
        if b["state"] == "running" and not kids:
            gf = gatefile(cfg, g, w, sha)
            vars_ = resolve_vars(w, sha, gf.get("vars"), {k: v for r in mem for k, v in json.loads(r["vars"] or "{}").items()})
            wt = os.path.join(cfg["state_dir"], "gate", f"wt-b{bid}")
            subprocess.run(["git", "-C", w, "worktree", "add", "-q", "--detach", wt, sha], check=True, capture_output=True)
            try:
                env = dict(os.environ, **vars_)
                fl = {os.path.basename(f): open(os.path.expanduser(f)).read() for f in g["files"]}
                for n, t in fl.items(): open(os.path.join(wt, n), "w").write(t)
                lst = subprocess.run(gf["list"], shell=True, cwd=wt, capture_output=True, text=True, env=env, timeout=300).stdout
            finally:
                subprocess.run(["git", "-C", w, "worktree", "remove", "--force", wt], capture_output=True)
            jobs = []
            for l in lst.splitlines():
                p = l.split()
                if p: jobs.append((p[0], float(p[1]) if len(p) > 1 else 300, float(p[2]) if len(p) > 2 else 0,
                                   p[3] if len(p) > 3 else g["where"]))   # (a 4th column: where the job runs, local | vast)
            jobs.sort(key=lambda j: -j[1])   # (longest first: they are submitted first, so placed first in their class)
            fac = float(gf.get("maxtime_factor", 4))
            c.execute("BEGIN IMMEDIATE")
            for name, secs, gb, where in jobs:
                spec = {"cmd": shlex.split(gf["run"]) + [name], "kind": g["kind"], "owner": f"gate-b{bid}", "where": where,
                        "repo": b["repo"], "sha": sha, "vars": vars_, "env": {}, "gpu": [], "ngpu": 1, "vram": gb,
                        "maxtime": int(secs * fac + 900), "files": fl, "cwd": None, "fetch": [], "secrets": gf.get("secrets", []),
                        "after": [], "arms": [], "gate": {"batch": bid, "job": name}}
                kids.append(c.execute("INSERT INTO jobs(owner,kind,spec,state,created) VALUES(?,?,?,?,?)",
                                      (spec["owner"], spec["kind"], json.dumps(spec), "queued", time.time() - secs / 1e6)).lastrowid)
            c.execute("UPDATE batches SET children=? WHERE id=?", (json.dumps(kids), bid)); c.execute("COMMIT")
            say(f"{len(jobs)} jobs submitted: {kids[0]}..{kids[-1]}")
        if b["state"] == "running":
            while True:
                rs = [c.execute("SELECT id, state, rc, spec FROM jobs WHERE id=?", (k,)).fetchone() for k in kids]
                if all(r["state"] not in ("queued", "running", "cancelling") for r in rs): break
                time.sleep(15)
            known = set()
            gf = gatefile(cfg, g, w, sha)
            if gf.get("known"):
                for l in git(w, "show", f"{sha}:{gf['known']}", check=False).splitlines():
                    if l.strip() and not l.startswith("#"): known.add(l.split()[0])
            res = {json.loads(r["spec"])["gate"]["job"]: r["state"] for r in rs}
            fails = sorted(j for j, s in res.items() if s != "done" and j not in known)
            kf = sorted(j for j, s in res.items() if s != "done" and j in known)
            summary = f"{len(res)} jobs, {len(fails)} failed" + (f": {' '.join(fails)}" if fails else "") + \
                (f"; known: {' '.join(kf)}" if kf else "")
            say(summary)
            json.dump({"sha": sha, "base": base, "results": res, "fails": fails, "known": kf},
                      open(os.path.join(cfg["state_dir"], "gate", f"b{bid}.json"), "w"), indent=1)
            if fails:
                if len(mem) > 1:   # (bisection: each half gated again, a group of its own)
                    top = (c.execute("SELECT max(grp) m FROM gates").fetchone()["m"] or 0)
                    h = len(mem) // 2
                    for k, r in enumerate(mem):
                        c.execute("UPDATE gates SET state='queued', batch=NULL, grp=? WHERE id=?", (top + 1 + (k >= h), r["id"]))
                    ev(c, f"gate batch b{bid} failed ({' '.join(fails)}): split in halves")
                else: setg(mem[0], "failed", summary)
                setb(state="failed", ended=time.time(), msg=summary)
            else:
                setb(state="landing" if b["land"] else "passed", msg=summary)
                if not b["land"]:
                    for r in mem: setg(r, "passed", f"shadow: {summary}")
            b = c.execute("SELECT * FROM batches WHERE id=?", (bid,)).fetchone()
        if b["state"] == "landing":
            git(w, "fetch", "-q", "origin", g["main"]); main = git(w, "rev-parse", "FETCH_HEAD")
            if main == base: push = sha
            else:
                mine = set(git(w, "diff", "--name-only", base, sha).split())
                theirs = set(git(w, "diff", "--name-only", base, main).split())
                if mine & theirs:   # (main changed the same files: gated again on the new main)
                    for r in mem: c.execute("UPDATE gates SET state='queued', batch=NULL WHERE id=?", (r["id"],))
                    setb(state="regate", ended=time.time(), msg="main moved over the same files: gated again")
                    say("main moved over the batch's files: regate"); return 0
                git(w, "checkout", "-q", "--detach", sha)
                subprocess.run(["git", "-C", w, "-c", "user.name=coordinator", "-c", "user.email=coordinator@users.noreply.github.com",
                                "merge", "-q", "--no-edit", "-m", f"coord gate b{bid}: onto main", main], check=True, capture_output=True)
                push = git(w, "rev-parse", "HEAD")
            git(w, "push", "-q", "origin", f"{push}:refs/heads/{g['main']}")
            for r in mem: setg(r, "landed", f"main {push[:10]}")
            setb(state="landed", ended=time.time(), msg=f"main {push[:10]}")
            say(f"landed: main {push[:10]}")
        return 0
    except Exception as e:
        say(f"error: {type(e).__name__}: {e}")
        for r in mem:
            if c.execute("SELECT state FROM gates WHERE id=?", (r["id"],)).fetchone()["state"] == "batched": setg(r, "failed", f"gate error: {e}"[:300])
        setb(state="error", ended=time.time(), msg=str(e)[:300]); return 1
    finally:
        b = c.execute("SELECT * FROM batches WHERE id=?", (bid,)).fetchone()
        if b["state"] not in ("merging", "running", "landing"):
            subprocess.run(["git", "-C", w, "push", "-q", "origin", f":refs/heads/{g['ref_prefix']}b{bid}"], capture_output=True)
