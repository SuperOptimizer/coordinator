"""The dashboard's wider view, polled in the web process (read-only towards everything it watches; it writes only its own
spend samples): alerts, host health, spend over time, gate history, landings, the vast market, countdowns and milestones,
and the site's own typed panels. Everything site-specific comes from config [web] (see config.example.toml):

  cgroups = {NAME = "/sys/fs/cgroup/..."}      memory per cgroup (current, max)
  disks = ["/", "/data"]                        disk use
  countdowns = [{name = "...", t = "2027-01-10"}]
  milestones = "PATH.json" | "cmd:SHELL"       [{id, name, date, status}] maintained by whoever owns the plan
  best = {project = "...", harness = "mean(a.auc,b.auc)" | [...]}   the best checkpoint row (a list: the first that scores)
  budgets = [{name, dollars, start_credit}]     gauges (a budget not started: no start_credit)
  phase_end = "2027-01-10"                      projected spend to then, at the current burn
  repos = {NAME = "git URL"}                    landings: main's last commits (mirrors under STATE/mirrors)
  lock_files = {NAME = "path"}                  per repo: commits touching it show the file's hash (a toolchain lock)
  market = [{name = "5090", gpu = ["RTX 5090"], ngpu = 1}]   the cheapest offers, bid and on-demand, every 15 min
  agents = ["name", ...]                        the agents expected to post `coord note`: listed, "silent" when quiet
  owner_dirs = {"PREFIX" = "DIR"}               instances of another tool: DIR/NAME/owner holds the owning pid or name
  alerts = {NAME = "shell command"}             each output line is an alert
  json = {NAME = {cmd = "...", every = 300}}    typed panels: {"type": "table", "cols": [...], "rows": [[...]]},
                                                {"type": "series", "series": {"name": [[x, y], ...]}, "y": "unit"},
                                                {"type": "kv", "items": {"k": "v"}}; a "alerts": [...] key adds alerts
  gate_history = "shell command"                JSON lines, one per gate batch of another queue (compared with ours):
                                                {"t", "shas": [...], "verdict", "wall", "cost", "gb", "culprit", "slow": [[job, s]],
                                                "failed": [...], "warm": hit fraction}
Thresholds: [web.thresholds] gpu_idle_min (5), queue_stall_min (30), agent_silent_min (60), instance_idle_min (10)."""
import glob, json, os, re, subprocess, threading, time
import contextlib, sqlite3
from coordinator.common import rdb as db
W = threading.Lock()   # (the dashboard's writes, one at a time on its shared connection)
_try = lambda: contextlib.suppress(sqlite3.OperationalError)

C = {"host": {}, "gpu": {}, "dstate": [], "market": {}, "landings": {}, "json": {}, "alerts_cmd": {}, "gatehist": [],
     "instances": [], "idle_since": {}}
SECRET_RE = re.compile(r"(hf_[A-Za-z0-9]{20,}|gh[pousr]_[A-Za-z0-9]{20,}|Bearer\s+\S+|[A-Fa-f0-9]{48,})")
def scrub(t): return SECRET_RE.sub("<redacted>", t)

def sh(cmd, timeout=60):
    try: return scrub(subprocess.run(cmd, shell=isinstance(cmd, str), capture_output=True, text=True, timeout=timeout,
                                     stdin=subprocess.DEVNULL).stdout)
    except Exception as e: return ""

def schema(c):
    c.executescript("""CREATE TABLE IF NOT EXISTS spend(t REAL PRIMARY KEY, credit REAL, burn REAL, by TEXT);
    CREATE TABLE IF NOT EXISTS hist(t REAL, k TEXT, v REAL); CREATE INDEX IF NOT EXISTS hist_kt ON hist(k, t);
    CREATE TABLE IF NOT EXISTS notes_hist(agent TEXT, t REAL, text TEXT);""")

def record(kv):
    """samples for the charts' history (STATE/q.db hist: kept 15 days)"""
    if not kv or "_cfg" not in C: return
    c = db(C["_cfg"]["state_dir"], write=True); now = time.time()
    with W, _try():   # (best-effort: a sample lost to a busy q.db is a gap in a chart, the daemon must never wait on it)
        c.executemany("INSERT INTO hist VALUES(?,?,?)", [(now, k, float(v)) for k, v in kv.items() if isinstance(v, (int, float))])
        if now - C.get("pruned", 0) > 3600:
            C["pruned"] = now; c.execute("DELETE FROM hist WHERE t < ?", (now - 15 * 86400,))

def sample(cfg, cache):   # every 60 s: GPU use per GPU, jobs running and queued, GPUs busy
    kv = {}
    for g in C["host"].get("gpus", []):
        kv[f"gpu.desk{g['index']}.util"] = g["util"] or 0; kv[f"gpu.desk{g['index']}.mem"] = (g["mem"] or 0) / 1024
    for n, g in (cache.get("gpus") or {}).items():
        if n.startswith("vast:") and isinstance(g, dict): kv[f"gpu.{n}.util"] = g["util"]; kv[f"gpu.{n}.mem"] = g["mem"] / 1024
    kv["gpus.busy"] = sum(1 for k, v in kv.items() if k.endswith(".util") and v > 5)
    c = db(cfg["state_dir"])
    for st in ("running", "queued"): kv[f"jobs.{st}"] = c.execute("SELECT count(*) n FROM jobs WHERE state=?", (st,)).fetchone()["n"]
    record(kv)

def series(c, prefix, since, bucket):
    """{key: [[t, mean v]]} of hist keys under prefix, bucketed"""
    out = {}
    for r in c.execute("SELECT k, CAST(t / ? AS INTEGER) * ? AS b, avg(v) v FROM hist WHERE k LIKE ? AND t > ? GROUP BY k, b ORDER BY b",
                       (bucket, bucket, prefix + "%", time.time() - since)):
        out.setdefault(r["k"], []).append([r["b"], round(r["v"], 4)])
    return out

# ---------------------------------------------------------------- host health
_cpu = [None]
def host(cfg):
    w = cfg["web"]; h = {"t": time.time()}
    try:
        a = [int(x) for x in open("/proc/stat").readline().split()[1:8]]
        if _cpu[0]:
            d = [x - y for x, y in zip(a, _cpu[0])]; tot = sum(d) or 1
            h["cpu"] = round(100 * (1 - (d[3] + d[4]) / tot), 1)
        _cpu[0] = a
        h["ncpu"] = os.cpu_count(); h["load"] = open("/proc/loadavg").read().split()[:3]
        m = {l.split(":")[0]: int(l.split()[1]) for l in open("/proc/meminfo")}
        h["mem"] = {"total_gb": m["MemTotal"] / 2**20, "avail_gb": m["MemAvailable"] / 2**20}
        h["uptime_s"] = float(open("/proc/uptime").read().split()[0])
    except Exception: pass
    cg = {}
    for n, p in w.get("cgroups", {}).items():
        for q in sorted(glob.glob(p)):   # (a glob: a scope's name may carry a run id)
            try:
                cur = int(open(os.path.join(q, "memory.current")).read())
                mx = open(os.path.join(q, "memory.max")).read().strip()
                cg[n if q == p else f"{n}:{os.path.basename(q)}"] = {"gb": cur / 2**30, "max_gb": None if mx == "max" else int(mx) / 2**30}
            except Exception: pass
    h["cgroups"] = cg
    dk = {}
    for p in w.get("disks", ["/"]):
        try: s = os.statvfs(p); dk[p] = {"total_gb": s.f_blocks * s.f_frsize / 2**30, "free_gb": s.f_bavail * s.f_frsize / 2**30}
        except Exception: pass
    h["disks"] = dk
    g = []
    o = sh(["nvidia-smi", "--query-gpu=index,name,temperature.gpu,power.draw,power.limit,clocks.sm,clocks.mem,utilization.gpu,memory.used,memory.total",
            "--format=csv,noheader,nounits"], 20)
    now = time.time()
    for l in o.splitlines():
        x = [v.strip() for v in l.split(",")]
        if len(x) != 10: continue
        num = lambda v: float(v) if re.match(r"^[0-9.]+$", v) else None
        r = {"index": int(x[0]), "name": x[1], "temp": num(x[2]), "power": num(x[3]), "plimit": num(x[4]), "sm_mhz": num(x[5]),
             "mem_mhz": num(x[6]), "util": num(x[7]), "mem": num(x[8]), "memtot": num(x[9])}
        k = r["index"]   # (at 0% while holding memory since when: a wedged or stalled job)
        if (r["util"] or 0) == 0 and (r["mem"] or 0) > 1024: C["idle_since"].setdefault(k, now)
        else: C["idle_since"].pop(k, None)
        r["idle_held_s"] = now - C["idle_since"][k] if k in C["idle_since"] else 0
        g.append(r)
    h["gpus"] = g
    # (processes in D state holding an NVIDIA device: the sign of a driver wedge)
    ds = []
    for p in os.listdir("/proc"):
        if not p.isdigit(): continue
        try:
            st = open(f"/proc/{p}/stat").read(); s = st[st.rindex(")") + 2]
            if s != "D": continue
            if any("nvidia" in os.readlink(f"/proc/{p}/fd/{f}") for f in os.listdir(f"/proc/{p}/fd")):
                try: wc = open(f"/proc/{p}/wchan").read().strip() or "?"
                except Exception: wc = "?"
                ds.append({"pid": int(p), "wchan": wc, "cmd": open(f"/proc/{p}/cmdline").read().replace("\0", " ")[:100]})
        except Exception: pass
    # (only a pid in D in 3 polls running and for 2 min: a moment in D is ordinary - disk I/O, a context torn down at
    # exit; recon's brief I/O waits fired the alert at 10 s, 2026-12-11)
    seen = C.setdefault("dseen", {}); now = time.time()
    for k in list(seen):
        if k not in {d["pid"] for d in ds}: seen.pop(k)
    for d in ds: t0, n = seen.get(d["pid"], (now, 0)); seen[d["pid"]] = (t0, n + 1)
    h["dstate"] = [dict(d, held_s=now - seen[d["pid"]][0], polls=seen[d["pid"]][1]) for d in ds
                   if seen[d["pid"]][1] >= 3 and now - seen[d["pid"]][0] >= 120]
    try: h["health"] = json.load(open(os.path.join(cfg["state_dir"], "health.json")))
    except Exception: h["health"] = {}
    C["host"] = h

# ---------------------------------------------------------------- money over time
def sample_spend(cfg, money):
    if not money or "credit" not in money: return
    c = db(cfg["state_dir"])
    last = c.execute("SELECT max(t) t FROM spend").fetchone()["t"] or 0
    if time.time() - last < 300: return
    with W, _try(): db(cfg["state_dir"], write=True).execute("INSERT OR REPLACE INTO spend VALUES(?,?,?,?)", (time.time(), money["credit"], money["burn"], json.dumps(money["by_purpose"])))

def spend(cfg, money):
    """$/h per purpose over time, cumulative per purpose (the rate integrated), budgets as gauges, the projection"""
    c = db(cfg["state_dir"]); w = cfg["web"]
    rows = c.execute("SELECT * FROM spend WHERE t > ? ORDER BY t", (time.time() - 14 * 86400,)).fetchall()
    series, cum, prev = {}, {}, None
    for r in rows:
        by = json.loads(r["by"]); by["total"] = r["burn"]
        for k, v in by.items(): series.setdefault(k, []).append([r["t"], v])
        if prev:
            dt = min(r["t"] - prev["t"], 900) / 3600   # (a gap in sampling: not counted past 15 min)
            for k, v in json.loads(prev["by"]).items(): cum[k] = cum.get(k, 0) + v * dt
        prev = r
    credit = (money or {}).get("credit"); burn = (money or {}).get("burn") or 0
    gauges = []
    for b in w.get("budgets", []):
        sp = max(b["start_credit"] - credit, 0) if credit is not None and b.get("start_credit") is not None else 0
        gauges.append({"name": b["name"], "dollars": b["dollars"], "spent": sp})
    proj = None
    if w.get("phase_end"):
        try:
            end = time.mktime(time.strptime(w["phase_end"], "%Y-%m-%d"))
            proj = {"end": w["phase_end"], "hours": max(end - time.time(), 0) / 3600}
            proj["dollars"] = proj["hours"] * burn
        except Exception: pass
    return {"series": {k: v[-600:] for k, v in series.items()}, "cumulative": cum, "gauges": gauges, "projection": proj,
            "provider": {"vast": burn}}

# ---------------------------------------------------------------- the market, landings, typed panels, alert commands
def market(cfg):
    if not cfg["vast"]["enabled"] or not cfg["web"].get("market"): return
    from coordinator.vast import Vast
    v = Vast(cfg); out = {}
    for m in cfg["web"]["market"]:
        r = {"name": m["name"]}
        for bid in (True, False):
            try: os_ = v.search({"gpu": m.get("gpu"), "ngpu": m.get("ngpu", 1)}, bid=bid, n=50)
            except Exception as e: r["error"] = str(e)[:120]; continue
            os_.sort(key=lambda o: o["_rate"])
            k = "bid" if bid else "ondemand"
            r[k] = [{"rate": round(o["_rate"], 3), "tb": round((o.get("inet_down_cost") or 0) * 1000, 2),
                     "down": int(o.get("inet_down") or 0), "rel": round(o.get("reliability2") or 0, 3),
                     "where": (o.get("geolocation") or "")[-2:]} for o in os_[:3]]
            r[k + "_n"] = len(os_)
        out[m["name"]] = r
    C["market"] = {"t": time.time(), "rows": out}
    kv = {}
    for n, r in out.items():
        kv[f"mkt.{n}.n"] = r.get("bid_n") or 0
        if r.get("bid"): kv[f"mkt.{n}.bid"] = r["bid"][0]["rate"]
        if r.get("ondemand"): kv[f"mkt.{n}.od"] = r["ondemand"][0]["rate"]
    record(kv)

def lockhash(t):
    """a lock file's hash as its tools compute it: comments, blank lines and runs of blanks dropped, then sha256
    (sed 's/#.*//' | tr '\\t' ' ' | tr -s ' ' | sed 's/^ //;s/ $//' | grep -v '^$' | sha256sum)"""
    import hashlib
    ls = [re.sub(" +", " ", l.split("#", 1)[0].replace("\t", " ")).strip() for l in t.splitlines()]
    return hashlib.sha256("".join(l + "\n" for l in ls if l).encode()).hexdigest() if t.strip() else ""

def landings(cfg):
    w = cfg["web"]; d = os.path.join(cfg["state_dir"], "mirrors"); os.makedirs(d, exist_ok=True); out = {}; days = {}
    for n, url in w.get("repos", {}).items():
        m = os.path.join(d, n + ".git")
        if not os.path.isdir(m): subprocess.run(["git", "clone", "-q", "--bare", "--filter=blob:none", url, m], capture_output=True, timeout=600)
        subprocess.run(["git", "-C", m, "fetch", "-q", "origin", "+refs/heads/main:refs/heads/main"], capture_output=True, timeout=300)
        lf = w.get("lock_files", {}).get(n)
        lines = sh(["git", "-C", m, "log", "-15", "--format=%H%x09%ct%x09%an%x09%s", "main"], 60).splitlines()
        cs = []
        for l in lines:
            x = l.split("\t", 3)
            if len(x) < 4: continue
            r = {"sha": x[0][:10], "t": int(x[1]), "author": x[2][:20], "subject": x[3][:120]}
            if lf and sh(["git", "-C", m, "diff-tree", "--no-commit-id", "--name-only", "-r", x[0], "--", lf], 30).strip():
                r["lock"] = lockhash(sh(["git", "-C", m, "show", f"{x[0]}:{lf}"], 30))[:12]
            cs.append(r)
        out[n] = cs
        dd = {}
        for t in sh(["git", "-C", m, "log", "--since=35.days", "--format=%ct", "main"], 60).split():
            k = time.strftime("%Y-%m-%d", time.localtime(int(t))); dd[k] = dd.get(k, 0) + 1
        days[n] = dd
    C["landings"] = {"t": time.time(), "repos": out, "days": days}

def jsonpanels(cfg, force=False):
    for n, p in cfg["web"].get("json", {}).items():
        last = C["json"].get(n, {}).get("_t", 0)
        if not force and time.time() - last < float(p.get("every", 300)): continue
        try: v = json.loads(sh(p["cmd"], float(p.get("timeout", 120))) or "null") or {}
        except Exception as e: v = {"type": "kv", "items": {"error": str(e)[:200]}}
        v["_t"] = time.time(); C["json"][n] = v
        if isinstance(v.get("hist"), dict): record({f"feed.{n}.{k}": x for k, x in v["hist"].items()})   # (a panel's numbers kept over time)

def alertcmds(cfg):
    for n, cmd in cfg["web"].get("alerts", {}).items():
        C["alerts_cmd"][n] = [l.strip() for l in sh(cmd, 60).splitlines() if l.strip()][:20]
    gh = cfg["web"].get("gate_history")
    if gh:
        rows = []
        for l in sh(gh, 120).splitlines():
            try: rows.append(json.loads(l))
            except Exception: pass
        C["gatehist"] = rows[-60:]

def owner_of(cfg, label):
    """who holds an instance: ours (cq-*: the coordinator's host and job), else a site directory of owner files
    ([web] owner_dirs = {"PREFIX" = "DIR"}: DIR/NAME/owner, a pid or a name) - {"by", "live", "what"}"""
    p = cfg["vast"]["label_prefix"]
    if label.startswith(p):
        c = db(cfg["state_dir"]); h = c.execute("SELECT * FROM hosts WHERE name=?", ("vast:" + label[len(p):],)).fetchone()
        if not h: return {"by": "coordinator", "live": False, "what": "not in the database"}
        return {"by": "coordinator", "live": True, "what": f"{h['state']}" + (f" job {h['job']}" if h["job"] else "") +
                f" for {json.loads(h['info'] or '{}').get('for') or '-'}"}
    for pre, d in cfg["web"].get("owner_dirs", {}).items():
        if not label.startswith(pre): continue
        try: o = open(os.path.join(d, label[len(pre):], "owner")).read().split()[0]
        except Exception: return {"by": "?", "live": False, "what": "no owner file"}
        if o.isdigit():
            try: cmd = open(f"/proc/{o}/cmdline").read().replace("\0", " ").strip()
            except Exception: return {"by": f"pid {o}", "live": False, "what": "its process is gone"}
            m = re.search(r"intgate[^ ]*\.sh", cmd)
            return {"by": "gate" if m or label[len(pre):].startswith("gate") else f"pid {o}", "live": True, "what": f"pid {o}: {cmd[:90]}"}
        return {"by": o, "live": True, "what": "agent " + o}
    return {"by": "?", "live": False, "what": "unknown label"}

def gpustat(line):
    """mcuda-smi (our images: their nvidia-smi may not run), else nvidia-smi, over the instance's ssh (the account's key, as the pool and the gate use), 15 s at most"""
    try:
        o = subprocess.run(["sh", "-c", line + " 'Q=--query-gpu=utilization.gpu,memory.used,memory.total; mcuda-smi $Q --format=csv,noheader,nounits 2>/dev/null || nvidia-smi $Q --format=csv,noheader,nounits'"],
                           capture_output=True, text=True, timeout=15, stdin=subprocess.DEVNULL).stdout
        rows = [[float(x) for x in l.split(",")] for l in o.splitlines() if l.count(",") == 2]
        return {"util": sum(r[0] for r in rows) / len(rows), "mem": sum(r[1] for r in rows), "memtot": sum(r[2] for r in rows), "n": len(rows)} if rows else None
    except Exception: return None

def instances(cfg):
    """every instance on the account, any label: status, GPUs, rate, uptime, its owner, and GPU use over ssh (60 s)"""
    if not cfg["vast"]["enabled"]: return
    from coordinator.vast import Vast
    import concurrent.futures as cf
    v = Vast(cfg)
    try: ins = v.instances(all_labels=True)
    except Exception: return
    out = []
    for i in ins:
        lb = i.get("label") or f"(no label) {i.get('id')}"
        r = {"label": lb, "id": i.get("id"), "status": i.get("actual_status") or i.get("cur_state"), "rate": i.get("dph_total"),
             "start": i.get("start_date"), "gpu": i.get("gpu_name"), "ngpu": i.get("num_gpus"), "machine": i.get("machine_id"),
             "msg": (i.get("status_msg") or "")[:120], "owner": owner_of(cfg, lb)}
        r["purpose"] = v.purpose_of(lb[len(cfg["vast"]["label_prefix"]):]) if lb.startswith(cfg["vast"]["label_prefix"]) else \
            "gate" if "gate" in lb else "perf" if "perf" in lb else "pool" if "pool" in lb else "other"
        r["_ssh"] = v.sshline(i) if r["status"] == "running" else None
        out.append(r)
    with cf.ThreadPoolExecutor(8) as ex:
        fs = {ex.submit(gpustat, r["_ssh"]): r for r in out if r["_ssh"]}
        for f_, r in fs.items():
            g = f_.result(); r["gpu_stat"] = g; r["ssh"] = "ok" if g else "no ssh yet"
    for r in out:
        r.pop("_ssh", None)
        if r["status"] != "running": r["ssh"] = r["status"] or "loading"
    C["instances"] = out
    from coordinator import eff   # (the efficiency samples: one row an instance a minute, 30 days)
    with W, _try():
        w = db(cfg["state_dir"], write=True); eff.record(w, out)
        if time.time() - C.get("eff_pruned", 0) > 3600: C["eff_pruned"] = time.time(); eff.prune(w)

def effview(cfg):
    from coordinator import eff
    if cfg["vast"]["enabled"] and time.time() - C.get("charges_t", 0) > 1800:   # (vast's books: every 30 min)
        C["charges_t"] = time.time()
        try:
            with W: eff.fetch_charges(cfg, db(cfg["state_dir"], write=True))
        except Exception as e: print(f"coord web: charges: {e}", flush=True)
    try:
        with W: eff.daily_note(cfg, db(cfg["state_dir"], write=True))   # (yesterday's efficiency: the "infra-eff" note, once a day)
    except Exception as e: print(f"coord web: daily note: {e}", flush=True)
    C["eff"] = eff.view(cfg, db(cfg["state_dir"]))

def poller(cfg, cache):
    t = {}; C["_cfg"] = cfg
    def due(k, s):
        if time.time() - t.get(k, 0) < s: return False
        t[k] = time.time(); return True
    while True:
        for k, s, f in (("host", 15, lambda: host(cfg)), ("inst", 60, lambda: instances(cfg)), ("alerts", 60, lambda: alertcmds(cfg)),
                        ("json", 30, lambda: jsonpanels(cfg)), ("land", 600, lambda: landings(cfg)), ("market", 900, lambda: market(cfg)), ("eff", 120, lambda: effview(cfg)),
                        ("spend", 60, lambda: sample_spend(cfg, cache.get("money"))), ("sample", 60, lambda: sample(cfg, cache))):
            if due(k, s):
                try: f()
                except Exception as e: print(f"coord web: {k}: {e}", flush=True)
        time.sleep(5)

# ---------------------------------------------------------------- what the page gets
def gates(cfg, c):
    out = []
    try:
        for b in c.execute("SELECT * FROM batches ORDER BY id DESC LIMIT 40"):
            kids = json.loads(b["children"] or "[]"); jobs = []
            if kids:
                q = ",".join("?" * len(kids))
                jobs = [dict(r) for r in c.execute(f"SELECT id, state, cost, started, ended, spec FROM jobs WHERE id IN ({q})", kids)]
            mem = [r["sha"] for r in c.execute(f"SELECT sha FROM gates WHERE id IN ({','.join('?' * len(json.loads(b['members'])))})",
                                                    json.loads(b["members"]))] if json.loads(b["members"]) else []
            slow = sorted(((json.loads(j["spec"]).get("cmd", [""])[-1], (j["ended"] or 0) - (j["started"] or 0)) for j in jobs if j["started"]),
                          key=lambda x: -x[1])[:3]
            out.append({"id": b["id"], "repo": b["repo"], "state": b["state"], "t": b["created"],
                        "wall": (b["ended"] or time.time()) - b["created"], "cost": sum(j["cost"] or 0 for j in jobs),
                        "shas": mem, "land": b["land"], "msg": (b["msg"] or "")[:200],
                        "failed": [json.loads(j["spec"]).get("cmd", [""])[-1] for j in jobs if j["state"] == "failed"], "slow": slow})
    except Exception: pass
    # (agreement with the other queue: the same commits, both verdicts)
    other = {}
    for r in C["gatehist"]:
        for s in r.get("shas", []): other[s[:8]] = r.get("verdict")
    for b in out:
        vs = {other.get(s[:8]) for s in b["shas"]} - {None}
        if vs and b["state"] in ("passed", "failed", "landed"):
            mine = "PASS" if b["state"] in ("passed", "landed") else "FAIL"
            b["other"] = "/".join(sorted(vs)); b["agree"] = vs == {mine}
    return {"ours": out, "other": C["gatehist"]}

def prize(cfg, c):
    w = cfg["web"]; out = {"countdowns": [], "milestones": [], "best": None}
    for d in w.get("countdowns", []):
        try: out["countdowns"].append({"name": d["name"], "t": time.mktime(time.strptime(d["t"], "%Y-%m-%d"))})
        except Exception: pass
    if w.get("milestones"):   # (a JSON file; or "cmd:SHELL" printing that JSON, run at most every 5 min)
        src = w["milestones"]
        try:
            if src.startswith("cmd:"):
                if time.time() - C.get("ms_t", 0) > 300: C["ms"] = json.loads(sh(src[4:], 60) or "[]"); C["ms_t"] = time.time()
                out["milestones"] = C.get("ms", [])
            else: out["milestones"] = json.load(open(os.path.expanduser(src)))
        except Exception as e: out["milestones"] = [{"id": "-", "name": f"(milestones: {e})"[:120]}]
    b = w.get("best")
    if b:
        from coordinator import runs as R
        # (harness: an expression, or a list tried in order - the first any checkpoint has: mean(a,b) before a alone)
        for hx in ([b["harness"]] if isinstance(b["harness"], str) else b["harness"]):
            rows = []
            try:
                for r in c.execute("SELECT id FROM runs WHERE project=?", (b["project"],)):
                    rows += R.harness_rows(c, r["id"], hx)
            except Exception: pass
            if rows:
                v, rid, st, ck, sc = max(rows, key=lambda x: x[0])
                out["best"] = {"value": v, "expr": hx, "run": rid, "step": st, "ckpt": ck, "scores": sc}; break
    # (every checkpoint of the project scored, for the harness chart; the site's floor lines, e.g. raw CT)
    if b:
        hs = []
        try:
            for h in c.execute("SELECT h.run, h.ckpt, h.step, h.t, h.scores FROM harness h JOIN runs r ON r.id = h.run WHERE r.project=? ORDER BY h.t",
                               (b["project"],)):
                hs.append({"run": h["run"], "ckpt": h["ckpt"], "step": h["step"], "t": h["t"], "scores": json.loads(h["scores"])})
        except Exception: pass
        out["harness"] = hs[-200:]
    out["floor"] = w.get("harness_floor", {})
    return out

def perf(cfg, c):
    """the tracked runs' throughput: samples/s and step seconds, mean of the last 100 points, by GPU type"""
    from coordinator import runs as R
    out = []
    try:
        for r in c.execute("SELECT * FROM runs WHERE updated > ? ORDER BY updated DESC LIMIT 60", (time.time() - 7 * 86400,)):
            cf = json.loads(r["config"] or "{}"); row = {"run": r["id"], "project": r["project"], "kind": r["kind"], "host": r["host"],
                                                        "gpu": cf.get("gpu") or cf.get("gpu_name"), "ngpu": cf.get("ngpu") or cf.get("world")}
            for k in ("sps", "gpu_s", "mvox_s"):
                p = R.series(c, r["id"], k)[-100:]
                if p: row[k] = sum(x[2] for x in p) / len(p)
            if len(row) > 6: out.append(row)
    except Exception: pass
    return out

def alerts(cfg, st):
    """what bit us, as one list: [level, text]"""
    T = dict({"gpu_idle_min": 5, "queue_stall_min": 30, "agent_silent_min": 60, "instance_idle_min": 10}, **cfg["web"].get("thresholds", {}))
    A = []; h = C["host"]; now = time.time()
    for n, r in (h.get("health") or {}).items():
        if not r.get("ok"): A.append(["bad", f"{n} UNHEALTHY (preflight): {r.get('why')}"])
        for g, x in (r.get("xid") or {}).items():
            if x: A.append(["bad" if not r.get("ok") else "warn", f"GPU {g}: {x} NVRM Xid lines since boot"])
    for d in h.get("dstate", []): A.append(["bad", f"pid {d['pid']} in D state {d.get('held_s', 0) / 60:.0f} min ({d.get('polls', 0)} polls) with an NVIDIA device open, in {d.get('wchan', '?')}: {d['cmd']}"])
    for g in h.get("gpus", []):
        if g["idle_held_s"] > T["gpu_idle_min"] * 60:
            A.append(["warn", f"GPU {g['index']} at 0% for {g['idle_held_s'] / 60:.0f} min holding {g['mem'] / 1024:.1f} GB"])
    for x in st["hosts"]:
        if x["state"] == "unhealthy": A.append(["bad", f"slot {x['name']} unhealthy: {x.get('health') or ''}"])
        if x["kind"] == "vast" and x["state"] == "idle" and now - (x["used"] or now) > T["instance_idle_min"] * 60:
            A.append(["warn", f"{x['name']} idle {(now - x['used']) / 60:.0f} min at ${x['rate']:.3f}/h"])
    # (an instance that dropped mid-job, last 30 min: the daemon requeued the job; this says so)
    try:
        for e in db(cfg["state_dir"]).execute("SELECT * FROM events WHERE t > ? AND msg LIKE 'LOST mid-job%' ORDER BY t DESC LIMIT 5", (now - 1800,)):
            A.append(["warn", f"{e['host']} {e['msg'][0].lower() + e['msg'][1:]} {(now - e['t']) / 60:.0f} min ago; the job was requeued"])
    except Exception: pass
    for i in C["instances"]:
        o = i.get("owner") or {}
        if i["status"] == "running" and not o.get("live") and now - (i.get("start") or now) > 300:
            A.append(["bad", f"vast instance {i['label']} is running unclaimed ({o.get('what', '?')}) at ${i['rate'] or 0:.3f}/h"])
        if i["status"] not in ("running", "loading", None):
            A.append(["bad", f"vast instance {i['label']} is {i['status']} (still billing its disk) ${i['rate'] or 0:.3f}/h"])
    try:   # (a rented GPU under 30% for 10 min: paid for, not used - the alert names the job and its owner, and the owner is flagged)
        from coordinator import eff
        c_ = db(cfg["state_dir"]); pre = cfg["vast"].get("label_prefix", "cq-")
        for r in eff.low_util(c_, T.get("lowgpu_min", 10), T.get("lowgpu_pct", 30), now):
            j = c_.execute("SELECT j.id, j.owner FROM jobs j JOIN hosts h ON h.job = j.id WHERE h.name = ?", ("vast:" + r["inst"][len(pre):],)).fetchone()
            who = f" - job {j['id']} ({j['owner']})" if j else " - no job"
            A.append(["warn", f"vast instance {r['inst']}: GPU under {T.get('lowgpu_pct', 30)}% for {T.get('lowgpu_min', 10)} min (mean {r['av']:.0f}%) at ${r['rate'] or 0:.3f}/h{who}"])
            if j:   # (the owner's flag: state/flags/OWNER/JOB, once a job; `coord flags` lists them)
                fd = os.path.join(cfg["state_dir"], "flags", j["owner"] or "unknown"); os.makedirs(fd, exist_ok=True)
                fp = os.path.join(fd, str(j["id"]))
                if not os.path.exists(fp):
                    open(fp, "w").write(f"{time.strftime('%Y-%m-%d %H:%M')} job {j['id']} on {r['inst']}: GPU mean {r['av']:.0f}% over {T.get('lowgpu_min', 10)} min "
                                        f"at ${r['rate'] or 0:.3f}/h - compiling on the GPU, or a host-bound step\n")
    except Exception: pass
    m = st.get("money") or {}
    if m.get("caps"):
        if m.get("burn", 0) > m["caps"].get("total", 1e9): A.append(["bad", f"burn ${m['burn']:.2f}/h over the total cap ${m['caps']['total']:.2f}/h"])
        for k, v in (m.get("by_purpose") or {}).items():
            if k in m["caps"] and v > m["caps"][k]: A.append(["warn", f"{k} at ${v:.2f}/h over its cap ${m['caps'][k]:.2f}/h"])
    exp = set(st.get("agents_expected") or [])
    for n in st["notes"]:   # (an agent that wrote today - or one the site expects - and has gone quiet)
        if (now - 86400 < n["t"] or n["agent"] in exp) and n["t"] < now - T["agent_silent_min"] * 60:
            A.append(["warn", f"agent {n['agent']} silent {(now - n['t']) / 60:.0f} min"])
    for j in st["jobs"]:
        if j["state"] == "queued" and now - j["created"] > T["queue_stall_min"] * 60 and j["kind"] == "gate":
            A.append(["warn", f"gate job {j['id']} queued {(now - j['created']) / 60:.0f} min"]); break
    for n, ls in C["alerts_cmd"].items():
        for l in ls: A.append(["bad" if l.startswith("!") else "warn", f"{n}: {l.lstrip('!').strip()}"])
    for n, v in C["json"].items():
        for l in v.get("alerts", []) if isinstance(v, dict) else []: A.append(["warn", f"{n}: {l}"])
    return A

def view(cfg, st):
    c = db(cfg["state_dir"])
    hi = {r["name"]: json.loads(r["info"] or "{}").get("health") for r in c.execute("SELECT name, info FROM hosts")}
    for x in st["hosts"]: x["health"] = hi.get(x["name"])
    now = time.time()
    hist = {"gpu": series(c, "gpu.", 86400, 600), "jobs": series(c, "jobs.", 86400, 600), "gpus": series(c, "gpus.", 86400, 600),
            "mkt": series(c, "mkt.", 7 * 86400, 3600), "feed": series(c, "feed.", 14 * 86400, 3600)}
    try: nh = [dict(r) for r in c.execute("SELECT agent, t, substr(text, 1, 160) text FROM notes_hist WHERE t > ? ORDER BY t", (now - 86400,))]
    except Exception: nh = []
    # (hosts renting: the offer being brought up, its machine, and how long since the request)
    for x in st["hosts"]:
        if x["kind"] == "vast" and x["state"] == "renting":
            try:
                cj = json.load(open(os.path.join(cfg["state_dir"], "vast", x["name"].split(":", 1)[1], "create.json")))
                if cj.get("t", 0) >= (x["created"] or 0) - 5: x["renting"] = {"offer": cj.get("offer"), "machine": cj.get("machine"), "gpu": cj.get("gpu"), "rate": cj.get("rate"), "id": cj.get("id"), "since": cj.get("t")}
            except Exception: pass
            x["renting_s"] = now - (x["created"] or now)
    V = cfg["vast"]; st["vastlimits"] = {"caps": V.get("caps", {}), "max_instances": V.get("max_instances"), "max_renting": V.get("max_renting"),
        "idle_destroy_min": round(V.get("idle_destroy", 0) / 60), "interruptible": V.get("interruptible"),
        "kinds": {k: v["max_instances"] for k, v in cfg["kinds"].items() if "max_instances" in v}}
    st["silent_min"] = dict({"agent_silent_min": 60}, **cfg["web"].get("thresholds", {}))["agent_silent_min"]
    return {"alerts": alerts(cfg, st), "host": C["host"], "hist": hist, "instances": C["instances"], "notes_hist": nh, "spend": spend(cfg, st.get("money")), "gates": gates(cfg, c),
            "landings": C["landings"], "market": C["market"], "prize": prize(cfg, c), "perf": perf(cfg, c), "eff": C.get("eff"),
            "json": {k: v for k, v in C["json"].items()}}
