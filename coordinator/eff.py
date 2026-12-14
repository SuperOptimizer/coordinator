"""GPU efficiency: what the rented GPUs did with the time they were billed for.

Samples: every instance on the account (any label) every 60 s - status, rate, GPU utilization and memory over ssh
(insight.instances) - in q.db isamp, 30 days. Phases, per instance, from the samples and the jobs that ran on it:
  boot      billed, not up yet (loading, or running with no ssh before its first answer)
  prep      a gate's prep on it (fetch, mcc, cache pull: intgate's time.log)
  busy      a job running, the GPU busy (utilization-weighted: 40% for a minute is 24 s busy, 36 s idle)
  jobidle   a job running, the GPU idle (compiling on the CPU, I/O, waiting)
  idle      up, no job
  down      billed but stopped / unreachable after it was up (a stopped instance bills its disk; teardown)
  unknown   a job running, GPU use not sampled (a gate pod from before sampling began: intgate's own record)
Efficiency = GPU-busy hours / billed hours; wasted $ = the billed $ of every second the GPU was not busy.
Jobs: the coordinator's jobs on vast hosts (host vast:N is instance LABEL_PREFIX+N) and the gates' jobs on their pods
(intgate time.log, host pod:N is instance POD_PREFIX+N)."""
import glob, json, os, time

KEEP = 30 * 86400
PH = ("busy", "jobidle", "prep", "boot", "idle", "down", "unknown")

def schema(c):
    c.executescript("""CREATE TABLE IF NOT EXISTS isamp(t REAL, inst TEXT, status TEXT, rate REAL, ngpu INTEGER, util REAL,
        mem REAL, memtot REAL);
    CREATE INDEX IF NOT EXISTS isamp_t ON isamp(t); CREATE INDEX IF NOT EXISTS isamp_it ON isamp(inst, t);
    CREATE TABLE IF NOT EXISTS vcharge(day REAL, label TEXT, source TEXT, gpu REAL, disk REAL, bw REAL, total REAL,
        PRIMARY KEY(day, source));""")

def fetch_charges(cfg, c, days=2, now=None):
    """vast's own per-instance charges (GET charges/, per day: GPU, disk, bandwidth) into vcharge - what each instance
    cost by vast's books, to explain what the sampled accounting does not ("unaccounted")"""
    import json as J, urllib.parse as U
    from coordinator.vast import Vast
    now = now or time.time(); v = Vast(cfg); rows = []; tok = None
    f = {"day": {"gte": int(day_start(now) - (days - 1) * 86400), "lte": int(now)}}
    for _ in range(20):
        q = {"select_filters": J.dumps(f)}
        if tok: q["after_token"] = tok   # (the reply's next_token goes back as after_token)
        r = v.call("GET", "charges/?" + U.urlencode(q))
        for x in r.get("results") or []:
            if x.get("type") != "instance": continue
            it = {i.get("type"): i.get("amount") or 0 for i in x.get("items") or []}
            rows.append((x.get("start"), (x.get("metadata") or {}).get("label") or "", x.get("source") or "",
                         it.get("gpu", 0), it.get("disk", 0), it.get("bwu", 0) + it.get("bwd", 0), x.get("amount") or 0))
        tok = r.get("next_token")
        if not tok: break
    c.executemany("INSERT OR REPLACE INTO vcharge VALUES(?,?,?,?,?,?,?)", rows)
    return len(rows)

def charges(c, t0, t1):
    """vast's charges for the days [t0, t1] touches: totals by kind, and by label"""
    try: rs = c.execute("SELECT * FROM vcharge WHERE day >= ? AND day < ?", (day_start(t0) - 1, t1)).fetchall()
    except Exception: return None
    if not rs: return None
    by = {}
    for r in rs:
        b = by.setdefault(r["label"] or r["source"], {"gpu": 0.0, "disk": 0.0, "bw": 0.0, "total": 0.0})
        for k in ("gpu", "disk", "bw", "total"): b[k] += r[k] or 0
    return {"gpu": sum(b["gpu"] for b in by.values()), "disk": sum(b["disk"] for b in by.values()),
            "bw": sum(b["bw"] for b in by.values()), "total": sum(b["total"] for b in by.values()), "by": by}

def record(c, inst, now=None):
    """insight.instances' rows -> one isamp row each (best-effort, the caller's write connection)"""
    now = now or time.time()
    rows = [(now, i["label"], i.get("status") or "", i.get("rate") or 0, i.get("ngpu") or 1,
             (i.get("gpu_stat") or {}).get("util"), (i.get("gpu_stat") or {}).get("mem"), (i.get("gpu_stat") or {}).get("memtot"))
            for i in inst]
    if rows: c.executemany("INSERT INTO isamp VALUES(?,?,?,?,?,?,?,?)", rows)

def prune(c, now=None): c.execute("DELETE FROM isamp WHERE t < ?", ((now or time.time()) - KEEP,))

# ---------------------------------------------------------------- job intervals
def gate_runs(cfg, t0, t1):
    """the gates' pods in [t0, t1]: {inst: {"iv": [(a, b, kind, name)], "billed": (a, b, rate) or None}} from intgate's
    WORK dirs (time.log: step|host|start|end|exit|note; podusage: NAME RATE SECONDS GB_IN GB_OUT COST)"""
    E = cfg.get("eff", {}); out = {}
    for tl in glob.glob(E.get("gate_logs", "")) if E.get("gate_logs") else []:
        try:
            if os.path.getmtime(tl) < t0: continue
            lines = [l.rstrip("\n").split("|") for l in open(tl) if l.count("|") >= 4 and not l.startswith("#")]
        except OSError: continue
        run = os.path.basename(os.path.dirname(tl)); ends = []
        for f in lines:
            step, host = f[0], f[1]
            try: a, b = float(f[2]), float(f[3])
            except ValueError: continue
            ends.append(b)
            if not host.startswith("pod:") or b < t0 or a > t1: continue
            n = E.get("pod_prefix", "") + host[4:]
            o = out.setdefault(n, {"iv": [], "billed": None, "run": run})
            if step == "prep": o["iv"].append((a, b, "prep", "prep"))
            elif step in ("fetch nwc", "build mcc", "fetch cache (HF)") or step.startswith(("fetch ", "seed ", "pull ", "push ")): pass
            else: o["iv"].append((a, b, "job", f"gate {run.split('-')[1] if '-' in run else run}: {step}"))
        pu = os.path.join(os.path.dirname(tl), "podusage")
        try:
            end = os.path.getmtime(pu)   # (podusage is written when the pods' time up is measured: "SECONDS" ends there)
            for l in open(pu):
                p = l.split()
                n = E.get("pod_prefix", "") + p[0]
                if n in out: out[n]["billed"] = (end - float(p[2]), end, float(p[1]))
        except (OSError, ValueError, IndexError): pass
    # (a job inside a prep window is the prep's own step)
    for o in out.values():
        pr = [(a, b) for a, b, k, _ in o["iv"] if k == "prep"]
        o["iv"] = [x for x in o["iv"] if x[2] == "prep" or not any(a <= x[0] and x[1] <= b for a, b in pr)]
    return out

def coord_jobs(cfg, c, t0, t1, now):
    """each run of a job on an instance, from the events: "placed on vast:qN" to that job's next end - done, failed,
    cancelled, lost, requeued, preempted, unhealthy. The jobs table keeps only a job's last run: a run before a requeue
    (job 121's 51 min on a 4x5090) was left out and its time read as the instance idle, 2026-12-13"""
    pre = cfg["vast"].get("label_prefix", "cq-"); out = {}; cur = {}
    meta = {r["id"]: f"#{r['id']} {r['kind']} {r['owner'] or ''}".strip() for r in c.execute("SELECT id, kind, owner FROM jobs")}
    ends = ("done", "failed", "cancelled", "LOST", "host lost", "runner lost", "host preempted", "host unhealthy", "requeued")
    for e in c.execute("SELECT t, host, job, msg FROM events WHERE job IS NOT NULL AND t < ? AND t > ? ORDER BY t", (t1, t0 - 2 * 86400)):
        m = e["msg"]
        if m.startswith("placed on vast:"): cur[e["job"]] = (e["t"], m.split("placed on vast:", 1)[1].split()[0])
        elif e["job"] in cur and any(m.startswith(x) for x in ends):
            a, n = cur.pop(e["job"]); out.setdefault(pre + n, []).append((a, e["t"], "job", meta.get(e["job"], f"#{e['job']}")))
    seen = {x[3].split()[0] for v in out.values() for x in v} | {meta.get(k, f"#{k}").split()[0] for k in cur}
    for j in c.execute("SELECT id, host, kind, owner, started, ended FROM jobs WHERE host LIKE 'vast:%' AND started IS NOT NULL "
                       "AND started < ? AND coalesce(ended, ?) > ?", (t1, now, t0)):   # (a job with no events: its table run)
        if f"#{j['id']}" not in seen:
            out.setdefault(pre + j["host"][5:], []).append((j["started"], j["ended"] or now, "job", meta.get(j["id"], f"#{j['id']}")))
    for jid, (a, n) in cur.items():   # (still running: to now, if the table agrees)
        r = c.execute("SELECT state FROM jobs WHERE id=?", (jid,)).fetchone()
        if r and r["state"] in ("running", "cancelling"): out.setdefault(pre + n, []).append((a, now, "job", meta.get(jid, f"#{jid}")))
    return {k: [x for x in v if x[1] > t0 and x[0] < t1] for k, v in out.items()}

def coord_segments(cfg, c, t0, t1, now):
    """the coordinator's instances' lives from its events (before sampling began, or for one never sampled):
    {label: [(start, end, rate, up_t)]} - billed from the rent request (vast bills a loading instance) to its destroy"""
    import re
    pre = cfg["vast"].get("label_prefix", "cq-"); out = {}; cur = {}
    for e in c.execute("SELECT t, host, msg FROM events WHERE host LIKE 'vast:%' AND t < ? AND t > ? ORDER BY t", (t1, t0 - 2 * 86400)):
        n, m = e["host"][5:], e["msg"]
        if m.startswith("renting"): cur[n] = {"a": e["t"], "rate": 0, "up": None}
        elif m.startswith("up:") and n in cur:
            r = re.search(r"\$([0-9.]+)/h", m); cur[n]["rate"] = float(r.group(1)) if r else 0; cur[n]["up"] = e["t"]
            # (billed from the instance's create, not the rent request: a renter searching, or failing and retrying under the
            # same name, bills nothing - counted as boot it put cq-q0 at 0.96 h of boot, 2026-12-13. Before "created" was in
            # the event: at most deploy_wait before up)
            k = re.search(r"created (\d+)", m)
            cur[n]["a"] = float(k.group(1)) if k else max(cur[n]["a"], e["t"] - cfg["vast"].get("boot_default_s", 300))
        elif m.startswith("rental failed") and n in cur:
            cur.pop(n)   # (no instance: nothing billed)
        elif (m.startswith("destroyed") or "gone" in m[:40]) and n in cur:
            x = cur.pop(n)
            if x["up"]: out.setdefault(pre + n, []).append((x["a"], e["t"], x["rate"], x["up"]))
    for n, x in cur.items():
        if x["up"]: out.setdefault(pre + n, []).append((x["a"], now, x["rate"], x["up"]))
    return {k: [x for x in v if x[1] > t0 and x[0] < t1] for k, v in out.items()}

def paid(c, t0, t1):
    """what vast charged in [t0, t1] by its own credit (spend table, sampled every 5 min): (dollars, covered from, to)"""
    try:
        a = c.execute("SELECT t, credit FROM spend WHERE t >= ? AND t <= ? ORDER BY t LIMIT 1", (t0, t1)).fetchone()
        b = c.execute("SELECT t, credit FROM spend WHERE t >= ? AND t <= ? ORDER BY t DESC LIMIT 1", (t0, t1)).fetchone()
    except Exception: return None
    if not a or not b or b["t"] <= a["t"]: return None
    return {"dollars": a["credit"] - b["credit"], "from": a["t"], "to": b["t"]}

# ---------------------------------------------------------------- the accounting
def account(cfg, c, t0, t1, now=None, _inner=False):
    """{"inst": {name: {phases, cost, busy_s, billed_s, rate, gpu}}, "jobs": [...], "total": {...}} for [t0, t1]"""
    now = now or time.time(); t1 = min(t1, now)
    S = {}
    for r in c.execute("SELECT * FROM isamp WHERE t >= ? AND t < ? ORDER BY inst, t", (t0 - 120, t1)):
        S.setdefault(r["inst"], []).append(dict(r))
    G = gate_runs(cfg, t0, t1); J = coord_jobs(cfg, c, t0, t1, now)
    for n, o in G.items(): J.setdefault(n, []).extend(o["iv"])
    # (a coordinator instance's life before its first sample: its events - the rent, the rate when up, the destroy)
    first = {n: ss[0]["t"] for n, ss in S.items() if ss}
    for n, segs in coord_segments(cfg, c, t0, t1, now).items():
        syn = []
        for a, b, rate, up in segs:
            for t in range(int(max(a, t0)), int(min(b, t1, first.get(n, 1e18))), 60):
                syn.append({"t": t, "inst": n, "status": "running" if up and t >= up else "loading", "rate": rate, "ngpu": 1,
                            "util": None, "mem": None, "memtot": None, "_synth": 1, "_end": b})
        if syn: S[n] = syn + S.get(n, [])
    # (a gate pod with no samples in the window: intgate's record - billed from rent to the gate's end, a minute a step)
    for n, o in G.items():
        if n in S or not o["billed"]: continue
        a, b, rate = o["billed"]
        S[n] = [{"t": t, "inst": n, "status": "running", "rate": rate, "ngpu": 1, "util": None, "mem": None, "memtot": None, "_synth": 1}
                for t in range(int(max(a, t0)), int(min(b, t1)), 10)]   # (10 s: a gate pod lives ~10 min)
    I = {}; jobs = {}
    for n, ss in S.items():
        iv = sorted(J.get(n, []))
        A = I[n] = {"ph": dict.fromkeys(PH, 0.0), "cost": 0.0, "waste": 0.0, "busy": 0.0, "billed": 0.0, "rate": 0, "synth": bool(ss and ss[0].get("_synth"))}
        up = False
        for k, s in enumerate(ss):
            nxt = ss[k + 1]["t"] if k + 1 < len(ss) else min(s["t"] + (10 if s.get("_synth") and "_end" not in s else 60), t1)
            a, b = max(s["t"], t0), min(nxt, s["t"] + (10 if s.get("_synth") and "_end" not in s else 60 if s.get("_synth") else 120), t1, s.get("_end", 1e18))
            dt = b - a
            if dt <= 0: continue
            st = s["status"]; u = s["util"]; rate = s["rate"] or 0
            if st not in ("running", "loading", "created", "scheduling", ""):   # (exited, stopped, offline: its disk)
                if not up: continue   # (not billed before it ran - a stopped-at-birth instance bills disk only; small)
                ph = "down"
            elif st != "running" or (u is None and not s.get("_synth") and not up): ph = "boot"
            elif s.get("_synth") and "_end" in s and not next((x for x in iv if x[0] <= a + dt / 2 < x[1]), None): up = True; ph = "idle"
            else:
                if u is not None: up = True
                if s.get("_synth"): up = True
                m = next((x for x in iv if x[0] <= a + dt / 2 < x[1]), None)
                if m and m[2] == "prep": ph = "prep"
                elif m: ph = "job" if u is not None else "unknown"
                elif s.get("_synth"):   # (intgate's record: before its first step booting, after its last tearing down)
                    ph = "boot" if not iv or a < iv[0][0] else "down" if a >= max(x[1] for x in iv) else "idle"
                elif u is None: ph = "down" if up else "boot"
                else: ph = "idle"
            fb = (u or 0) / 100 if ph in ("job", "idle", "prep") else 0
            cost = rate * dt / 3600
            A["cost"] += cost; A["billed"] += dt; A["busy"] += fb * dt; A["waste"] += cost * (1 - fb); A["rate"] = rate or A["rate"]
            if ph == "job": A["ph"]["busy"] += fb * dt; A["ph"]["jobidle"] += (1 - fb) * dt
            else: A["ph"][ph] += dt
            if ph in ("job", "unknown"):
                J_ = jobs.setdefault((n, m[3]), {"inst": n, "job": m[3], "t": m[0], "s": 0.0, "busy": 0.0, "cost": 0.0, "known": 0.0})
                J_["s"] += dt; J_["busy"] += fb * dt; J_["cost"] += cost; J_["known"] += dt if u is not None else 0
    for x in jobs.values():
        x["frac"] = x["busy"] / x["known"] if x["known"] else None
        x["waste"] = x["cost"] * (1 - x["frac"]) if x["frac"] is not None else None
        x["per_busy_h"] = x["cost"] / (x["busy"] / 3600) if x["busy"] > 0 else None
    T = {"billed": sum(a["billed"] for a in I.values()), "busy": sum(a["busy"] for a in I.values()),
         "cost": sum(a["cost"] for a in I.values()), "waste": sum(a["waste"] for a in I.values()),
         "ph": {p: sum(a["ph"][p] for a in I.values()) for p in PH}}
    T["eff"] = T["busy"] / T["billed"] if T["billed"] else None
    # (against what vast charged: its credit's fall over the window's sampled span, beside what this accounting puts in
    # the same span - the rest is "unaccounted": storage of stopped instances, bandwidth, instances it does not see)
    P = paid(c, t0, t1) if not _inner else None
    if P:
        acc = account(cfg, c, P["from"], P["to"], now, _inner=True)["total"]["cost"]
        T["paid"] = dict(P, accounted=acc, unaccounted=P["dollars"] - acc)
    # (vast's own books for the days of the window: GPU, disk, bandwidth, and the instances this accounting never saw)
    V = charges(c, t0, t1) if not _inner else None
    if V:
        V["unseen"] = {k: b["total"] for k, b in V["by"].items() if k not in I and b["total"] > 0.001}
        V["accounted_all_day"] = T["cost"]; T["vast"] = V
    return {"t0": t0, "t1": t1, "inst": I, "jobs": sorted(jobs.values(), key=lambda x: -(x["waste"] or 0)), "total": T}

def day_start(t): lt = time.localtime(t); return time.mktime((lt.tm_year, lt.tm_mon, lt.tm_mday, 0, 0, 0, 0, 0, -1))

def trend(cfg, c, days=14, now=None):
    now = now or time.time(); d0 = day_start(now); out = []
    for k in range(days - 1, -1, -1):
        a = day_start(d0 - k * 86400 + 7200)   # (a day's own midnight, DST or not)
        T = account(cfg, c, a, a + 86400, now)["total"]
        if T["billed"]: out.append({"day": a, "eff": T["eff"], "billed_h": T["billed"] / 3600, "busy_h": T["busy"] / 3600, "cost": T["cost"], "waste": T["waste"],
                                    "idle": T["ph"]["idle"] / T["billed"], "boot": T["ph"]["boot"] / T["billed"], "prep": T["ph"]["prep"] / T["billed"]})
    return out

def low_util(c, mins=10, below=20, now=None):
    """running instances whose GPU stayed under BELOW % for the last MINS minutes (sampled, every sample)"""
    now = now or time.time(); out = []
    for r in c.execute("SELECT inst, count(*) n, max(util) mx, avg(util) av, max(rate) rate FROM isamp WHERE t > ? AND status='running' "
                       "AND util IS NOT NULL GROUP BY inst", (now - mins * 60,)):
        if r["n"] >= max(3, mins * 0.6) and r["mx"] < below: out.append(dict(r))
    return out

def prof(cfg, c, t0, t1, now, by="owner"):
    """$ by phase, and by owner / gpu / job: where the billed money went (coord prof)"""
    import collections, json as J
    A = account(cfg, c, t0, t1, now); T = A["total"]; tot = sum(T["ph"].values()) or 1
    out = {"total": T, "phase": {k: {"h": v / 3600, "share": v / tot, "usd": T["cost"] * v / tot} for k, v in T["ph"].items()}, "rows": []}
    meta = {r["id"]: r for r in c.execute("SELECT id, owner, kind, spec FROM jobs")}
    g = collections.defaultdict(lambda: {"usd": 0.0, "waste": 0.0, "busy_h": 0.0, "h": 0.0, "n": 0})
    for j in A["jobs"]:
        jid = j.get("job"); jid = int(str(jid).lstrip("#").split()[0]) if str(jid).lstrip("#").split()[0].isdigit() else None
        m = meta.get(jid); inst = A["inst"].get(j["inst"], {})
        k = (m["owner"] if m else "?") if by == "owner" else (inst.get("gpu") or J.loads(m["spec"]).get("ran_gpu") if m else "?") if by == "gpu" else str(jid or j.get("job"))
        r = g[k or "?"]; r["usd"] += j.get("cost") or 0; r["waste"] += j.get("waste") or 0; r["busy_h"] += (j.get("busy") or 0) / 3600
        r["n"] += 1   # (waste and busy are None for a job time with no samples: counted as 0, its $ in usd)
    out["rows"] = sorted(({"key": k, **v} for k, v in g.items()), key=lambda r: -r["usd"])
    return out

def phases_cli(c, since, days):
    """coord prof phases: the jobs' phase timelines (record.json "phases", "cold") summed by phase and by owner"""
    tot = {}; own = {}; cold = {}; n = 0
    for r in c.execute("SELECT owner, record FROM jobs WHERE ended >= ? AND record IS NOT NULL", (since,)):
        rec = json.loads(r["record"] or "{}")
        if not rec.get("phases"): continue
        n += 1; o = own.setdefault(r["owner"] or "?", {})
        for k, v in rec["phases"]:
            k = "run" if k.startswith("run") else k
            tot[k] = tot.get(k, 0) + v; o[k] = o.get(k, 0) + v
        if rec.get("cold") is not None: cold[r["owner"] or "?"] = cold.get(r["owner"] or "?", 0) + rec["cold"]
    T = sum(tot.values()) or 1
    print(f"{days:g} d: {n} jobs with a timeline, {T/3600:.2f} h: " + ", ".join(f"{k} {100*v/T:.0f}% ({v/60:.0f} min)" for k, v in sorted(tot.items(), key=lambda kv: -kv[1])))
    for o, d in sorted(own.items(), key=lambda kv: -sum(kv[1].values())):
        t = sum(d.values()) or 1
        print(f"{o[:16]:16} {t/60:7.0f} min: " + ", ".join(f"{k} {100*v/t:.0f}%" for k, v in sorted(d.items(), key=lambda kv: -kv[1]) if v)
              + (f"; {cold[o]} cold compiles" if o in cold else ""))
    return 0

def prof_cli(cfg, c, a):
    by = "owner"; days = 1; now = time.time()
    for x in a:
        if x in ("owner", "gpu", "job", "phases"): by = x
        elif x.startswith("--days="): days = float(x.split("=", 1)[1])
    if by == "phases": return phases_cli(c, now - days * 86400, days)
    P = prof(cfg, c, now - days * 86400, now, now, by)
    T = P["total"]
    print(f"{days:g} d: ${T['cost']:.2f} on {T['billed']/3600:.1f} billed instance-h, {100*T['eff']:.1f}% GPU-busy, ${T['waste']:.2f} not on a busy GPU")
    print("by phase: " + ", ".join(f"{k} {100*v['share']:.0f}% ${v['usd']:.2f}" for k, v in sorted(P["phase"].items(), key=lambda kv: -kv[1]["share"])))
    print(f"{'by ' + by:16} {'$':>8} {'waste $':>8} {'busy h':>7} {'jobs':>5}")
    for r in P["rows"][:30]: print(f"{str(r['key'])[:16]:16} {r['usd']:8.2f} {r['waste']:8.2f} {r['busy_h']:7.2f} {r['n']:5d}")
    return 0

def daily_note(cfg, c, now=None):
    """yesterday's efficiency as the dashboard note "infra-eff", once a day"""
    now = now or time.time(); d0 = day_start(now) - 86400
    key = time.strftime("%Y-%m-%d", time.localtime(d0))
    if c.execute("SELECT 1 FROM notes WHERE agent='infra-eff' AND text LIKE ?", (key + "%",)).fetchone(): return
    T = account(cfg, c, d0, d0 + 86400, now)["total"]
    if not T["billed"]: return
    ph = T["ph"]; tot = sum(ph.values()) or 1
    txt = (f"{key}: {100*T['eff']:.1f}% GPU-busy ({T['busy']/3600:.2f} of {T['billed']/3600:.2f} billed h), ${T['cost']:.2f} spent, "
           f"${T['waste']:.2f} not on a busy GPU; " + ", ".join(f"{k} {100*v/tot:.0f}%" for k, v in sorted(ph.items(), key=lambda kv: -kv[1])[:4]))
    c.execute("INSERT OR REPLACE INTO notes VALUES(?,?,?)", ("infra-eff", now, txt))

def view(cfg, c, now=None):
    """the dashboard's section: today, the instances' phases, the worst jobs, the trend"""
    now = now or time.time(); a = account(cfg, c, day_start(now), now, now)
    inst = sorted(({"name": n, **{k: v for k, v in x.items() if k != "ph"}, "ph": x["ph"]} for n, x in a["inst"].items()), key=lambda x: -x["cost"])
    return {"today": a["total"], "inst": inst[:30], "jobs": a["jobs"][:15], "trend": trend(cfg, c, 14, now)}

def backfill(cfg, c, since):
    """isamp from the web's older per-host samples (hist gpu.vast:N.util/.mem, coordinator instances only, while up),
    the rate from the instance's create.json: once, for the days before isamp existed"""
    pre = cfg["vast"].get("label_prefix", "cq-")
    first = {r["inst"]: r["t"] for r in c.execute("SELECT inst, min(t) t FROM isamp GROUP BY inst")}   # (only before each one's own)
    rows = {}
    for r in c.execute("SELECT t, k, v FROM hist WHERE t >= ? AND k LIKE 'gpu.vast:%'", (since,)):
        n, m = r["k"][len("gpu.vast:"):].rsplit(".", 1)
        if r["t"] < first.get(pre + n, 1e18): rows.setdefault((round(r["t"]), n), {})[m] = r["v"]
    rate = {}
    for (t, n), v in rows.items():
        if n not in rate:
            try: rate[n] = json.load(open(os.path.join(cfg["state_dir"], "vast", n, "create.json"))).get("rate") or 0
            except (OSError, ValueError): rate[n] = 0
    ins = [(t, pre + n, "running", rate[n], 1, v.get("util"), (v.get("mem") or 0) * 1024, None) for (t, n), v in sorted(rows.items())]
    c.executemany("INSERT INTO isamp VALUES(?,?,?,?,?,?,?,?)", ins)
    return len(ins)

def cli(cfg, c, a):
    """coord eff [--day YYYY-MM-DD | --days N] [--json]: GPU efficiency (default: today so far)"""
    now = time.time(); t0, t1 = day_start(now), now
    if "--charges" in a:
        n = fetch_charges(cfg, c); print(f"{n} instance-days of vast charges"); return 0
    if "--backfill" in a:
        c.execute("BEGIN IMMEDIATE"); n = backfill(cfg, c, now - KEEP); c.execute("COMMIT"); print(f"backfilled {n} samples"); return 0
    if "--day" in a:
        d = a[a.index("--day") + 1]; t0 = time.mktime(time.strptime(d, "%Y-%m-%d")); t1 = t0 + 86400
    if "--days" in a: t0 = day_start(now) - (int(a[a.index("--days") + 1]) - 1) * 86400
    r = account(cfg, c, t0, t1, now)
    if "--json" in a: print(json.dumps(r, default=str)); return 0
    T = r["total"]; h = lambda s: s / 3600
    print(f"GPU efficiency {time.strftime('%m-%d %H:%M', time.localtime(t0))} .. {time.strftime('%m-%d %H:%M', time.localtime(min(t1, now)))}: "
          + (f"{100 * T['eff']:.1f}%" if T["eff"] is not None else "-") +
          f" ({h(T['busy']):.2f} GPU-busy h of {h(T['billed']):.2f} billed h), ${T['cost']:.2f} spent, ${T['waste']:.2f} not on a busy GPU")
    if T.get("vast"):
        V = T["vast"]
        print(f"  vast's books for these days: ${V['total']:.2f} = GPU ${V['gpu']:.2f} + disk ${V['disk']:.2f} + bandwidth ${V['bw']:.2f}"
              f"; instances never sampled or accounted here: ${sum(V['unseen'].values()):.2f}" +
              ("".join(f"\n      {k} ${v:.3f}" for k, v in sorted(V["unseen"].items(), key=lambda kv: -kv[1])[:10])))
    if T.get("paid"):
        P = T["paid"]; f_ = lambda t: time.strftime("%H:%M", time.localtime(t))
        print(f"  vast charged ${P['dollars']:.2f} {f_(P['from'])}..{f_(P['to'])} (its credit); accounted here ${P['accounted']:.2f}; unaccounted ${P['unaccounted']:.2f}")
    print("  where the billed time went: " + ", ".join(f"{p} {h(T['ph'][p]):.2f} h ({100 * T['ph'][p] / T['billed']:.0f}%)" for p in PH if T["ph"][p] > 0) if T["billed"] else "  no billed time")
    print(f"\n{'instance':28} {'$/h':>6} {'billed':>7} {'eff':>5} {'$':>7} {'waste':>7}  " + " ".join(f"{p:>7}" for p in PH))
    for n, x in sorted(r["inst"].items(), key=lambda kv: -kv[1]["cost"]):
        e = f"{100 * x['busy'] / x['billed']:.0f}%" if x["billed"] else "-"
        print(f"{n[:28]:28} {x['rate']:6.3f} {h(x['billed']):6.2f}h {e:>5} {x['cost']:7.3f} {x['waste']:7.3f}  " +
              " ".join(f"{h(x['ph'][p]):6.2f}h" for p in PH) + ("  (not sampled: from records)" if x["synth"] else ""))
    print(f"\nworst jobs by $ not on a busy GPU:\n{'job':48} {'instance':24} {'time':>7} {'busy':>5} {'$':>7} {'waste':>7} {'$/busy h':>9}")
    for x in r["jobs"][:20]:
        print(f"{x['job'][:48]:48} {x['inst'][:24]:24} {h(x['s']):6.2f}h " + (f"{100 * x['frac']:4.0f}%" if x["frac"] is not None else "    ?") +
              f" {x['cost']:7.3f} " + (f"{x['waste']:7.3f}" if x["waste"] is not None else "      ?") + (f" {x['per_busy_h']:9.2f}" if x["per_busy_h"] else "         -"))
    return 0
