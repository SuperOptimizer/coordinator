"""The dashboard: one static page and /api/state (JSON), served on 127.0.0.1 only (reach it with an ssh tunnel). Read-only:
no request changes anything. Panels: jobs, machines (local GPUs via nvidia-smi, vast instances via a query over ssh),
money (vast credit, burn, caps, budget), and insight.py's wider view (alerts, host health, spend over time, gates,
landings, the market, countdowns, typed site panels), run feeds (JSON-lines files, config [web] runs), agents' notes, and command panels
(config [web.panels]: NAME = "shell command", run every 30 s - e.g. a gate queue's listing). Nothing secret is served:
env values whose names look secret are redacted, and panels' output is passed through the same filter."""
import glob, http.server, json, os, re, subprocess, threading, time
from coordinator.common import rdb as db, redact

CACHE = {"money": None, "gpus": {}, "panels": {}}
SECRET_RE = re.compile(r"(hf_[A-Za-z0-9]{20,}|gh[pousr]_[A-Za-z0-9]{20,}|Bearer\s+\S+|[A-Fa-f0-9]{48,})")

def scrub(t): return SECRET_RE.sub("<redacted>", t)

def poller(cfg):
    while True:
        try:
            if cfg["vast"]["enabled"]:
                from coordinator.vast import Vast
                CACHE["money"] = Vast(cfg).money()
        except Exception as e: CACHE["money"] = {"error": str(e)[:200]}
        g = {}
        for n, p in cfg["local"].items():
            if "gpu" not in p: continue
            try:
                o = subprocess.run(["nvidia-smi", "-i", str(p["gpu"]), "--query-gpu=utilization.gpu,memory.used,memory.total",
                                    "--format=csv,noheader,nounits"], capture_output=True, text=True, timeout=10).stdout.strip()
                u, m, t = (x.strip() for x in o.split(","))
                g[n] = {"util": float(u), "mem": float(m), "memtot": float(t)}
            except Exception: pass
        c = db(cfg["state_dir"])
        qcmd = cfg["vast"].get("gpu_query", "nvidia-smi --query-gpu=utilization.gpu,memory.used,memory.total --format=csv,noheader,nounits")
        for h in c.execute("SELECT name FROM hosts WHERE kind='vast' AND state IN ('idle','busy')").fetchall():
            f = os.path.join(cfg["state_dir"], "vast", h["name"].split(":", 1)[1], "ssh")
            try:
                o = subprocess.run(["sh", f, qcmd], capture_output=True, text=True, timeout=20, stdin=subprocess.DEVNULL).stdout.strip()
                rows = [[float(x) for x in l.split(",")] for l in o.splitlines() if l.count(",") == 2]
                if rows: g[h["name"]] = {"util": sum(r[0] for r in rows) / len(rows), "mem": sum(r[1] for r in rows),
                                         "memtot": sum(r[2] for r in rows), "n": len(rows)}
            except Exception: pass
        try:
            la = open("/proc/loadavg").read().split()[:3]; g["_load"] = la
        except Exception: pass
        CACHE["gpus"] = g
        for name, cmd in cfg["web"].get("panels", {}).items():
            try: CACHE["panels"][name] = scrub(subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=25).stdout[-6000:])
            except Exception as e: CACHE["panels"][name] = f"({e})"
        time.sleep(30)

def runs(cfg):
    out = []
    for pat in cfg["web"].get("runs", []):
        for f in sorted(glob.glob(os.path.expanduser(pat)), key=os.path.getmtime)[-20:]:
            try:
                with open(f, "rb") as fh:
                    fh.seek(0, 2); n = fh.tell(); fh.seek(max(0, n - 200000)); ls = fh.read().decode(errors="replace").splitlines()[1:]
                ev = [json.loads(l) for l in ls if l.startswith("{")]
            except Exception: continue
            if not ev: continue
            last = {}
            for e in ev: last[e.get("event")] = e
            steps = [e for e in ev if e.get("event") == "step"][-200:]
            out.append({"file": os.path.basename(f), "run": ev[-1].get("run"), "kind": ev[-1].get("kind"), "host": ev[-1].get("host"),
                        "t": ev[-1].get("t"), "last": ev[-1], "start": last.get("start", {}).get("t"),
                        "ckpt": last.get("ckpt", {}).get("ckpt"), "scores": last.get("probe", {}).get("scores"),
                        "end": last.get("end") or last.get("error"),
                        "loss": [[e.get("step"), (e.get("loss") or {}).get("total")] for e in steps]})
    return out

def state(cfg):
    c = db(cfg["state_dir"]); now = time.time()
    jobs = []
    for r in c.execute("SELECT * FROM jobs WHERE state IN ('queued','running','cancelling') OR ended > ? ORDER BY id DESC LIMIT 300", (now - 86400,)):
        s = json.loads(r["spec"])
        jobs.append({"id": r["id"], "owner": r["owner"], "kind": r["kind"], "state": r["state"], "host": r["host"],
                     "created": r["created"], "started": r["started"], "ended": r["ended"], "rc": r["rc"], "cost": r["cost"],
                     "maxtime": s.get("maxtime"), "submitted": s.get("submitted"), "cmd": " ".join(s.get("cmd", []))[:160], "repo": s.get("repo"),
                     "sha": (s.get("sha") or "")[:10], "gpu_ran": s.get("ran_gpu"), "gpu_req": "/".join(s.get("gpu") or []) or ("target" if s.get("target") else "default") + (f" {s['vram']:g} GB" if s.get("vram") else ""), "env": redact(s.get("env", {}))})
    hosts = []
    for h in c.execute("SELECT * FROM hosts ORDER BY name"):
        info = json.loads(h["info"] or "{}")
        hosts.append({"name": h["name"], "kind": h["kind"], "type": h["type"], "state": h["state"], "job": h["job"],
                      "rate": h["rate"], "created": h["created"], "used": h["used"], "fails": h["fails"], "preempts": h["preempts"],
                      "ngpu": info.get("num_gpus"), "gpu": CACHE["gpus"].get(h["name"])})
    notes = [dict(r) for r in c.execute("SELECT * FROM notes ORDER BY t DESC")]
    evs = [dict(r) for r in c.execute("SELECT * FROM events ORDER BY t DESC LIMIT 60")]
    from coordinator import runs as R
    tr = []
    try:
        for r in c.execute("SELECT * FROM runs ORDER BY updated DESC LIMIT 100"):
            best = None
            for h in c.execute("SELECT ckpt, step, scores FROM harness WHERE run=? ORDER BY t DESC LIMIT 1", (r["id"],)):
                best = {"ckpt": h["ckpt"], "step": h["step"], "scores": json.loads(h["scores"])}
            tr.append({"id": r["id"], "project": r["project"], "kind": r["kind"], "state": r["state"], "step": r["step"],
                       "parent": r["parent"], "tags": r["tags"], "updated": r["updated"], "host": r["host"],
                       "loss": R.last(c, r["id"], "loss/total"), "sps": R.last(c, r["id"], "sps"), "harness": best})
    except Exception: pass
    st = {"now": now, "tracked": tr, "agents_expected": cfg["web"].get("agents", []), "jobs": jobs, "hosts": hosts, "notes": notes, "events": evs, "money": CACHE["money"],
            "load": CACHE["gpus"].get("_load"), "runs": runs(cfg), "panels": CACHE["panels"]}
    from coordinator import insight
    try: st.update(insight.view(cfg, st))
    except Exception as e: st["alerts"] = [["warn", f"dashboard: {e}"[:200]]]
    return st

PAGE = os.path.join(os.path.dirname(os.path.realpath(__file__)), "dashboard.html")

def serve(cfg):
    threading.Thread(target=poller, args=(cfg,), daemon=True).start()
    from coordinator import insight
    insight.schema(db(cfg["state_dir"], write=True))
    from coordinator import eff; eff.schema(db(cfg["state_dir"], write=True))
    threading.Thread(target=insight.poller, args=(cfg, CACHE), daemon=True).start()
    class H(http.server.BaseHTTPRequestHandler):
        def log_message(self, *a): pass
        def do_GET(self):
            if self.path.startswith("/api/run?"):   # (one run: its series, thinned, its harness tables, artifacts)
                from urllib.parse import parse_qs, urlparse
                from coordinator import runs as R
                rid = parse_qs(urlparse(self.path).query).get("id", [""])[0]; c = db(cfg["state_dir"])
                r = c.execute("SELECT * FROM runs WHERE id=?", (rid,)).fetchone()
                o = {"id": rid, "found": bool(r)}
                if r:
                    o.update({k: r[k] for k in ("project", "kind", "parent", "lock", "tags", "notes", "state", "step")})
                    for k in ("config", "shas", "data", "jobs"): o[k] = json.loads(r[k] or "{}")
                    o["series"] = {k: [[p[0], p[2]] for p in R.series(c, rid, k, 400)] for k in R.keys(c, rid)}
                    o["harness"] = [{"ckpt": h["ckpt"], "step": h["step"], "scores": json.loads(h["scores"])}
                                    for h in c.execute("SELECT * FROM harness WHERE run=? ORDER BY step, t", (rid,))]
                    o["artifacts"] = [dict(x) for x in c.execute("SELECT kind, url, sha256, step FROM artifacts WHERE run=? ORDER BY t", (rid,))]
                b = json.dumps(o).encode(); ct = "application/json"
            elif self.path.startswith("/api/state"):
                b = json.dumps(state(cfg)).encode(); ct = "application/json"
            elif self.path in ("/", "/index.html"):
                b = open(PAGE, "rb").read(); ct = "text/html; charset=utf-8"
            else:
                self.send_response(404); self.end_headers(); return
            self.send_response(200); self.send_header("Content-Type", ct); self.send_header("Cache-Control", "no-store")
            self.end_headers(); self.wfile.write(b)
    port = int(cfg["web"]["port"])
    print(f"coord web: http://127.0.0.1:{port}/", flush=True)
    http.server.ThreadingHTTPServer(("127.0.0.1", port), H).serve_forever()
