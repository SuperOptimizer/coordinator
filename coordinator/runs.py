"""Experiment tracking: runs as first-class records in the scheduler's database.
A run: id, project, kind, parent, the coordinator jobs that ran it, its config (argv, flags, env with secret-looking
names redacted), repository shas and the toolchain lock hash, data manifest hashes, tags, notes, state. Its metrics are
time series (name, step, t, value) kept compressed (zlib chunks of packed doubles, 512 points each, a tail of loose points
compacted as it fills); its harness tables are per checkpoint (fragment -> scores); its artifacts are URLs with sha256.

Fed three ways: the CLI (`coord run ...`, `coord metric RUN k=v`), and the JSON-lines feeds the daemon tails (config
[runs] feeds = globs; docs/design.md: Run feeds) - a start line opens the run (its cfg: argv, shas, lock, data, parent,
tags), step lines become metrics (loss.K as loss/K; sps, lr, mvox_s, gpu_s, vram_gb ...), ckpt lines artifacts, probe
lines harness tables, end and error lines the state."""
import glob, json, os, struct, sys, time, zlib
from coordinator.common import redact

CHUNK = 512
SCALARS = ("sps", "mvox_s", "lr", "gpu_s", "vram_gb", "samples_s", "tok_s", "grad_norm")

def schema(c):
    c.executescript("""
    CREATE TABLE IF NOT EXISTS runs(id TEXT PRIMARY KEY, project TEXT, kind TEXT, parent TEXT, jobs TEXT DEFAULT '[]',
        config TEXT DEFAULT '{}', shas TEXT DEFAULT '{}', lock TEXT, data TEXT DEFAULT '{}', tags TEXT DEFAULT '',
        notes TEXT DEFAULT '', state TEXT, host TEXT, created REAL, updated REAL, step INTEGER);
    CREATE TABLE IF NOT EXISTS mtail(run TEXT, k TEXT, step REAL, t REAL, v REAL);
    CREATE INDEX IF NOT EXISTS mtail_rk ON mtail(run, k);
    CREATE TABLE IF NOT EXISTS mchunks(run TEXT, k TEXT, seq INTEGER, n INTEGER, s0 REAL, s1 REAL, last REAL, blob BLOB,
        PRIMARY KEY(run, k, seq));
    CREATE TABLE IF NOT EXISTS harness(run TEXT, ckpt TEXT, step INTEGER, t REAL, scores TEXT, PRIMARY KEY(run, ckpt));
    CREATE TABLE IF NOT EXISTS artifacts(run TEXT, kind TEXT, url TEXT, sha256 TEXT, step INTEGER, bytes INTEGER, t REAL,
        PRIMARY KEY(run, url));
    CREATE TABLE IF NOT EXISTS feeds(path TEXT PRIMARY KEY, off INTEGER, ino INTEGER);
    """)

# ---------------------------------------------------------------- storage
def ensure(c, rid, **kw):
    now = time.time()
    if not c.execute("SELECT 1 FROM runs WHERE id=?", (rid,)).fetchone():
        c.execute("INSERT INTO runs(id, project, kind, state, created, updated) VALUES(?,?,?,?,?,?)",
                  (rid, kw.get("project") or "", kw.get("kind") or "", "running", kw.get("t") or now, now))
    sets = {k: v for k, v in kw.items() if k in ("project", "kind", "parent", "lock", "state", "host", "step") and v not in (None, "")}
    for k in ("config", "shas", "data"):
        if kw.get(k): sets[k] = json.dumps(kw[k]) if not isinstance(kw[k], str) else kw[k]
    if kw.get("job") is not None:
        js = json.loads(c.execute("SELECT jobs FROM runs WHERE id=?", (rid,)).fetchone()[0] or "[]")
        if kw["job"] not in js: js.append(kw["job"]); sets["jobs"] = json.dumps(js)
    if kw.get("tags"):
        old = set((c.execute("SELECT tags FROM runs WHERE id=?", (rid,)).fetchone()[0] or "").split())
        sets["tags"] = " ".join(sorted(old | set(kw["tags"])))
    sets["updated"] = now
    c.execute(f"UPDATE runs SET {', '.join(k + '=?' for k in sets)} WHERE id=?", tuple(sets.values()) + (rid,))

def metric(c, rid, k, v, step=None, t=None):
    t = t or time.time()
    c.execute("INSERT INTO mtail VALUES(?,?,?,?,?)", (rid, k, float(step if step is not None else -1), t, float(v)))
    n = c.execute("SELECT count(*) FROM mtail WHERE run=? AND k=?", (rid, k)).fetchone()[0]
    if n >= CHUNK: compact(c, rid, k)

def compact(c, rid, k):
    rows = c.execute("SELECT step, t, v FROM mtail WHERE run=? AND k=? ORDER BY t, rowid", (rid, k)).fetchall()
    if not rows: return
    seq = (c.execute("SELECT max(seq) FROM mchunks WHERE run=? AND k=?", (rid, k)).fetchone()[0] or 0) + 1
    blob = zlib.compress(struct.pack(f"<{3 * len(rows)}d", *[x for r in rows for x in (r[0], r[1], r[2])]), 6)
    c.execute("INSERT INTO mchunks VALUES(?,?,?,?,?,?,?,?)", (rid, k, seq, len(rows), rows[0][0], rows[-1][0], rows[-1][2], blob))
    c.execute("DELETE FROM mtail WHERE run=? AND k=?", (rid, k))

def series(c, rid, k, maxpts=None):
    pts = []
    for (blob, n) in c.execute("SELECT blob, n FROM mchunks WHERE run=? AND k=? ORDER BY seq", (rid, k)):
        a = struct.unpack(f"<{3 * n}d", zlib.decompress(blob)); pts += [(a[i], a[i + 1], a[i + 2]) for i in range(0, 3 * n, 3)]
    pts += [tuple(r) for r in c.execute("SELECT step, t, v FROM mtail WHERE run=? AND k=? ORDER BY t, rowid", (rid, k))]
    if maxpts and len(pts) > maxpts:   # (thinned for a plot: every n-th point, the last kept)
        s = len(pts) / maxpts; pts = [pts[int(i * s)] for i in range(maxpts - 1)] + [pts[-1]]
    return pts

def keys(c, rid):
    return sorted({r[0] for r in c.execute("SELECT DISTINCT k FROM mtail WHERE run=? UNION SELECT DISTINCT k FROM mchunks WHERE run=?", (rid, rid))})

def last(c, rid, k):
    r = c.execute("SELECT v FROM mtail WHERE run=? AND k=? ORDER BY t DESC, rowid DESC LIMIT 1", (rid, k)).fetchone()
    if r: return r[0]
    r = c.execute("SELECT last FROM mchunks WHERE run=? AND k=? ORDER BY seq DESC LIMIT 1", (rid, k)).fetchone()
    return r[0] if r else None

# ---------------------------------------------------------------- the feeds (JSON lines)
def ingest_line(c, e, src=None):
    rid = str(e.get("run") or "")
    if not rid or not all(ch.isalnum() or ch in "._-" for ch in rid): return
    t = e.get("t") or time.time(); evn = e.get("event")
    kw = {"kind": e.get("kind"), "host": e.get("host"), "t": t, "project": e.get("project") or "mega"}
    job = e.get("coord") or e.get("nwcq")
    if job: kw["job"] = int(job) if str(job).isdigit() else job
    if evn == "start":
        cfg = dict(e.get("cfg") or {})
        if e.get("argv"): cfg["argv"] = e["argv"]
        if "env" in cfg and isinstance(cfg["env"], dict): cfg["env"] = redact(cfg["env"])
        kw.update(config=cfg, parent=e.get("parent") or cfg.get("parent"), shas=e.get("shas") or cfg.get("shas"),
                  lock=e.get("lock") or cfg.get("lock"), data=e.get("data") or cfg.get("data"), tags=e.get("tags") or cfg.get("tags") or [])
    if e.get("step") is not None: kw["step"] = int(e["step"])
    if evn in ("end", "error"): kw["state"] = "done" if evn == "end" else "error"
    ensure(c, rid, **kw)
    st = e.get("step")
    if evn == "step" or e.get("loss"):
        for k, v in (e.get("loss") or {}).items():
            if isinstance(v, (int, float)): metric(c, rid, "loss/" + k, v, st, t)
        for k in SCALARS:
            if isinstance(e.get(k), (int, float)): metric(c, rid, k, e[k], st, t)
        for k, v in (e.get("metrics") or {}).items():
            if isinstance(v, (int, float)): metric(c, rid, k, v, st, t)
    if e.get("ckpt"):
        c.execute("INSERT OR REPLACE INTO artifacts VALUES(?,?,?,?,?,?,?)",
                  (rid, "ckpt", e["ckpt"], e.get("sha256"), st, e.get("bytes"), t))
    if e.get("scores"):
        ck = e.get("ckpt") or (f"step-{st}" if st is not None else f"t-{int(t)}")
        c.execute("INSERT OR REPLACE INTO harness VALUES(?,?,?,?,?)", (rid, ck, st, t, json.dumps(e["scores"])))

def tail_feeds(c, globs):
    for pat in globs:
        for p in glob.glob(os.path.expanduser(pat)):
            try: stt = os.stat(p)
            except FileNotFoundError: continue
            r = c.execute("SELECT off, ino FROM feeds WHERE path=?", (p,)).fetchone()
            off = r[0] if r and r[1] == stt.st_ino and r[0] <= stt.st_size else 0
            if off == stt.st_size: continue
            with open(p, "rb") as f:
                f.seek(off); b = f.read(min(stt.st_size - off, 8 << 20))
            end = b.rfind(b"\n") + 1   # (whole lines only: a line being written is read next time)
            for l in b[:end].decode(errors="replace").splitlines():
                if l.startswith("{"):
                    try: ingest_line(c, json.loads(l), p)
                    except (ValueError, TypeError): pass
            c.execute("INSERT OR REPLACE INTO feeds VALUES(?,?,?)", (p, off + end, stt.st_ino))

# ---------------------------------------------------------------- the CLI
def harness_rows(c, rid, hx):
    """run RID's checkpoints scored by a harness expression - ITEM.COL, or mean(ITEM.COL,...): (value, run, step, ckpt, scores)"""
    terms = hx[5:-1].split(",") if hx.startswith("mean(") and hx.endswith(")") else [hx]; rows = []
    for h in c.execute("SELECT ckpt, step, scores FROM harness WHERE run=?", (rid,)):
        sc = json.loads(h["scores"]); vals = []
        for tm in terms:
            it, _, col = tm.strip().rpartition(".")
            v = (sc.get(it) or {}).get(col) if isinstance(sc.get(it), dict) else None
            if isinstance(v, (int, float)): vals.append(v)
        if len(vals) == len(terms): rows.append((sum(vals) / len(vals), rid, h["step"], h["ckpt"], sc))
    return rows

def opt(a, name, default=None, many=False):
    out = []; i = 0
    while i < len(a):
        if a[i] == name and i + 1 < len(a): out.append(a[i + 1]); del a[i:i + 2]; continue
        i += 1
    return out if many else (out[-1] if out else default)

def kvs(xs):
    d = {}
    for x in xs:
        k, _, v = x.partition("="); d[k] = v
    return d

def cli(cfg, db, a):
    c = db(cfg["state_dir"]); schema(c)
    if not a: print(__doc__); return 2
    cmd, a = a[0], list(a[1:])
    if cmd == "new":
        rid = a.pop(0)
        cf = opt(a, "--config"); config = json.load(open(cf)) if cf else {}
        config.setdefault("argv", opt(a, "--argv", ""));
        c.execute("BEGIN IMMEDIATE")
        ensure(c, rid, project=opt(a, "-p", ""), kind=opt(a, "-k", ""), parent=opt(a, "--parent"),
               job=int(opt(a, "--job")) if opt(a, "--job") else None, shas=kvs(opt(a, "--sha", many=True)) or None,
               lock=opt(a, "--lock"), data=kvs(opt(a, "--data", many=True)) or None, tags=opt(a, "--tag", many=True),
               config=config, host=opt(a, "--host"))
        c.execute("COMMIT"); print(rid); return 0
    if cmd in ("log", "metric"):
        rid = a.pop(0); st = opt(a, "--step"); c.execute("BEGIN IMMEDIATE"); ensure(c, rid)
        for x in a:
            k, _, v = x.partition("=")
            try: metric(c, rid, k, float(v), float(st) if st is not None else None)
            except ValueError: sys.exit(f"coord metric: {x} is not K=NUMBER")
        c.execute("COMMIT"); return 0
    if cmd == "art":
        rid, url, sha = a[0], a[1], a[2]
        c.execute("INSERT OR REPLACE INTO artifacts VALUES(?,?,?,?,?,?,?)",
                  (rid, opt(a, "--kind", "ckpt"), url, sha, int(opt(a, "--step", "-1")), None, time.time())); return 0
    if cmd == "harness":   # RUN CKPT JSON|-   (a table: {"frag5": {"auc": ..}, ...})
        rid, ck, j = a[0], a[1], a[2]
        sc = json.loads(sys.stdin.read() if j == "-" else j)
        c.execute("INSERT OR REPLACE INTO harness VALUES(?,?,?,?,?)", (rid, ck, int(opt(a, "--step", "-1")), time.time(), json.dumps(sc))); return 0
    if cmd == "tag":
        c.execute("BEGIN IMMEDIATE"); ensure(c, a[0], tags=a[1:]); c.execute("COMMIT"); return 0
    if cmd == "note":
        n = c.execute("SELECT notes FROM runs WHERE id=?", (a[0],)).fetchone()
        c.execute("UPDATE runs SET notes=? WHERE id=?", (((n[0] + "\n") if n and n[0] else "") + time.strftime("%m-%d %H:%M ") + " ".join(a[1:]), a[0])); return 0
    if cmd == "ls":
        p = opt(a, "-p"); tg = opt(a, "--tag"); k = opt(a, "-k")
        for r in c.execute("SELECT * FROM runs ORDER BY updated DESC LIMIT 200"):
            if p and r["project"] != p or k and r["kind"] != k or tg and tg not in (r["tags"] or "").split(): continue
            lt = last(c, r["id"], "loss/total")
            print(f'{r["id"]:<40} {r["project"]:<6} {r["kind"]:<10} {r["state"]:<8} step {r["step"] if r["step"] is not None else "-":<7} '
                  f'loss {lt if lt is None else round(lt, 4)}  {r["tags"]}')
        return 0
    if cmd == "show":
        r = c.execute("SELECT * FROM runs WHERE id=?", (a[0],)).fetchone()
        if not r: sys.exit("coord run: no such run")
        d = dict(r)
        for k in ("jobs", "config", "shas", "data"): d[k] = json.loads(d[k] or "{}")
        d["metrics"] = {k: last(c, a[0], k) for k in keys(c, a[0])}
        d["artifacts"] = [dict(x) for x in c.execute("SELECT kind, url, sha256, step FROM artifacts WHERE run=? ORDER BY t", (a[0],))]
        d["harness"] = {x["ckpt"]: json.loads(x["scores"]) for x in c.execute("SELECT * FROM harness WHERE run=? ORDER BY t", (a[0],))}
        print(json.dumps(d, indent=1)); return 0
    if cmd == "diff":
        A, B = (c.execute("SELECT * FROM runs WHERE id=?", (x,)).fetchone() for x in a[:2])
        if not A or not B: sys.exit("coord run diff: no such run")
        def flat(o, p=""):
            if isinstance(o, dict):
                for k, v in o.items(): yield from flat(v, f"{p}.{k}" if p else k)
            else: yield p, o
        for f in ("config", "shas", "data"):
            fa, fb = dict(flat(json.loads(A[f] or "{}"))), dict(flat(json.loads(B[f] or "{}")))
            for k in sorted(set(fa) | set(fb)):
                if fa.get(k) != fb.get(k): print(f"{f}.{k}: {fa.get(k)!r} -> {fb.get(k)!r}")
        for f in ("lock", "parent", "kind"):
            if A[f] != B[f]: print(f"{f}: {A[f]!r} -> {B[f]!r}")
        for k in sorted(set(keys(c, a[0])) | set(keys(c, a[1]))):
            print(f"metric {k}: {last(c, a[0], k)} -> {last(c, a[1], k)}")
        return 0
    if cmd == "best":
        # --harness EXPR: checkpoints by a harness column - ITEM.COL, or mean(ITEM.COL,ITEM.COL,...) - the step, the checkpoint
        # and its row; --metric NAME: runs by a metric's mean over its last 100 points (a loss: --max not given, the least)
        hx = opt(a, "--harness"); m = opt(a, "--metric"); p = opt(a, "-p"); mx = "--max" in a; n = int(opt(a, "-n", "10"))
        if not hx and not m: sys.exit("coord run best --harness ITEM.COL|mean(ITEM.COL,...) | --metric NAME  [--max] [-p PROJECT] [-n N]")
        rows = []
        for r in c.execute("SELECT id, project FROM runs"):
            if p and r["project"] != p: continue
            if hx: rows += harness_rows(c, r["id"], hx)
            else:
                pts = series(c, r["id"], m)
                if pts: tl = pts[-100:]; rows.append((sum(x[2] for x in tl) / len(tl), r["id"], tl[-1][0], "", None))
        rows.sort(key=lambda x: x[0], reverse=(mx if not hx else "--min" not in a))
        for v, rid, st, ck, sc in rows[:n]:
            print(f"{v:.6g}  {rid}  step {int(st) if st is not None else '-'}  {ck}" + (f"  {json.dumps(sc)}" if sc else ""))
        return 0
    print(__doc__); return 2
