"""Shared by the CLI, the daemon and the dashboard: the SQLite state (WAL; writers take BEGIN IMMEDIATE) and helpers."""
import os, sqlite3, time
from coordinator import config as cfgmod

def _D(): return cfgmod.load()["state_dir"]

SECRETWORDS = ("TOKEN", "KEY", "SECRET", "PASS", "AUTH", "CRED")

def db(D=None, timeout=60, shared=False):
    D = D or _D()
    os.makedirs(D, exist_ok=True)
    c = sqlite3.connect(os.path.join(D, "q.db"), timeout=timeout, isolation_level=None, check_same_thread=not shared)
    c.row_factory = sqlite3.Row
    for t in range(50):   # (the WAL switch and the schema: a busy error does not wait for the timeout - retried)
        try: _schema(c); return c
        except sqlite3.OperationalError:
            if t == 49: raise
            time.sleep(0.2)

_rdb = {}
def rdb(D=None):
    """The dashboard's one connection, shared by its request threads (one per request would leak: a connection a page
    and 60 s of waiting each - hundreds of them held the daemon off q.db). A 5 s busy wait: a page never hangs on a lock;
    its writes (chart history) are best-effort."""
    D = D or _D()
    if D not in _rdb: _rdb[D] = db(D, timeout=5, shared=True)
    return _rdb[D]

def _schema(c):
    c.execute("PRAGMA journal_mode=WAL")
    c.executescript("""
    CREATE TABLE IF NOT EXISTS jobs(id INTEGER PRIMARY KEY, owner TEXT, kind TEXT, spec TEXT, state TEXT, host TEXT,
        created REAL, started REAL, ended REAL, rc INTEGER, pid INTEGER, pstart TEXT, tries INTEGER DEFAULT 0,
        dedupe TEXT, cost REAL DEFAULT 0, record TEXT);
    CREATE TABLE IF NOT EXISTS hosts(name TEXT PRIMARY KEY, kind TEXT, type TEXT, state TEXT, job INTEGER,
        builds TEXT DEFAULT '', rate REAL DEFAULT 0, created REAL, used REAL, pid INTEGER, pstart TEXT,
        fails INTEGER DEFAULT 0, info TEXT DEFAULT '{}', preempts INTEGER DEFAULT 0);
    CREATE TABLE IF NOT EXISTS events(t REAL, job INTEGER, host TEXT, msg TEXT);
    CREATE TABLE IF NOT EXISTS notes(agent TEXT PRIMARY KEY, t REAL, text TEXT);
    CREATE TABLE IF NOT EXISTS notes_hist(agent TEXT, t REAL, text TEXT);
    """)

def ev(c, msg, job=None, host=None):
    c.execute("INSERT INTO events VALUES(?,?,?,?)", (time.time(), job, host, msg))

def pstart(pid):   # a process's start time: a reused pid does not match
    try: return open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()[19]
    except Exception: return None

def alive(pid, ps): return bool(pid) and ps is not None and pstart(pid) == ps

def redact(env): return {k: ("<redacted>" if any(w in k.upper() for w in SECRETWORDS) else v) for k, v in env.items()}
