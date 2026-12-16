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
        # (synchronous NORMAL: in WAL a commit no longer fsyncs - only a checkpoint does; never corrupt, a power loss may
        # lose the last commits. On the desk's btrfs /data a FULL commit's fsync took 0.29 s median, 1.7 s at worst, and
        # held q.db's write lock through it: submits timed out for 10 min, a submit seen in D (btrfs_sync_log) holding the
        # lock in 55 of 122 busy probes, 2026-12-15. NORMAL: under 1 ms)
        try: _schema(c); c.execute("PRAGMA synchronous=NORMAL"); return c
        except sqlite3.OperationalError:
            if t == 49: raise
            time.sleep(0.2)

class _Rows(list):
    def fetchone(self): return self[0] if self else None
    def fetchall(self): return list(self)

class _Whole:
    """A connection whose every statement runs to its end and is closed before execute returns (rows as a list), one
    thread at a time. On a connection shared by threads, a SELECT left half-read by one keeps the connection's
    transaction open - and a write another thread made on it then holds q.db's write lock until that SELECT ends: the
    dashboard held it for minutes and the daemon's BEGIN IMMEDIATE timed out (2026-12-11)."""
    def __init__(self, c): self.c = c; self.l = __import__("threading").Lock()
    def execute(self, q, a=()):
        with self.l:
            cur = self.c.execute(q, a)
            try: return _Rows(cur.fetchall())
            finally: cur.close()
    def executemany(self, q, a):
        with self.l:
            self.c.executemany(q, a).close(); return _Rows()
    def executescript(self, q):
        with self.l: self.c.executescript(q).close()

_rdb = {}
def rdb(D=None, write=False):
    """The dashboard's connections, shared by its request threads: one that only reads (query_only: it can never take
    the write lock; WAL readers do not wait on writers) and one for its few writes (chart history, best-effort), each
    a _Whole, with a 5 s busy wait. (A connection a request leaked hundreds, each waiting 60 s.)"""
    D = D or _D()
    k = (D, write)
    if k not in _rdb:
        c = db(D, timeout=5, shared=True)
        if not write: c.execute("PRAGMA query_only=1")
        _rdb[k] = _Whole(c)
    return _rdb[k]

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
