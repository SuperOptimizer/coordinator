#!/bin/sh
# tests/lock.sh: the dashboard's connections never hold q.db's write lock past a statement (a SELECT one thread left
# half-read on a shared connection kept another thread's write uncommitted, and the daemon locked out, 2026-12-11)
set -u
. "$(dirname "$0")/lib.sh"
R=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
PYTHONPATH=$R COORD_STATE=$T python3 - "$T" <<'EOF' || { echo "FAIL: lock"; exit 1; }
import sqlite3, sys, threading, time
from coordinator import common
D = sys.argv[1]
w = common.rdb(D, write=True); r = common.rdb(D)
w.execute("CREATE TABLE IF NOT EXISTS hist(t REAL, k TEXT, v REAL)")
w.executemany("INSERT INTO hist VALUES(?,?,?)", [(i, "k", i) for i in range(1000)])
rows = r.execute("SELECT * FROM hist")            # (a whole result: nothing left open)
it = iter(rows); next(it)                         # (read half: no statement behind it)
w.execute("INSERT INTO hist VALUES(?,?,?)", (1, "x", 1))
t = threading.Thread(target=lambda: [r.execute("SELECT count(*) FROM hist") for _ in range(200)]); t.start()
for i in range(50): w.execute("INSERT INTO hist VALUES(?,?,?)", (i, "y", i))
t.join()
o = sqlite3.connect(D + "/q.db", timeout=1, isolation_level=None)
o.execute("BEGIN IMMEDIATE"); o.execute("ROLLBACK")   # (another process gets the write lock at once)
try: r.execute("INSERT INTO hist VALUES(0,'z',0)"); sys.exit("the read connection wrote")
except sqlite3.OperationalError: pass
print("PASS")
EOF
