#!/usr/bin/env bash
# Состав /var/data/geo.sqlite и место на диске (только чтение).
set -uo pipefail
echo "== disk =="; df -h / /var/data /tmp 2>/dev/null
echo "== files =="; ls -la /var/data/ 2>/dev/null | head -40
echo "== memory =="; free -h
cat > /tmp/geo_inspect.py <<'PY'
import sqlite3, os
p = "/var/data/geo.sqlite"
print("size MB", os.path.getsize(p) // 2**20)
con = sqlite3.connect(f"file:{p}?mode=ro&immutable=1", uri=True)
cur = con.cursor()
for (name, sql) in cur.execute("SELECT name, sql FROM sqlite_master"):
    print("schema:", name, "|", (sql or "")[:400])
tables = [r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'")]
for t in tables:
    print("rows", t, cur.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0])
    cols = [r[1] for r in cur.execute(f"PRAGMA table_info({t})")]
    print("cols", t, cols)
if "geo" in tables:
    print("by fclass:", cur.execute("SELECT fclass, COUNT(*) FROM geo GROUP BY fclass").fetchall())
    for n in ["флорида","онтарио","калифорния","бавария","квинсленд","виктория","британская колумбия","оболонь","троещина","шевченковский","чижовка","брайтон-бич","брайтон бич","brighton beach","норт-йорк","норт йорк","марцан","америка","канада","монтана","гамильтон","умань","лондон","одесса","алтай","истра"]:
        rows = cur.execute("SELECT * FROM geo WHERE name=? ORDER BY pop DESC LIMIT 6", (n,)).fetchall()
        print("Q", n, "→", rows)
for t in tables:
    if t != "geo":
        print("sample", t, cur.execute(f"SELECT * FROM {t} LIMIT 5").fetchall())
PY
chmod 644 /tmp/geo_inspect.py
systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory=/opt/fgs/app \
  -p Nice=15 /opt/fgs/venv/bin/python /tmp/geo_inspect.py 2>&1 | grep -v DIAG
