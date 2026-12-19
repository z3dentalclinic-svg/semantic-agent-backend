#!/usr/bin/env bash
# Названия общей гео-базы с заданным началом (только чтение): name, name_infl, district. Общие топонимы, без данных прогонов.
set -uo pipefail
PREFIXES="алмат|алма-|джал"
cat > /tmp/gb_prefix.py <<'PY'
import sqlite3, sys
con = sqlite3.connect("file:/var/data/geobase.sqlite?mode=ro&immutable=1", uri=True)
for pre in sys.argv[1].split("|"):
    rows = con.execute("SELECT n.key, n.lang, n.flags, p.cc, p.pop, p.fcode FROM name n JOIN place p ON p.gid=n.gid "
                       "WHERE n.key >= ? AND n.key < ? ORDER BY p.pop DESC LIMIT 25", (pre, pre + "\uffff")).fetchall()
    print("name", pre, rows)
    try:
        rows = con.execute("SELECT i.key, p.cc, p.pop FROM name_infl i JOIN place p ON p.gid=i.gid "
                           "WHERE i.key >= ? AND i.key < ? ORDER BY p.pop DESC LIMIT 25", (pre, pre + "\uffff")).fetchall()
        print("infl", pre, rows)
    except Exception as e:
        print("infl err", e)
    rows = con.execute("SELECT key, cc, city_key, src FROM district WHERE key >= ? AND key < ? LIMIT 15", (pre, pre + "\uffff")).fetchall()
    print("district", pre, rows)
PY
/opt/fgs/venv/bin/python /tmp/gb_prefix.py "$PREFIXES" 2>&1
