#!/usr/bin/env bash
# Поиск названий в общей гео-базе (только чтение): ops/geobase_lookup.sh
set -uo pipefail
cat > /tmp/gb_lookup.py <<'PY'
import sqlite3
con = sqlite3.connect("file:/var/data/geobase.sqlite?mode=ro&immutable=1", uri=True)
names = """чкаловск|бустон|худжанд|мкр|мкр джал|джал|алмата|алматы|алма-ата|баку|дзержинск|правый берег|левый берег|школа|центральный|центральный район""".split("|")
for n in names:
    rows = con.execute("""SELECT n.lang, p.fclass, p.fcode, p.cc, p.pop, p.city, (SELECT name FROM place c WHERE c.gid=p.city), p.name
                          FROM name n JOIN place p ON p.gid=n.gid WHERE n.key=? ORDER BY p.pop DESC LIMIT 8""", (n,)).fetchall()
    d = con.execute("SELECT cc, city_key FROM district WHERE key=? LIMIT 5", (n,)).fetchall()
    print("Q", n, "→", len(rows), rows[:8], "| districts.json:", d)
d2 = con.execute("SELECT src, COUNT(*) FROM district GROUP BY src").fetchall()
print("district по источникам:", d2)
print("район «чкаловск» все строки:", con.execute("SELECT * FROM district WHERE key='чкаловск'").fetchall())
PY
/opt/fgs/venv/bin/python /tmp/gb_lookup.py 2>&1
