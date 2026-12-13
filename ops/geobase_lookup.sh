#!/usr/bin/env bash
# Поиск названий в общей гео-базе (только чтение): ops/geobase_lookup.sh
set -uo pipefail
cat > /tmp/gb_lookup.py <<'PY'
import sqlite3
con = sqlite3.connect("file:/var/data/geobase.sqlite?mode=ro&immutable=1", uri=True)
names = """шевченковский район|шевченковский|оболонский район|оболонь|голосеевский район|печерский район|печерск|салтовка|юнусабад|юнусабадский район|чиланзар|чиланзарский район|бостандыкский район|алмалинский район|чижовка|таганский район|сабуртало|сино|ясамал|жирмунай|позняки|троещина|брайтон бич|норт йорк|ленинский район|центральный район|центральный""".split("|")
for n in names:
    rows = con.execute("""SELECT n.lang, p.fclass, p.fcode, p.cc, p.pop, p.city, (SELECT name FROM place c WHERE c.gid=p.city), p.name
                          FROM name n JOIN place p ON p.gid=n.gid WHERE n.key=? ORDER BY p.pop DESC LIMIT 8""", (n,)).fetchall()
    d = con.execute("SELECT cc, city_key FROM district WHERE key=? LIMIT 5", (n,)).fetchall()
    print("Q", n, "→", len(rows), rows[:8], "| districts.json:", d)
print("fcode A in UA.12 (Kyiv city):", con.execute("SELECT fcode, COUNT(*) FROM place WHERE cc='UA' AND a1='12' AND fclass='A' GROUP BY fcode").fetchall())
print("Kyiv raions sample:", con.execute("SELECT gid, fcode, name, pop, city FROM place WHERE cc='UA' AND a1='12' AND fclass='A' AND fcode LIKE 'ADM%' LIMIT 15").fetchall())
PY
/opt/fgs/venv/bin/python /tmp/gb_lookup.py 2>&1
