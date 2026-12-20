#!/usr/bin/env bash
# Поиск названий в общей гео-базе (только чтение): ops/geobase_lookup.sh
set -uo pipefail
cat > /tmp/gb_lookup.py <<'PY'
import sqlite3
con = sqlite3.connect("file:/var/data/geobase.sqlite?mode=ro&immutable=1", uri=True)
names = """барнаул|иваново|чебоксары|пенза|барановичи|актау|энгельс|нальчик|брянск|курган|калуга|балашиха|таллин|знаменка|женева|адлер""".split("|")
for n in names:
    rows = con.execute("""SELECT n.lang, n.flags, p.fclass, p.fcode, p.cc, p.pop, p.a1, p.name
                          FROM name n JOIN place p ON p.gid=n.gid WHERE n.key=? AND p.pop>=1000 ORDER BY p.pop DESC LIMIT 2""", (n,)).fetchall()
    d = con.execute("SELECT cc, city_key, src FROM district WHERE key=? LIMIT 8", (n,)).fetchall()
    print("Q", n, "→", len(rows), rows, "| districts.json:", d)
PY
/opt/fgs/venv/bin/python /tmp/gb_lookup.py 2>&1
