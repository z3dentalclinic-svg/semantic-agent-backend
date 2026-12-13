#!/usr/bin/env bash
# Как устроена старая /var/data/geo.sqlite: строки по названиям — падежные формы, мусорные ключи,
# классы мест; то же в общей гео-базе (только чтение).
set -uo pipefail
cat > /tmp/geo_old_probe.py <<'PY'
import sqlite3
o = sqlite3.connect("file:/var/data/geo.sqlite?mode=ro&immutable=1", uri=True)
b = sqlite3.connect("file:/var/data/geobase.sqlite?mode=ro&immutable=1", uri=True)
print("старая: классы", o.execute("SELECT fclass, COUNT(*) FROM geo GROUP BY fclass").fetchall())
NAMES = ["москва", "москве", "москвы", "москву", "москвой", "казань", "казани", "одесса", "одессе", "одессы",
         "токио", "стамбул", "истанбул", "еда", "хлеб", "кей", "харки", "шар", "кара", "минск", "минске",
         "берлин", "ташкент", "киев", "киеве", "львове", "львов", "житомире", "умани", "умань", "борисполе",
         "пекине", "лондоне", "нью-йорке", "нью йорке", "алматы", "алмате", "буче", "ирпене", "ирпень"]
for n in NAMES:
    ro = o.execute("SELECT country, pop, admin1, fclass FROM geo WHERE name = ? ORDER BY pop DESC LIMIT 5", (n,)).fetchall()
    rb = b.execute("SELECT p.cc, p.pop, p.a1, p.fclass || ':' || p.fcode, n.lang, n.flags FROM name n JOIN place p "
                   "ON p.gid = n.gid WHERE n.key = ? ORDER BY p.pop DESC LIMIT 4", (n,)).fetchall()
    print(f"{n:12} | старая {ro} | база {rb}")
# сколько у Москвы (RU, 10381222) и у малого места названий в старой базе
for cc, pop in (("RU", 10381222), ("UA", 2797553), ("UA", 2952301)):
    rows = [r[0] for r in o.execute("SELECT name FROM geo WHERE country = ? AND pop = ? LIMIT 400", (cc, pop))]
    print(f"старая {cc} {pop}: {len(rows)} названий, кириллица: {[x for x in rows if any('а' <= ch <= 'я' for ch in x)][:60]}")
PY
chmod 644 /tmp/geo_old_probe.py
systemd-run --quiet --wait --pipe --collect -p User=fgs -p Nice=15 -p MemoryMax=1500M \
  /opt/fgs/venv/bin/python /tmp/geo_old_probe.py 2>&1 | tail -60
rm -f /tmp/geo_old_probe.py
