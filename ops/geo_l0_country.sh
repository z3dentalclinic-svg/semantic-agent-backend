#!/usr/bin/env bash
# Страна города в базе L0 (GEO_DB из ALL_CITIES_GLOBAL) против страны самого крупного места с этим именем.
# Только чтение, ничего не меняет. Запуск: Actions → Server task → ops/geo_l0_country.sh
set -uo pipefail
echo "== memory =="; free -h
AVAIL=$(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo)
if [ "${AVAIL:-0}" -lt 1200 ]; then echo "мало свободной памяти (${AVAIL} МБ) — не запускаю"; exit 0; fi
cat > /tmp/geo_l0_country.py <<'PY'
import sys, re, io, contextlib
sys.path.insert(0, "/opt/fgs/app")
import geonamescache
print("geonamescache", getattr(geonamescache, "__version__", "?"))
with contextlib.redirect_stdout(io.StringIO()):
    from geo.blacklist import generate_geo_blacklist_full
    acg = generate_geo_blacklist_full()
CYR = re.compile("[а-яёіїєґ]")
pop = {}
for c in geonamescache.GeonamesCache(min_city_population=1000).get_cities().values():
    cc = c["countrycode"].lower(); p = int(c.get("population") or 0)
    for n in {c["name"].lower().strip(), *[a.lower().strip() for a in c.get("alternatenames", [])]}:
        if CYR.search(n):
            d = pop.setdefault(n, {})
            if p > d.get(cc, -1): d[cc] = p
RU15 = {"ua","ru","by","kz","uz","kg","tj","tm","az","am","ge","md","lt","lv","ee"}
rows = []
for n, cc in acg.items():
    if not CYR.search(n) or n not in pop: continue
    w, wp = max(pop[n].items(), key=lambda kv: kv[1])
    if w != cc and wp > pop[n].get(cc, 0):
        rows.append((n, cc, pop[n].get(cc, 0), w, wp))
print("кириллических имён в ALL_CITIES_GLOBAL:", sum(1 for n in acg if CYR.search(n)))
print("страна в базе L0 ≠ страна самого крупного места:", len(rows))
print("  из них самое крупное место ≥ 100 тыс.:", sum(1 for r in rows if r[4] >= 100000))
print("  из них самое крупное место в 15 странах RU-версии и ≥ 15 тыс.:", sum(1 for r in rows if r[3] in RU15 and r[4] >= 15000))
print("== 15 стран RU-версии (имя, страна в L0, её население, страна крупнейшего, население) ==")
for r in sorted((r for r in rows if r[3] in RU15 and r[4] >= 15000), key=lambda r: -r[4]): print(r)
print("== крупнейшие расхождения ==")
for r in sorted(rows, key=lambda r: -r[4])[:40]: print(r)
for n in ["умань","донецк","котовск","чита","дзержинск","армавир","лондон","гамильтон","мадрид","лос-анджелес","филадельфия","бостон","вашингтон","валенсия","кингстон"]:
    print("проверка:", n, "→ L0:", acg.get(n), "| по населению:", sorted((pop.get(n) or {}).items(), key=lambda kv: -kv[1])[:3])
PY
chmod 644 /tmp/geo_l0_country.py
systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory=/opt/fgs/app \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env -E HOME=/opt/fgs/home \
  -p Nice=15 /opt/fgs/venv/bin/python /tmp/geo_l0_country.py 2>&1 | grep -v DIAG
