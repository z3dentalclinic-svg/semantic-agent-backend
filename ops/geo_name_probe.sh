#!/usr/bin/env bash
# Что знает гео-база о названиях NAMES: места (страна, население, код, язык названия) и районы (общее ли название,
# страны, число городов). Названия — мои проверочные слова, не данные прогонов. Только чтение.
set -uo pipefail
NAMES="старый город|центральный|новый город|старого города|старом городе"
cd /opt/fgs/app && sudo -u fgs env $(grep -v '^#' /opt/fgs/.env | grep -E '^(GEOBASE|DISTRICTS)[A-Z_]*=' | xargs) /opt/fgs/venv/bin/python - "$NAMES" <<'PY'
import sys, json
sys.path.insert(0, '/opt/fgs/app')
names = [n.strip() for n in sys.argv[1].split('|') if n.strip()]
from geo import geobase, districts
print('geobase on:', geobase.enabled())
lk = geobase.lookup(names)
winner, multi, best = geobase.city_index(1000)
weak = geobase.weak_city_index(1000)
for n in names:
    rows = lk.get(n, [])
    agg = {}
    for r in rows:
        k = (r['cc'], r['fcode'], r['pop'], r['gid'])
        agg.setdefault(k, set()).add(r['lang'] or '-')
    print(f"== {n}: мест {len(agg)}; city_index: winner={winner.get(n)} best={best.get(n)} multi={multi.get(n)} weak={weak.get(n)}")
    for (cc, fc, pop, gid), langs in sorted(agg.items(), key=lambda t: -t[0][2])[:8]:
        print(f"     {cc} {fc} pop={pop} gid={gid} langs={sorted(langs)}")
    try:
        cs = districts.countries(n); cits = districts.cities(n)
        print(f"   район: is_district={districts.is_district(n)} generic={districts.is_generic(n)} стран={len(cs)} {sorted(cs)[:12]} городов={len(cits)}")
    except Exception as e:
        print('   район: ошибка', type(e).__name__, e)
PY
