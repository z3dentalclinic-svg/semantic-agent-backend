#!/usr/bin/env bash
# Проверка источника стран для английского L1.5 (режим мест mixed): что общая гео-база отдаёт по названиям мест.
# Названия в проверке — общеизвестные места, ключей пользователей здесь нет. Только чтение базы; сервис не трогает.
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/l2_en_geocheck.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
[ -x "$BASE/venv/bin/python" ] || { echo "нет установки — сначала ops/l0_en_setup.sh"; exit 1; }
sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin en-prefilter && sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$BASE/src" log --format='%h %cd' --date=iso -1)"
cd "$BASE/src"
GBP=$(tr '\0' '\n' < "/proc/$(systemctl show -p MainPID --value fgs-backend)/environ" 2>/dev/null | grep -E '^GEOBASE_PATH=' || true)
sudo -u fgs -H env ${GBP:-GEOBASE_PATH=/var/data/geobase.sqlite} nice -n 19 "$BASE/venv/bin/python" - <<'PY'
import sys
sys.path.insert(0, '.')
from parser import l0_run_en as R
names = ['london', 'uk', 'ennis', 'charleville', 'solihull', 'belfast', 'leeds', 'york', 'reading', 'bath', 'richmond', 'victoria', 'westminster', 'usa', 'us', 'ie', 'england', 'scotland', 'ireland', 'munich', 'rome', 'vienna', 'nyc', 'holland',
         'hudson', 'kyle', 'zion', 'fairview', 'whitehall', 'westport', 'milltown', 'dun laoghaire', 'athlone', 'kennedy',
         'kingston', 'berwick', 'lynn', 'camden', 'south dublin', 'new york', 'dalkey', 'kilkenny', 'naas', 'navan', 'swords',
         'croydon', 'manchester', 'cork', 'galway', 'dublin', 'paris', 'atlanta', 'dubai', 'sydney', 'toronto', 'wexford']
geo, info = R.geo_mixed(names)
gb = R._load('geobase', 'geo/geobase.py')
found = gb.lookup(names)
home = max(geo.countries['london'], key=geo.countries['london'].get)
for n in names:
    c = geo.countries.get(n) or {}
    other = bool(c) and home not in c and max(c.values()) >= 50000
    recs = sorted(found.get(n, []), key=lambda r: -r['pop'])[:4]
    seen, recs2 = set(), []
    for r in sorted(found.get(n, []), key=lambda r: (-r['pop'], -(r['flags'] or 0))):
        if r['gid'] in seen:
            continue
        seen.add(r['gid'])
        how = sorted({('main' if (x['flags'] or 0) & 48 else (x['lang'] or 'alt')) for x in found[n] if x['gid'] == r['gid']})
        recs2.append((r, how))
    top = ' '.join(f"{k}:{v}" for k, v in sorted(c.items(), key=lambda x: -x[1])[:5])
    print(f"{n:14} L0 знает: {'да' if geo.population(n) is not None else 'нет':3} | стран {len(c):2} {'ДРУГАЯ СТРАНА' if other else 'не режется  '} | {top}")
PY
