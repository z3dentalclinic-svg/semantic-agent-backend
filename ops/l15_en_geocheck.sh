#!/usr/bin/env bash
# Проверка источника стран для английского L1.5: что общая гео-база проекта отдаёт по названиям мест.
# Названия в проверке — общеизвестные места, ключей пользователей здесь нет. Только чтение базы; сервис не трогает.
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/l15_en_geocheck.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
[ -x "$BASE/venv/bin/python" ] || { echo "нет установки — сначала ops/l0_en_setup.sh"; exit 1; }
echo "сервис до: $(systemctl is-active fgs-backend || true)"
sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin en-prefilter && sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$BASE/src" log --format='%h %cd' --date=iso -1)"
cd "$BASE/src"
GBP=$(tr '\0' '\n' < "/proc/$(systemctl show -p MainPID --value fgs-backend)/environ" 2>/dev/null | grep -E '^GEOBASE_PATH=' || true)
sudo -u fgs -H env ${GBP:-GEOBASE_PATH=/var/data/geobase.sqlite} nice -n 19 "$BASE/venv/bin/python" - <<'PY'
import sys
sys.path.insert(0, '.')
from parser import l0_run_en as R
names = ['london', 'dublin', 'cork', 'ireland', 'uk', 'england', 'croydon', 'richmond', 'westminster', 'camden', 'galway',
         'limerick', 'belfast', 'manchester', 'paris', 'new york', 'kennedy', 'victoria', 'washington', 'sale', 'hayes']
geo, info = R.geo_from_geobase(names)
print('база:', info.get('meta'), '| названий со странами:', info.get('countries'))
home = max(geo.countries['london'], key=geo.countries['london'].get)
for n in names:
    c = geo.countries.get(n) or {}
    top = sorted(c.items(), key=lambda x: -x[1])[:4]
    other = bool(c) and home not in c and max(c.values()) >= 50000
    print(f"{n:12} стран {len(c):3} | {' '.join(f'{k}:{v}' for k, v in top):46} | для сида про лондон — {'другая страна' if other else 'не режется'}")
PY
echo "сервис после: $(systemctl is-active fgs-backend || true)"
