#!/usr/bin/env bash
# Сколько памяти и времени займут индексы общей гео-базы в приложении (только чтение).
# Код модулей geo/geobase.py и geo/districts.py берётся из ветки gb-wip (ещё не выложенной).
set -uo pipefail
if systemctl is-active --quiet geobase-build; then echo "сборка базы ещё идёт — замер не запускаю"; exit 0; fi
D=/tmp/gb_mem; rm -rf "$D"; mkdir -p "$D/geo"
for f in geobase.py districts.py; do
  curl -fsSL "https://raw.githubusercontent.com/z3dentalclinic-svg/semantic-agent-backend/gb-wip/geo/$f" -o "$D/geo/$f" || { echo "не скачал $f"; exit 1; }
done
touch "$D/geo/__init__.py"
cat > "$D/m.py" <<'PY'
import sys, time, resource, logging
logging.basicConfig(level=logging.INFO, format="%(message)s")
sys.path.insert(0, "/tmp/gb_mem")
from geo import geobase as g
def rss(): return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024
print("meta", g.meta()); print("старт, МБ", rss())
ZONE = {"ua", "ru", "by", "kz", "uz", "kg", "tj", "tm", "az", "am", "ge", "md", "lt", "lv", "ee"}
t = time.time(); w, m, b = g.city_index(1000); print(f"city_index(1000): {len(w):,} названий, в 2+ странах {len(m):,}, {time.time()-t:.0f} с, МБ {rss()}")
t = time.time(); l0 = g.l0_geo_db(15000, ZONE); print(f"l0_geo_db(15000): {len(l0):,}, {time.time()-t:.0f} с, МБ {rss()}")
t = time.time(); r = g.region_index(("ADM1",)); print(f"region_index: {len(r):,}, {time.time()-t:.0f} с, МБ {rss()}")
try:
    from geo import districts as d
    t = time.time(); n = d.countries("оболонь"); print(f"районы: источник {d.source()}, оболонь → {n}, {time.time()-t:.0f} с, МБ {rss()}")
except Exception as e:
    print("районы: ошибка", e)
for k in ("флорида", "онтарио", "британская колумбия", "киевская область", "крым", "бавария"):
    print("регион", k, r.get(k))
print("ru-название FR/CA/US/NZ:", [g.country_name_ru(c) for c in ("FR", "CA", "US", "NZ")])
PY
echo "память сервера:"; free -m | head -2
systemd-run --quiet --wait --pipe --collect -p User=fgs -p Nice=10 -p MemoryMax=3G \
  -E GEOBASE_PATH=/var/data/geobase.sqlite /opt/fgs/venv/bin/python "$D/m.py" 2>&1 | tail -25
rm -rf "$D"
