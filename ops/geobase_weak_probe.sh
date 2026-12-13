#!/usr/bin/env bash
# Сильные и слабые названия индекса городов (код geo/geobase.py из ветки gb-wip) — только чтение.
set -uo pipefail
D=/tmp/gb_weak; rm -rf "$D"; mkdir -p "$D/geo"
curl -fsSL "https://raw.githubusercontent.com/z3dentalclinic-svg/semantic-agent-backend/gb-wip/geo/geobase.py" -o "$D/geo/geobase.py" || { echo "не скачал"; exit 1; }
touch "$D/geo/__init__.py"
cat > "$D/w.py" <<'PY'
import sys, time, resource
sys.path.insert(0, "/tmp/gb_weak")
from geo import geobase as g
t = time.time(); w, m, b = g.city_index(1000); wk = g.weak_city_index(1000)
print(f"сильных {len(w):,}, слабых {len(wk):,}, {time.time()-t:.0f} с, МБ {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024}")
ZONE = frozenset({"ua", "ru", "by", "kz", "uz", "kg", "tj", "tm", "az", "am", "ge", "md", "lt", "lv", "ee"})
l0 = g.l0_geo_db(15000, ZONE)
for k in ["прадо", "чиа", "турбо", "калифорния", "малибу", "дент", "опп", "леад", "варта", "мае", "тиса", "зара",
          "окленд", "гамильтон", "вроцлав", "гданьск", "бирмингем", "манчестер", "сиэтл", "майами", "торонто",
          "истра", "аксу", "алтай", "умань", "армавир", "москва", "одесса", "торревьеха", "бенидорм", "марбелья",
          "карловы вары", "хайфа", "нетания", "ашдод", "бруклин", "лион", "ницца"]:
    print(f"{k:14} сильное={w.get(k)} нас.={b.get(k)} слабое={wk.get(k)} L0={sorted(l0.get(k, []))}")
PY
systemd-run --quiet --wait --pipe --collect -p User=fgs -p Nice=10 -p MemoryMax=3G \
  -E GEOBASE_PATH=/var/data/geobase.sqlite /opt/fgs/venv/bin/python "$D/w.py" 2>&1 | grep -v "^\[" | tail -45
rm -rf "$D"
