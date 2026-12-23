#!/usr/bin/env bash
# Города ОАЭ в Google Ads (geo_target_constant: country AE, City, ENABLED) — каноническое имя для uule подсказок.
# Плюс название страны по-русски из общей гео-базы. Бесплатно, только чтение.
set -uo pipefail
W=$(mktemp -d /tmp/aeg-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
cat > "$W/p.py" <<'PY'
import asyncio, logging, sys
sys.path.insert(0, "/opt/fgs/app"); logging.disable(logging.WARNING)
import httpx
from utils import keyword_planner as KP
async def go():
    async with httpx.AsyncClient() as c:
        rows = await KP._search(c, "SELECT geo_target_constant.id, geo_target_constant.name, geo_target_constant.canonical_name, "
                                   "geo_target_constant.target_type, geo_target_constant.status FROM geo_target_constant "
                                   "WHERE geo_target_constant.country_code = 'AE' AND geo_target_constant.target_type IN ('City', 'Country') "
                                   "AND geo_target_constant.status = 'ENABLED'")
        for r in rows:
            g = r.get("geoTargetConstant") or {}
            print(f"   {g.get('targetType')}\t{g.get('id')}\t{g.get('name')}\t{g.get('canonicalName')}")
        print("всего:", len(rows))
asyncio.run(go())
try:
    from geo import geobase as GB
    print("гео-база: название страны ae →", GB.country_name_ru("ae") if GB.enabled() else "база выключена")
except Exception as e:  # noqa: BLE001
    print("гео-база: ошибка", e)
PY
chown -R fgs:fgs "$W"
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env -p MemoryMax=2G \
  -p WorkingDirectory=/opt/fgs/app /opt/fgs/venv/bin/python -u "$W/p.py" 2>&1 | tail -120
