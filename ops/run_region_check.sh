#!/usr/bin/env bash
# Проверка cab_0.4 / cr_0.1 (21.12): 1) запрос фильтров по KZ (моя фраза, бесплатная цепочка без LLM) под прогоном
# «probe-cc» → в кабинете у прогона region = kz; 2) кластеры: страна по _trace.country, когда в l3_stats региона нет.
set -uo pipefail
cd /opt/fgs/app
sudo -u fgs env $(grep -v '^#' /opt/fgs/.env | grep -E '^(ACCESS_OWNER_KEY|GEOBASE|DISTRICTS)[A-Z_]*=' | xargs) /opt/fgs/venv/bin/python - <<'PY'
import json, os, sqlite3, sys, urllib.request
sys.path.insert(0, "/opt/fgs/app")
KEY = os.environ["ACCESS_OWNER_KEY"].strip()
body = json.dumps({"keywords": ["ремонт кондиционеров", "ремонт кондиционеров цена"], "seed": "ремонт кондиционеров",
                   "country": "kz", "language": "ru", "filters": "pre,geo,nogeoexist,bpf,l0"}, ensure_ascii=False).encode()
req = urllib.request.Request("http://127.0.0.1:8000/api/apply-filters", data=body, method="POST",
                             headers={"Authorization": "Bearer " + KEY, "Content-Type": "application/json",
                                      "X-Run": "probe-cc", "User-Agent": "fgs-probe"})
d = json.loads(urllib.request.urlopen(req, timeout=300).read().decode())
print("ответ фильтров: _trace.country =", (d.get("_trace") or {}).get("country"), "| l3_stats =", d.get("l3_stats"))
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True, timeout=30)
print("кабинет, прогон probe-cc:", db.execute("SELECT id, user_id, region, mode FROM runs WHERE id = 'probe-cc'").fetchall())
from clustering_test import runner as R
base = {"seed": "s", "keywords": ["a"], "l3_stats": {}, "_trace": {"country": "kz"}}
print("кластеры без L3 (страна kz), без таблицы main:", R.extract_inputs_from_light_search(dict(base))["region"])
import types
m = types.ModuleType("main"); m._COUNTRY_NAMES_RU = {"kz": "Казахстан"}; sys.modules["main"] = m
print("то же с таблицей L3:", R.extract_inputs_from_light_search(dict(base))["region"])
print("старый ответ без _trace:", R.extract_inputs_from_light_search({"seed": "s", "keywords": ["a"], "l3_stats": {}})["region"])
print("L3 работал (region в l3_stats):", R.extract_inputs_from_light_search(dict(base, l3_stats={"region": "Армения"}))["region"])
PY
