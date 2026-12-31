#!/usr/bin/env bash
# Остановить исследование новых сидов: скрипт parser/research_new_en.py гасится, очереди парсеров останавливаются после текущего прогона
# (идущий прогон сервис доводит до конца сам). Готовые прогоны и итоги фильтров остаются; повторный запуск ops/research_new_en_bg.sh продолжит с места остановки.
set -uo pipefail
systemctl stop fgs-research-new 2>/dev/null && echo "скрипт исследования остановлен" || echo "скрипт исследования не шёл"
KEY=$(grep -m1 '^ACCESS_OWNER_KEY=' /opt/fgs/.env | cut -d= -f2-)
for p in suffix prefix infix missed; do
  echo "очередь $p: $(curl -s -m 15 -H "Authorization: Bearer $KEY" "http://127.0.0.1:8000/api/${p}-map-en/batch/stop" | /opt/fgs/venv/bin/python -c 'import json,sys
try: print(json.load(sys.stdin).get("status"))
except Exception as e: print("не прочиталась", type(e).__name__)')"
done
exit 0
