#!/usr/bin/env bash
# Пауза исследования новых сидов перед выкладкой правки в сервис: скрипт parser/research_new_en.py гасится, идущая очередь НЕ останавливается — сервис
# доводит текущий прогон сам. Печатает состояние четырёх очередей (можно запускать повторно, чтобы дождаться конца прогона). Продолжить — ops/research_new_en_restart.sh.
set -uo pipefail
systemctl stop fgs-research-new 2>/dev/null && echo "скрипт исследования остановлен" || echo "скрипт исследования не шёл"
KEY=$(grep -m1 '^ACCESS_OWNER_KEY=' /opt/fgs/.env | cut -d= -f2-)
busy=0
for p in suffix prefix infix missed; do
  s=$(curl -s -m 15 -H "Authorization: Bearer $KEY" "http://127.0.0.1:8000/api/${p}-map-en/batch/status" | /opt/fgs/venv/bin/python -c 'import json,sys
try:
    d=json.load(sys.stdin); it=(d.get("items") or [{}])[0]; r=d.get("run") or {}; pr=r.get("progress") or {}
    print(d.get("status"), "| сид:", it.get("seed"), it.get("status"), "| прогон:", (f"{pr.get(chr(114)+chr(101)+chr(99)+chr(111)+chr(114)+chr(100)+chr(101)+chr(100))} из {pr.get(chr(112)+chr(108)+chr(97)+chr(110)+chr(110)+chr(101)+chr(100))}, этап {pr.get(chr(115)+chr(116)+chr(97)+chr(103)+chr(101))}" if r else "нет"))
except Exception as e: print("не прочиталась", type(e).__name__)')
  echo "очередь $p: $s"
  case "$s" in running*) busy=1 ;; esac
done
echo "сейчас $(date -u +%T) UTC; идёт прогон: $([ $busy = 1 ] && echo да || echo нет); выложено: $(cut -c1-7 /opt/fgs/DEPLOYED 2>/dev/null || echo '?')"
exit 0
