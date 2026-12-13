#!/usr/bin/env bash
# Перезапуск приложения (fgs-backend) без выкладки кода — например, после пересборки общей гео-базы:
# индексы базы строятся при старте. Печатает память до/после и строки запуска гео-индексов.
set -uo pipefail
SERVICE=fgs-backend
MEM_BEFORE=$(systemctl show $SERVICE -p MemoryCurrent --value)
START=$(date '+%F %T')
systemctl restart $SERVICE
waited=0
until curl -fs -o /dev/null http://127.0.0.1:8000/; do
  sleep 5; waited=$((waited + 5)); [ $waited -lt 300 ] || { journalctl -u $SERVICE -n 60 --no-pager; exit 1; }
done
sleep 10
echo "сервис ответил через ${waited} с; память: до $((MEM_BEFORE/1048576)) МБ, после старта $(( $(systemctl show $SERVICE -p MemoryCurrent --value)/1048576 )) МБ"
journalctl -u $SERVICE --since "$START" --no-pager 2>/dev/null | grep -E "GEOBASE|\[BPF\] (индекс|регионы)|DISTRICTS|GEO_SQLITE|\[L0\] GEO_DB" | sed -E 's/^.*\]: //' | tail -12
free -m | head -2
