#!/usr/bin/env bash
# Идут ли прогоны: запросы к API за последние 30 минут по путям и время последнего (без IP и тел запросов).
set -uo pipefail
J=$(journalctl -u fgs-backend --since "-30 min" --no-pager 2>/dev/null)
echo "строк журнала за 30 мин: $(printf '%s\n' "$J" | wc -l)"
printf '%s\n' "$J" | grep -oE '"(GET|POST) /[a-zA-Z0-9_/.-]*' | sed 's/"//' | sort | uniq -c | sort -rn | head -12
echo "последний POST: $(printf '%s\n' "$J" | grep -E '"POST /' | tail -1 | grep -oE '^[A-Z][a-z]{2} [0-9]+ [0-9:]+')"
echo "ошибки 5xx за 30 мин: $(printf '%s\n' "$J" | grep -cE '" 5[0-9]{2}')"
echo "сейчас на сервере: $(date -u +%H:%M) UTC; аптайм приложения: $(systemctl show fgs-backend -p ActiveEnterTimestamp --value)"
