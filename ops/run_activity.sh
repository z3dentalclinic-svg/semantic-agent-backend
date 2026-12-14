#!/usr/bin/env bash
# Идут ли прогоны: запросы к API за последние 3 часа по 15 минут и по путям (без IP и тел запросов).
set -uo pipefail
J=$(journalctl -u fgs-backend --since "-3 hours" --no-pager -o short-iso 2>/dev/null)
echo "POST к /api по 15 минут (UTC):"
printf '%s\n' "$J" | grep -E '"POST /api' | awk '{t=substr($1,12,5); h=substr(t,1,2); m=substr(t,4,2); m=int(m/15)*15; printf "%s:%02d\n", h, m}' | sort | uniq -c
echo "по путям за 3 часа:"
printf '%s\n' "$J" | grep -oE '"POST /api[a-zA-Z0-9_/.-]*' | sed 's/"//' | sort | uniq -c | sort -rn | head -8
echo "последний POST: $(printf '%s\n' "$J" | grep -E '"POST /api' | tail -1 | cut -c1-19)"
echo "ошибки 5xx за 3 ч: $(printf '%s\n' "$J" | grep -cE '" 5[0-9]{2}')"
echo "сейчас: $(date -u +%H:%M) UTC; приложение запущено: $(systemctl show fgs-backend -p ActiveEnterTimestamp --value)"
