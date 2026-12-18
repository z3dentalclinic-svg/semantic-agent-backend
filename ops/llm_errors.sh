#!/usr/bin/env bash
# Ошибки платных API в журнале сервиса за последние N часов: только строки с «API error»/«quota»/«rate»/«timeout»,
# сгруппированы, обрезаны до 160 знаков; ключевые слова запросов в такие строки не попадают. Только чтение.
set -uo pipefail
H=5
journalctl -u fgs-backend --since "$H hours ago" --no-pager 2>/dev/null \
 | grep -iE "api error|insufficient|quota|rate.?limit|429|402|401|timed? ?out|ReadTimeout|ConnectTimeout|billing|credit" \
 | sed -E 's/^[A-Z][a-z]{2} [0-9]+ [0-9:]+ [^ ]+ [^:]+: //' \
 | sed -E 's/[0-9a-f]{8}-[0-9a-f-]{27,}/<id>/g; s/req_[A-Za-z0-9]+/<req>/g' \
 | cut -c1-160 | sort | uniq -c | sort -rn | head -25
echo "== первые и последние такие строки (время) =="
journalctl -u fgs-backend --since "$H hours ago" --no-pager 2>/dev/null | grep -iE "api error|insufficient|quota" | head -2 | cut -c1-60
journalctl -u fgs-backend --since "$H hours ago" --no-pager 2>/dev/null | grep -iE "api error|insufficient|quota" | tail -2 | cut -c1-60
