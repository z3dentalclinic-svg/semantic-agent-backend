#!/usr/bin/env bash
# Ошибки платных API в журнале сервиса за последние N часов: только тексты ошибок провайдеров (кредиты, квоты,
# лимиты, таймауты), без строк запросов; печатается время (без содержимого) и сводка. Только чтение.
set -uo pipefail
H=6
J=$(journalctl -u fgs-backend --since "$H hours ago" --no-pager -o short-iso 2>/dev/null | grep -v -iE "HTTP Request|complete/search|suggest")
echo "$J" | grep -oiE "credit_balance_exhausted|insufficient_quota|rate_limit_exceeded|RESOURCE_EXHAUSTED|overloaded_error|ReadTimeout|ConnectTimeout|API error [0-9]{3}" \
  | sort | uniq -c | sort -rn
echo "== время первой и последней ошибки кредитов OpenAI =="
echo "$J" | grep -E "credit_balance_exhausted|insufficient_quota" | head -1 | cut -c1-25
echo "$J" | grep -E "credit_balance_exhausted|insufficient_quota" | tail -1 | cut -c1-25
echo "== успешных ответов OpenAI за то же время (строки с usage/total_tokens) =="
echo "$J" | grep -ciE "\"total_tokens\"|tokens_prompt"
