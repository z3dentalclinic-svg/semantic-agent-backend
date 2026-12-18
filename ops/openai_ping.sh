#!/usr/bin/env bash
# Есть ли кредиты OpenAI: один крошечный запрос (gpt-5.6-sol, как в L3, до 16 токенов, доли цента) ключом сервиса.
# Печатает только код ответа и код ошибки — без текста ответа и без ключа.
# Запуск: Actions → Server task → ops/openai_ping.sh (на VPS от root).
set -uo pipefail
set -a; . /opt/fgs/.env; set +a
[ -n "${OPENAI_API_KEY:-}" ] || { echo "OPENAI_API_KEY не задан"; exit 1; }
OUT=$(mktemp); trap 'rm -f "$OUT"' EXIT
CODE=$(curl -s -o "$OUT" -w '%{http_code}' --max-time 60 https://api.openai.com/v1/chat/completions \
  -H "Authorization: Bearer $OPENAI_API_KEY" -H "Content-Type: application/json" \
  -d '{"model":"gpt-5.6-sol","reasoning_effort":"low","messages":[{"role":"user","content":"ok"}],"max_completion_tokens":16}')
ERR=$(python3 -c 'import json,sys
try:
    e=(json.load(open(sys.argv[1])) or {}).get("error") or {}
    print((e.get("code") or "")+" "+(e.get("type") or ""))
except Exception:
    print("")' "$OUT")
echo "OpenAI: HTTP $CODE ${ERR}"
date -u
