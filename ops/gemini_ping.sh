#!/usr/bin/env bash
# Проверка ключа Gemini сервиса: один крошечный запрос (1 токен ответа). Печатает код и тип ошибки, без ключа.
set -uo pipefail
set -a; . /opt/fgs/.env; set +a
M="gemini-3.6-flash"
code=$(curl -s -o /tmp/gem_ping.json -w '%{http_code}' \
  "https://generativelanguage.googleapis.com/v1beta/models/$M:generateContent?key=$GEMINI_API_KEY" \
  -H "Content-Type: application/json" -d '{"contents":[{"parts":[{"text":"ok"}]}],"generationConfig":{"maxOutputTokens":1}}')
echo "Gemini $M → HTTP $code"
python3 -c "import json;d=json.load(open('/tmp/gem_ping.json'));e=d.get('error');print('ошибка:',e.get('status'),str(e.get('message'))[:160]) if e else print('ответ есть')" 2>/dev/null
rm -f /tmp/gem_ping.json
echo "служба повтора: $(systemctl is-active regtest-replay 2>/dev/null)"
