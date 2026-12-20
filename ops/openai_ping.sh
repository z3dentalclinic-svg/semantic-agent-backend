#!/usr/bin/env bash
# Проверка доступа к OpenAI ключом сервиса (L3): код ответа и тип ошибки, без ключа и без данных. Один крошечный
# запрос к модели L3 (несколько токенов) и список моделей.
set -uo pipefail
set -a; . /opt/fgs/.env; set +a
M="${L3_MODEL:-gpt-5.6-sol}"
echo "модель L3 из окружения: ${L3_MODEL:-не задана (по умолчанию $M)}"
code=$(curl -s -o /tmp/oai_models.json -w '%{http_code}' https://api.openai.com/v1/models -H "Authorization: Bearer $OPENAI_API_KEY")
echo "GET /v1/models → HTTP $code"
python3 -c "import json;d=json.load(open('/tmp/oai_models.json'));e=d.get('error');print('ошибка:',e.get('type'),e.get('code'),str(e.get('message'))[:160]) if e else print('моделей:',len(d.get('data',[])))" 2>/dev/null
body=$(printf '{"model":"%s","messages":[{"role":"user","content":"ok"}],"max_completion_tokens":16}' "$M")
code=$(curl -s -o /tmp/oai_chat.json -w '%{http_code}' https://api.openai.com/v1/chat/completions -H "Authorization: Bearer $OPENAI_API_KEY" -H "Content-Type: application/json" -d "$body")
echo "POST /v1/chat/completions ($M) → HTTP $code"
python3 -c "import json;d=json.load(open('/tmp/oai_chat.json'));e=d.get('error');print('ошибка:',e.get('type'),e.get('code'),str(e.get('message'))[:200]) if e else print('ответ есть, токенов:',d.get('usage',{}).get('total_tokens'))" 2>/dev/null
rm -f /tmp/oai_models.json /tmp/oai_chat.json
