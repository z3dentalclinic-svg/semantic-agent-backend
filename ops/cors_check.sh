#!/usr/bin/env bash
# Проверка, что страницы с диска (admin.html, autopilot.html — Origin: null) могут ходить на api.fgstools.io:
# preflight OPTIONS с заголовком Authorization и обычный GET.
set -uo pipefail
U=https://api.fgstools.io
echo "== preflight (OPTIONS) /access/admin/overview, Origin: null =="
curl -s -o /dev/null -D - -X OPTIONS "$U/access/admin/overview" -H 'Origin: null' \
  -H 'Access-Control-Request-Method: GET' -H 'Access-Control-Request-Headers: authorization' \
  | grep -iE '^HTTP|access-control-allow-(origin|headers|methods)'
echo "== GET /access/health, Origin: null =="
curl -s -o /dev/null -D - "$U/access/health" -H 'Origin: null' | grep -iE '^HTTP|access-control-allow-origin'
echo "== GET /access/admin/overview без ключа (ожидается 401, не CORS-ошибка) =="
curl -s -o /dev/null -w 'HTTP %{http_code}\n' "$U/access/admin/overview" -H 'Origin: null'
