#!/usr/bin/env bash
# Удаляет старое окружение Python 3.11 (/opt/fgs/venv.prev), оставшееся после перехода на 3.12.16.
# Перед удалением проверяет, что рабочее окружение — 3.12 и сервис отвечает.
set -euo pipefail
V=/opt/fgs/venv
"$V/bin/python" -V | grep -q '^Python 3\.12\.' || { echo "рабочее окружение не 3.12 — не удаляю"; exit 1; }
curl -fs -o /dev/null http://127.0.0.1:8000/ || { echo "сервис не отвечает — не удаляю"; exit 1; }
if [ -d /opt/fgs/venv.prev ]; then
  echo "удаляю /opt/fgs/venv.prev ($(du -sh /opt/fgs/venv.prev | cut -f1), $(/opt/fgs/venv.prev/bin/python -V 2>&1 || echo '?'))"
  rm -rf /opt/fgs/venv.prev
fi
ls -d /opt/fgs/venv.prev 2>/dev/null && { echo "не удалилось"; exit 1; } || echo "venv.prev удалён; рабочее: $("$V/bin/python" -V); сервис: $(curl -s -o /dev/null -w 'HTTP %{http_code}' http://127.0.0.1:8000/)"
df -h / | tail -1
