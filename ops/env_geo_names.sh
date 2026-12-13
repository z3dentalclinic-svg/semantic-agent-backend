#!/usr/bin/env bash
# Имена переменных окружения, касающихся гео-баз (только имена, без значений; только чтение).
set -uo pipefail
for f in /opt/fgs/.env /opt/fgs/server.env; do
  [ -f "$f" ] || { echo "$f: нет файла"; continue; }
  echo "$f: $(grep -oE '^[A-Z][A-Z0-9_]*' "$f" | grep -E 'GEO|DISTRICT|SQLITE' | sort | tr '\n' ' ')"
done
systemctl show fgs-api -p Environment 2>/dev/null | grep -oE '[A-Z][A-Z0-9_]*=' | grep -E 'GEO|SQLITE' | tr '\n' ' '; echo
