#!/usr/bin/env bash
# Имена переменных в /opt/fgs/.env (без значений) и включена ли оплата Paddle на сервере.
set -uo pipefail
echo "переменные: $(grep -oE '^[A-Z][A-Z0-9_]*' /opt/fgs/.env | sort | tr '\n' ' ')"
systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory=/opt/fgs/app \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env -E HOME=/opt/fgs/home \
  /opt/fgs/venv/bin/python -c 'import sys; sys.path.insert(0,"."); from utils import payments as p; print("оплата включена:", p.enabled(), "| режим:", "песочница" if p.sandbox() else "боевой", "| вебхук:", p.WEBHOOK_PATH)' 2>&1 | grep -v "^\[" | tail -3
echo "вебхук снаружи без подписи (ожидается отказ 4xx, не 404/5xx): $(curl -s -o /dev/null -w 'HTTP %{http_code}' -X POST https://api.fgstools.io/pay/webhook -H 'Content-Type: application/json' -d '{}')"
