#!/usr/bin/env bash
# Проверка сервера ops/probe.py в окружении сервиса (пользователь fgs, переменные из /opt/fgs/.env).
# Запуск: Actions → Server task → ops/probe.sh. Модели и import main — ops/probe_full.sh.
set -uo pipefail
systemd-run --quiet --wait --pipe --collect \
  -p User=fgs -p Group=fgs -p WorkingDirectory=/opt/fgs/app \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env -E HOME=/opt/fgs/home \
  /opt/fgs/venv/bin/python -u ops/probe.py ${PROBE_ARGS:-}
