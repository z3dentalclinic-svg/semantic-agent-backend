#!/usr/bin/env bash
# Последние трейсбеки сервиса fgs-backend (ничего не меняет). Только строки трейсбека и ошибки — без данных ключей.
set -uo pipefail
journalctl -u fgs-backend --since "40 min ago" --no-pager | grep -nE "Traceback|Error|error|File \"/opt/fgs/app|line [0-9]+, in" \
  | grep -vE "keyword|Ключ" | tail -60
