#!/usr/bin/env bash
# Остановка живого разбора (parser/limit_live_en.py). Больше ничего не трогает.
set -uo pipefail
systemctl stop fgs-limit-live 2>/dev/null && echo "разбор остановлен" || echo "разбор не шёл"
exit 0
