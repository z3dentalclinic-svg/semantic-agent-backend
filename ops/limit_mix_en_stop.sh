#!/usr/bin/env bash
# Остановка живого сравнения (parser/limit_mix_en.py). Больше ничего не трогает.
set -uo pipefail
systemctl stop fgs-limit-mix 2>/dev/null && echo "сравнение остановлено" || echo "сравнение не шло"
exit 0
