#!/usr/bin/env bash
# Остановка живого сравнения (parser/map_crawl_en.py). Больше ничего не трогает.
set -uo pipefail
systemctl stop fgs-map-crawl 2>/dev/null && echo "сравнение остановлено" || echo "сравнение не шло"
exit 0
