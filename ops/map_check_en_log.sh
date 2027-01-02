#!/usr/bin/env bash
# Только чтение: журнал итоговой живой проверки (parser/map_check_en.py). На экран — только числа.
set -uo pipefail
D=/opt/fgs/prefilter_en/out/map-check
echo "сейчас $(date -u +%T) UTC; проверка: $(systemctl is-active fgs-map-check 2>/dev/null || true); исследование: $(systemctl is-active fgs-research-new 2>/dev/null || true); живое сравнение соседнего чата: $(systemctl is-active fgs-limit-mix 2>/dev/null || true); сервис: $(systemctl is-active fgs-backend || true); свободной памяти $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ"
[ -f "$D/bg.log" ] && sed -n "$(grep -n '^=== ' "$D/bg.log" | tail -1 | cut -d: -f1),\$p" "$D/bg.log" | grep -vE 'http://|https://|@' | cut -c1-400 | tail -60
exit 0
