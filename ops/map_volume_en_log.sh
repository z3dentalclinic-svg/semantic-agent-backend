#!/usr/bin/env bash
# Только чтение: журнал запроса частоты (parser/map_volume_en.py). На экран — только числа.
set -uo pipefail
L=/opt/fgs/prefilter_en/out/map-rebuild/volume.log
echo "сейчас $(date -u +%T) UTC; частота: $(systemctl is-active fgs-map-volume 2>/dev/null || true); свободной памяти $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ"
[ -f "$L" ] && sed -n "$(grep -n '^=== ' "$L" | tail -1 | cut -d: -f1),\$p" "$L" | grep -vE 'http://|https://|@' | cut -c1-300 | tail -60
exit 0
