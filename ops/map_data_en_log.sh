#!/usr/bin/env bash
# Только чтение: журнал выгрузки для пересборки карты EN (parser/map_data_en.py) и размеры готовых зашифрованных файлов. На экран — только числа.
set -uo pipefail
D=/opt/fgs/prefilter_en/out/map-rebuild
echo "сейчас $(date -u +%T) UTC; выгрузка: $(systemctl is-active fgs-map-data 2>/dev/null || true); исследование: $(systemctl is-active fgs-research-new 2>/dev/null || true); сервис: $(systemctl is-active fgs-backend || true); свободной памяти $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ"
[ -f "$D/bg.log" ] && sed -n "$(grep -n '^=== ' "$D/bg.log" | tail -1 | cut -d: -f1),\$p" "$D/bg.log" | grep -vE 'http://|https://|@' | cut -c1-500 | tail -80
ls -l --time-style=+%H:%M "$D" 2>/dev/null | awk '/sealed/ {print "файл", $7, $5, $6}'
exit 0
