#!/usr/bin/env bash
# Только чтение: журнал живой проверки общей очереди (parser/send_live_en.py). На экран — только числа и метки адресов.
set -uo pipefail
D=/opt/fgs/prefilter_en/out/send-live
echo "сейчас $(date -u +%T) UTC; проверка: $(systemctl is-active fgs-send-live 2>/dev/null || true); сервис: $(systemctl is-active fgs-backend || true); загрузка $(cut -d' ' -f1-3 /proc/loadavg)"
[ -f "$D/bg.log" ] && sed -n "$(grep -n '^=== ' "$D/bg.log" | tail -1 | cut -d: -f1),\$p" "$D/bg.log" | grep -vE 'http://|https://|@' | cut -c1-420 | tail -60
exit 0
