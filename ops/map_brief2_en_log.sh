#!/usr/bin/env bash
# Только чтение: журнал брифа моделей по карте EN (ops/map_brief2_en_bg.sh) — ход и ответы моделей. Ключей из прогонов там нет.
set -uo pipefail
LOG=/opt/fgs/prefilter_en/out/map-check/brief.log
echo "сейчас $(date -u +%T) UTC; бриф: $(systemctl is-active fgs-map-brief 2>/dev/null || true)"
[ -f "$LOG" ] && sed -n "$(grep -n '^=== ' "$LOG" | tail -1 | cut -d: -f1),\$p" "$LOG" | grep -vE 'sk-[A-Za-z0-9]' | tail -2500
exit 0
