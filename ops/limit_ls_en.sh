#!/usr/bin/env bash
# Только чтение: какие готовые итоги лежат в папке разборов (имена и размеры, без содержимого).
set -uo pipefail
BASE=/opt/fgs/prefilter_en/out
ls -la --time-style=long-iso "$BASE" | awk '{print $5, $6, $7, $8}' | cut -c1-120 | head -150
echo "--- planner_groups"; ls -la --time-style=long-iso "$BASE/planner_groups" 2>/dev/null | awk '{print $5, $6, $7, $8}' | head -60
echo "--- planner"; ls -la --time-style=long-iso "$BASE/planner" 2>/dev/null | awk '{print $5, $6, $7, $8}' | head -40
exit 0
