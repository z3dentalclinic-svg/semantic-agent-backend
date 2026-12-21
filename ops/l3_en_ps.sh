#!/usr/bin/env bash
# Идёт ли ещё сверка L3 EN на сервере (после прерванного запуска) и какие закрытые файлы она оставила.
# Ничего не меняет и не останавливает. Запуск: Actions → «Server task» → ветка en-prefilter → ops/l3_en_ps.sh
set -uo pipefail
N=$(pgrep -fc 'parser\.l3_cmp_en' || true)
echo "процессов сверки L3: ${N:-0}"
pgrep -fa 'parser\.l3_cmp_en' | sed -E 's/(--only|--group) [^ ]+/\1 …/' | cut -c1-160 || true
systemctl list-units --type=service --state=running --no-legend 'run-*' 2>/dev/null | awk '{print "временная служба: "$1}' | head -5
ls -la --time-style=+%H:%M /opt/fgs/prefilter_en/out/l3cmp/ 2>/dev/null | awk 'NR>1 {print $5, $6, $7}' | tail -6
