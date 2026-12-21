#!/usr/bin/env bash
# Останавливает ТОЛЬКО оставшийся процесс сверки L3 EN от прерванного запуска 21.12.2026 (второй запуск: --budget 4.00 --cap 1.00),
# если он ещё идёт. Других процессов не касается, сервис не трогает.
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/l3_en_stop.sh
set -uo pipefail
PAT='parser\.l3_cmp_en .*--budget 4\.00 --cap 1\.00'
N=$(pgrep -fc "$PAT" || true)
echo "процессов прерванного запуска: ${N:-0}"
if [ "${N:-0}" != "0" ]; then
  pgrep -f "$PAT" | while read -r P; do echo "идёт $(ps -o etimes= -p "$P" | tr -d ' ') с"; done
  pkill -TERM -f "$PAT" || true
  sleep 3
  echo "после остановки процессов: $(pgrep -fc "$PAT" || true)"
fi
echo "сервис: $(systemctl is-active fgs-backend || true)"
