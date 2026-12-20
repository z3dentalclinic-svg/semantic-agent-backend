#!/usr/bin/env bash
# Справка для вопроса о полной модели векторов: память, ядра, сколько занимает сервис, какие модели лежат на диске.
# Только чтение. Запуск: Actions → «Server task» → ветка en-prefilter → ops/l15_en_meminfo.sh
set -uo pipefail
echo "память, МБ: всего $(awk '/MemTotal/ {print int($2/1024)}' /proc/meminfo), доступно $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo), подкачка $(awk '/SwapTotal/ {print int($2/1024)}' /proc/meminfo)"
echo "ядер: $(nproc); процессор: $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | xargs)"
echo "ускорение int8 (vnni): $(grep -m1 -o -E 'avx512_vnni|avx_vnni' /proc/cpuinfo | sort -u | tr '\n' ' ' || true)$(grep -q -E 'avx512_vnni|avx_vnni' /proc/cpuinfo || echo нет)"
PID=$(systemctl show -p MainPID --value fgs-backend 2>/dev/null || echo 0)
[ "${PID:-0}" != "0" ] && echo "сервис занимает, МБ: $(awk '/VmRSS/ {print int($2/1024)}' /proc/$PID/status)"
echo "диск /var/data: свободно $(df -Pm /var/data | awk 'NR==2 {print $4}') МБ"
echo "модели на диске:"
for D in /var/data/models /tmp/fastembed_cache; do
  [ -d "$D" ] && du -sm "$D"/* 2>/dev/null | sed 's/^/  /' | grep -v sqlite | cut -c1-140
done
ls -la /var/data/models/*.sqlite 2>/dev/null | awk '{print "  кеш векторов:", $5, "байт", $9}'
echo "сервис: $(systemctl is-active fgs-backend || true)"
