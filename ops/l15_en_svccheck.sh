#!/usr/bin/env bash
# Проверка после замеров: не перезапускался ли сервис и не убивала ли система процессы из-за нехватки памяти. Только чтение.
set -uo pipefail
echo "сейчас: $(date -u '+%F %T') UTC"
echo "сервис: $(systemctl is-active fgs-backend || true); запущен: $(systemctl show -p ActiveEnterTimestamp --value fgs-backend); перезапусков: $(systemctl show -p NRestarts --value fgs-backend)"
PID=$(systemctl show -p MainPID --value fgs-backend 2>/dev/null || echo 0)
[ "${PID:-0}" != "0" ] && echo "сервис занимает, МБ: $(awk '/VmRSS/ {print int($2/1024)}' /proc/$PID/status); в подкачке, МБ: $(awk '/VmSwap/ {print int($2/1024)}' /proc/$PID/status)"
echo "память, МБ: доступно $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo), подкачка занята $(awk '/SwapTotal/ {t=$2} /SwapFree/ {f=$2} END {print int((t-f)/1024)}' /proc/meminfo)"
echo "убитые из-за памяти за сутки: $(journalctl -k --since '24 hours ago' 2>/dev/null | grep -ciE 'out of memory|oom-kill|killed process' || true)"
journalctl -k --since '24 hours ago' 2>/dev/null | grep -iE 'out of memory|killed process' | tail -5 | cut -c1-160
echo "записи сервиса о запусках за 3 часа: $(journalctl -u fgs-backend --since '3 hours ago' 2>/dev/null | grep -ciE 'Started|Stopped|Main process exited' || true)"
journalctl -u fgs-backend --since '3 hours ago' 2>/dev/null | grep -iE 'Started|Stopped|Main process exited|Deactivated' | tail -6 | cut -c1-150
