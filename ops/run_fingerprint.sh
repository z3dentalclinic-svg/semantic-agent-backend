#!/usr/bin/env bash
# Когда сервис выполнил прогон с заданным отпечатком L3 (числа из выгрузки автопилота) и какая версия кода тогда стояла.
# Печатает только служебные строки с числами, без ключей. Только чтение.
set -uo pipefail
FP="VALID: 227, TRASH: 40, ERROR: 0 (API: 62.3"
journalctl -u fgs-backend --since "2026-12-01 00:00:00" --no-pager -o short-iso 2>/dev/null | grep -a "\[L3\] VALID: " | grep -aF "$FP" | cut -c1-200
echo "--- выкладки (время запуска сервиса и коммит)"
journalctl -u fgs-backend --since "2026-12-18 00:00:00" --no-pager -o short-iso 2>/dev/null | grep -aE "Started fgs-backend|Starting fgs-backend" | tail -12 | cut -c1-120
cd /opt/fgs/app 2>/dev/null && git log -1 --format='сейчас на сервере: %h %ad' --date=iso 2>/dev/null
ls -la --time-style=full-iso /opt/fgs/app/.deploy_sha /opt/fgs/app/DEPLOYED 2>/dev/null; cat /opt/fgs/app/.deploy_sha 2>/dev/null
