#!/usr/bin/env bash
# Только чтение: когда и почему последний раз перезапускался сервис fgs-backend, память машины. Ничего не меняет.
set -uo pipefail
systemctl show fgs-backend -p ActiveState -p ActiveEnterTimestamp -p NRestarts -p Result -p ExecMainStartTimestamp -p MemoryCurrent -p MemoryMax -p MemoryHigh
free -m | head -2
echo "остановки и запуски за последние 8 часов:"
journalctl -u fgs-backend --since "8 hours ago" --no-pager -o short-iso 2>/dev/null | grep -E "systemd\[|oom|Out of memory|Killed|Started|Stopped|Stopping|Main process exited|Failed" | cut -c1-200 | tail -20
echo "нехватка памяти в ядре:"
journalctl -k --since "8 hours ago" --no-pager -o short-iso 2>/dev/null | grep -iE "out of memory|oom-kill|killed process" | cut -c1-220 | tail -8
echo "таймеры и задания, связанные с сервисом:"
systemctl list-timers --all --no-pager 2>/dev/null | grep -iE "fgs|backend|restart" | cut -c1-200
exit 0
