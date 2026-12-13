#!/usr/bin/env bash
# Последние записи журнала сервиса fgs-backend и нагрузка (ничего не меняет).
# Запуск: Actions → Server task → ops/logs_tail.sh
set -uo pipefail
echo "== uptime ==";  uptime
echo "== memory ==";  free -h
echo "== top cpu =="; ps -eo pid,pcpu,pmem,etime,cmd --sort=-pcpu | head -8
echo "== e5 vector cache =="; ls -la /var/data/models/e5_word_vectors.sqlite* 2>/dev/null || echo "нет файла"
echo "== journal (последние 15 минут, хвост) =="
journalctl -u fgs-backend --since "15 min ago" --no-pager | tail -150
