#!/usr/bin/env bash
# Память сервера и сколько гео-базы сейчас в кеше ОС (fincore). Только чтение.
set -uo pipefail
free -m
echo "---"
ls -la /var/data/*.sqlite /var/data/*.db 2>/dev/null | awk '{print $5, $9}'
echo "--- в кеше ОС:"
command -v fincore >/dev/null && fincore /var/data/geobase.sqlite /var/data/geo.sqlite /var/data/cabinet.sqlite 2>/dev/null || echo "fincore нет"
echo "--- процесс службы:"
ps -o pid,rss,vsz,etime,cmd -C uvicorn 2>/dev/null | cut -c1-150
echo "--- swap/oom за сутки:"; journalctl -k --since "2026-12-22 00:00" --no-pager 2>/dev/null | grep -iE "oom|out of memory|killed process" | tail -5 || true
