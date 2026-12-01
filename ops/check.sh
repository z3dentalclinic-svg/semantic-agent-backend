#!/usr/bin/env bash
# Проверка связи и состояния сервера (ничего не меняет).
set -uo pipefail
echo "== host ==";   hostname; uname -srm; grep PRETTY_NAME /etc/os-release
echo "== whoami =="; id
echo "== cpu ==";    nproc
echo "== memory =="; free -h
echo "== disk ==";   df -h /
echo "== uptime =="; uptime
echo "== fgs ==";    ls -la /opt/fgs 2>/dev/null || echo "/opt/fgs ещё нет"
systemctl is-active fgs-backend 2>/dev/null || true
