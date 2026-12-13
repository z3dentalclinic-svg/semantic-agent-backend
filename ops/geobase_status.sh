#!/usr/bin/env bash
# Ход сборки общей гео-базы (только чтение).
set -uo pipefail
echo "== unit"; systemctl status geobase-build --no-pager 2>/dev/null | head -6 || echo "unit не идёт"
echo "== log (хвост)"; tail -40 /var/data/geobase_build.log 2>/dev/null || echo "лога нет"
echo "== файлы"; ls -la /var/data/geobase* /var/data/geobase_src/ 2>/dev/null
echo "== место"; df -h /var/data | tail -1
echo "== память"; free -h | head -2
echo "== нагрузка"; uptime
