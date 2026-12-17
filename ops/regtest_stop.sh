#!/usr/bin/env bash
# Остановить серверный регресс-прогон после текущего задания (файл STOP). Продолжить: ops/regtest_start.sh.
# Запуск: Actions → Server task → ops/regtest_stop.sh (на VPS от root).
set -uo pipefail
TAG=rs3
OUT=/var/data/regtest/$TAG
[ -d "$OUT" ] || { echo "папки прогона нет"; exit 0; }
touch "$OUT/STOP" && chown fgs:fgs "$OUT/STOP"
echo "STOP поставлен; служба: $(systemctl is-active regtest-$TAG 2>/dev/null || true)"
tail -n 3 "$OUT/progress.log" 2>/dev/null
