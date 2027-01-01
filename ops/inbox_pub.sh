#!/usr/bin/env bash
# Только чтение: открытая половина ключа сервера для закрытых списков (*_inbox.json). Закрытая половина сервер не покидает.
# Запуск: Actions → «Server task» → ветка en-research-new → ops/inbox_pub.sh
set -uo pipefail
K=/opt/fgs/prefilter_en/out/planner_deep/inbox.pem
[ -f "$K" ] || { echo "ключа нет: $K"; exit 1; }
openssl pkey -in "$K" -pubout
exit 0
