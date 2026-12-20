#!/usr/bin/env bash
# Состояние службы повтора (без содержимого журнала: там могут быть ключи прогонов). Только чтение.
set -uo pipefail
systemctl show -p ActiveState,SubState,ExecMainStatus,ExecMainStartTimestamp,MemoryCurrent regtest-replay 2>&1
D=/var/data/regtest
for t in $(ls -d $D/rp* 2>/dev/null | sed 's#.*/##' | sort -V | tail -2) $(ls -d $D/rl* 2>/dev/null | sed 's#.*/##' | sort -V | tail -1); do
  echo "$t: файлов $(ls $D/$t | wc -l); последний изменён $(stat -c %y "$(ls -t $D/$t/* | head -1)" 2>/dev/null)"
  python3 -c "import json;d=json.load(open('$D/$t/_status.json'));print({k:v for k,v in d.items() if k in ('state','done','total','errors','seconds','tag')})" 2>&1 | head -3
done
uptime
