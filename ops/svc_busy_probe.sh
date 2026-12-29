#!/usr/bin/env bash
# Только чтение: занят ли сейчас сервис fgs-backend (перед выкладкой, чтобы не оборвать чужой прогон).
# Печатает только числа и время: сколько строк журнала сервиса за последние минуты и состояние очереди ворот.
set -uo pipefail
echo "сервис: $(systemctl is-active fgs-backend || true), запущен $(systemctl show fgs-backend -p ActiveEnterTimestamp --value); сейчас $(date -u '+%F %T') UTC"
for M in 1 3 10; do
  echo "строк журнала сервиса за последние $M мин: $(journalctl -u fgs-backend --since "$M min ago" --no-pager -o cat 2>/dev/null | wc -l)"
done
echo "последняя строка журнала: $(journalctl -u fgs-backend -n 1 --no-pager -o short-iso 2>/dev/null | cut -c1-25)"
KEY=$(grep -m1 '^ACCESS_OWNER_KEY=' /opt/fgs/.env | cut -d= -f2-)
curl -s -m 10 -H "Authorization: Bearer $KEY" http://127.0.0.1:8000/access/queue | /opt/fgs/venv/bin/python -c '
import json, sys
try:
    d = json.load(sys.stdin)
    def nums(o, pre=""):
        out = {}
        if isinstance(o, dict):
            for k, v in o.items():
                if isinstance(v, (int, float)) and not isinstance(v, bool): out[pre + str(k)] = v
                elif isinstance(v, (dict, list)): out.update(nums(v, pre + str(k) + "."))
        elif isinstance(o, list):
            out[pre + "len"] = len(o)
        return out
    print("очередь ворот (числа):", nums(d))
except Exception as e:
    print("очередь ворот: не прочиталась", type(e).__name__)
'
echo "процессы опытов на сервере: $(systemctl list-units --type=service --state=running --no-pager 2>/dev/null | grep -c '^ *run-')"
exit 0
