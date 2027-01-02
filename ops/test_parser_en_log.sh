#!/usr/bin/env bash
# Только чтение: журнал тестового английского парсера и числа последних прогонов (out/test-parser). Ключи не печатаются.
set -uo pipefail
OUT=/opt/fgs/prefilter_en/out/test-parser
echo "сейчас $(date -u +'%F %T') UTC; тест: $(systemctl is-active fgs-test-parser 2>/dev/null || true)"
# tail -n 30 "$OUT/bg.log" 2>/dev/null | cut -c1-600        (0.1)
[ -f "$OUT/bg.log" ] && sed -n "$(grep -n '^=== ' "$OUT/bg.log" | tail -1 | cut -d: -f1),\$p" "$OUT/bg.log" | grep -vE 'http://|https://|@' | tail -60 | cut -c1-600
for d in $(ls -1d "$OUT"/2* 2>/dev/null | tail -n 12); do
  /opt/fgs/venv/bin/python - "$d/summary.json" <<'PY'
import json, sys
try:
    s = json.load(open(sys.argv[1], encoding='utf-8'))
    print(f"== карта {s.get('map') or 'старая'}, {s['seed']}: {s['seconds']} с, по тысячам {list((s.get('thousands') or {}).values())}; очередь {s['sent_by_queue']}, отправлено {s['sent_total']}, повторов {s['retried']}, потеряно {s['lost']}; подсказок {s['suggestions']}; "
          f"в пути {s['in_flight']}; адресов {s['ips_used']}, с адреса до {s['ip_max']}; статусы {s['statuses']}; парсеры {s['by_parser']}; агенты {s['by_agent']}; места живые {s['gaps_live']}, мёртвые {s['gaps_dead']}; остановлен {s['aborted']}")
except Exception as e:
    print('сводка не прочиталась', type(e).__name__)
PY
done
exit 0
