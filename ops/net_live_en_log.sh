#!/usr/bin/env bash
# Только чтение: журнал фоновой пробы восстановления и учёт живых тестов (parser/net_live_en.py). На экран — только числа и метки адресов.
set -uo pipefail
D=/opt/fgs/prefilter_en/out/net-live
echo "сейчас $(date -u +%T) UTC; фоновая проба: $(systemctl is-active fgs-net-bg 2>/dev/null || true)"
[ -f "$D/bg.log" ] && grep -vE 'Warning|warn' "$D/bg.log" | tail -60
[ -f "$D/limits.log" ] && { echo "== разбор журналов ($(systemctl is-active fgs-net-limits 2>/dev/null || true))"; sed -n '/^[LM]\./,$p' "$D/limits.log"; }
[ -f "$D/ledger.json" ] && /opt/fgs/venv/bin/python - "$D/ledger.json" <<'PY'
import json, os, sys, time
d = json.load(open(sys.argv[1], encoding='utf-8'))
rp = os.path.join(os.path.dirname(sys.argv[1]), 'recover.json')
r = json.load(open(rp, encoding='utf-8')) if os.path.isfile(rp) else {'sent': 0, 'ips': {}}
print(f"учёт: отправлено {d['total'] + r['sent']}; заблокировано за всё время {len(d['blocked'])}")
for b in d['blocked']:
    b.update(r['ips'].get(f"{b['ip']}@{b['at']:.0f}") or {})
    print(f"  {b['ip']}: {time.strftime('%H:%M:%S', time.gmtime(b['at']))}, в тесте «{b['step']}» на запросе {b['sent_test']}; ещё заблокирован через {b.get('last_blocked_min')} мин, свободен через {b.get('free_min')} мин")
PY
exit 0
