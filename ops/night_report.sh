#!/usr/bin/env bash
# Утренний отчёт ночной проверки (ops/night_check.sh): журнал, состояние служб, ход повтора. Только чтение.
# Подробные итоги и сравнение с rl3 — ops/regtest_rl_summary.sh и ops/regtest_rl_compare.sh с меткой из night_tag.
set -uo pipefail
D=/var/data/regtest
echo "== журнал ночной проверки =="; cat "$D/night.log" 2>/dev/null || echo "(журнала нет — ночная проверка не запускалась)"
echo "== службы =="
echo "night-check: $(systemctl is-active night-check 2>/dev/null)   regtest-replay: $(systemctl is-active regtest-replay 2>/dev/null)"
TAG=$(cat "$D/night_tag" 2>/dev/null || true)
if [ -n "$TAG" ] && [ -f "$D/$TAG/_status.json" ]; then
  echo "== $TAG =="
  python3 -c "import json;d=json.load(open('$D/$TAG/_status.json'));print({k:d.get(k) for k in ('state','done','total','secs','started','finished')});print('ошибки:',(d.get('errors') or [])[:20])"
fi
uptime
