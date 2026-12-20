#!/usr/bin/env bash
# Задания платного прогона TAG, где после L3 остались GREY (L3 не ответил?): номера заданий, счётчики L3 и
# последние строки журнала сервиса про L3 (без ключей). Только чтение.
set -uo pipefail
TAG="rl3"
D=/var/data/regtest
/usr/bin/python3 - "$D/$TAG" <<'PY'
import json, os, sys, collections
d = sys.argv[1]
for fn in sorted(os.listdir(d)):
    if not fn.endswith(".json") or fn.startswith("_"):
        continue
    r = json.load(open(os.path.join(d, fn), encoding="utf-8"))
    g = sum(1 for v in r["dec"].values() if v[0] == "G")
    if g:
        print(f"{r['id']}: GREY {g}; L3 {r.get('l3_stats')}; mtime {os.path.getmtime(os.path.join(d, fn)):.0f}")
PY
echo "--- журнал повтора (regtest-replay): L3 / OpenAI за 40 минут"
journalctl -u regtest-replay --since "40 minutes ago" --no-pager 2>/dev/null | grep -iE "\[L3|openai|quota|rate.?limit|429|insufficient|timeout|budget"  | sed -E 's/[«"][^»"]{0,200}[»"]/«…»/g' | tail -25
echo "--- последние строки журнала повтора (без ключей)"
journalctl -u regtest-replay --since "10 minutes ago" --no-pager 2>/dev/null | grep -iE "l3|error|ошиб|warn" | sed -E 's/[«"][^»"]{0,200}[»"]/«…»/g' | tail -15
