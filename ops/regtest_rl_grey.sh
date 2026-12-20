#!/usr/bin/env bash
# Задания платного прогона TAG, где после L3 остались GREY (L3 не ответил?): номера заданий, счётчики L3 и
# последние строки журнала сервиса про L3 (без ключей). Только чтение.
set -uo pipefail
TAG="rl3"
D=/var/data/regtest
/usr/bin/python3 - "$D/$TAG" <<'PY'
import json, os, sys, collections
d = sys.argv[1]
import datetime
reasons = collections.Counter(); n = 0
for fn in sorted(os.listdir(d), key=lambda f: os.path.getmtime(os.path.join(d, f))):
    if not fn.endswith(".json") or fn.startswith("_"):
        continue
    r = json.load(open(os.path.join(d, fn), encoding="utf-8"))
    n += 1
    g = sum(1 for v in r["dec"].values() if v[0] == "G")
    ge = r.get("geo_exist_stats") or {}
    reasons[(bool(ge.get("skipped")), str(ge.get("reason"))[:60])] += 1
    t = datetime.datetime.fromtimestamp(os.path.getmtime(os.path.join(d, fn)), datetime.timezone.utc).strftime("%H:%M")
    if g or (ge.get("skipped") and "error" in str(ge.get("reason")).lower()):
        print(f"{t} {r['id']}: GREY {g}; L3 {r.get('l3_stats')}; geo_exist {ge}")
print("всего заданий", n, "| geo_exist (пропущен, причина):", dict(reasons))
PY
echo "--- replay.out: строки про L3 / OpenAI (без ключей), последние"
grep -naiE "\[L3|openai|quota|rate.?limit|429|insufficient|timeout|budget|error|ошибк" "$D/$TAG/replay.out" 2>/dev/null | sed -E 's/[«"][^»"]{0,300}[»"]/«…»/g' | cut -c1-260 | tail -30
echo "--- размер replay.out: $(wc -l < "$D/$TAG/replay.out" 2>/dev/null) строк"
