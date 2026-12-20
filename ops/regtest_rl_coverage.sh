#!/usr/bin/env bash
# Какие задания платного прогона TAG посчитаны с ответом Gemini, какие нет и какие не начаты — по типам сидов
# (C00…C09, L00…L09) и странам. Только чтение, номера заданий без ключей.
set -uo pipefail
TAG="rl3"
/usr/bin/python3 - /var/data/regtest "$TAG" <<'PY'
import collections, json, os, sys
D, TAG = sys.argv[1], sys.argv[2]
ids = set()
for t in os.listdir(D):
    if t.startswith("rp"):
        for fn in os.listdir(os.path.join(D, t)):
            if fn.endswith(".json") and not fn.startswith("_"):
                ids.add(fn[:-5])
done, bad = set(), set()
d = os.path.join(D, TAG)
for fn in os.listdir(d):
    if not fn.endswith(".json") or fn.startswith("_"):
        continue
    r = json.load(open(os.path.join(d, fn), encoding="utf-8"))
    g = sum(1 for v in r["dec"].values() if v[0] == "G")
    ge = r.get("geo_exist_stats") or {}
    if g or (int(ge.get("checked") or 0) > 0 and float(ge.get("cost_usd") or 0) == 0.0):
        bad.add(r["id"])
    else:
        done.add(r["id"])
missing = ids - done - bad
print(f"всего заданий {len(ids)}: посчитано {len(done)}, без ответа Gemini {len(bad)}, не начато {len(missing)}")
bytype = collections.defaultdict(lambda: [0, 0, 0])
for i in ids:
    t = i.split("-", 1)[1]
    bytype[t][0 if i in done else 1 if i in bad else 2] += 1
print("тип сида: посчитано / без ответа / не начато")
for t in sorted(bytype):
    a, b, c = bytype[t]
    print(f"   {t}: {a} / {b} / {c}")
PY
