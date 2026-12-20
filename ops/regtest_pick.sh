#!/usr/bin/env bash
# Отбор проблемных заданий для платной проверки (Andrew 20.12: «выбери 50-60 проблемных датасетов из истории, на
# которых были баги и регрессии»). По парам повторов считает, у скольких ключей задания поменялось решение
# (V/G/T и шаг; только текст причины — не считается). Открыто — id заданий и числа (ключей нет).
set -uo pipefail
PAIRS="rp13:rp20 rl4:rl11 rl6:rl11 rl8:rl11"
/usr/bin/python3 - "$PAIRS" <<'PY'
import collections, json, os, sys
pairs = [p.split(":") for p in sys.argv[1].split()]
R = "/var/data/regtest"
def load(tag, fn):
    p = os.path.join(R, tag, fn)
    return json.load(open(p, encoding="utf-8")) if os.path.exists(p) else None
def st(v):
    return v[0] if v[0] != "T" else "T:" + (v[1] or "").replace("_filter", "")
tot = collections.defaultdict(dict)
for a, b in pairs:
    da = os.path.join(R, a)
    if not os.path.isdir(da) or not os.path.isdir(os.path.join(R, b)):
        print("нет", a, b); continue
    for fn in sorted(os.listdir(da)):
        if not fn.endswith(".json") or fn.startswith("_"):
            continue
        ra, rb = load(a, fn), load(b, fn)
        if not ra or not rb:
            continue
        n = sum(1 for k, v in ra["dec"].items() if k in rb["dec"] and st(v) != st(rb["dec"][k]))
        tot[ra["id"]][f"{a}>{b}"] = n
paid = set(f[:-5] for f in os.listdir(os.path.join(R, "rl3")) if f.endswith(".json") and not f.startswith("_")) if os.path.isdir(os.path.join(R, "rl3")) else set()
rows = sorted(tot.items(), key=lambda t: -sum(t[1].values()))
print("заданий с изменениями:", sum(1 for _, d in rows if sum(d.values())))
for jid, d in rows:
    s = sum(d.values())
    if s:
        print(f"{jid}\t{s}\t{'rl3' if jid in paid else '-'}\t" + " ".join(f"{k}={v}" for k, v in sorted(d.items()) if v))
PY
