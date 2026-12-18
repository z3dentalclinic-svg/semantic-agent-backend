#!/usr/bin/env bash
# Время шагов фильтров и объём L3 в двух полных прогонах (rs3 и rs4, общие задания) — по ответам из кабинета.
# Только числа. Только чтение.
set -uo pipefail
python3 - <<'PY'
import gzip, json, os, sqlite3
RUNS = "/var/data/runs/0"
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True, timeout=30)
def op(rid):
    r = db.execute("SELECT file FROM run_ops WHERE run_id = ? AND op = 'filters' ORDER BY id DESC LIMIT 1", (rid,)).fetchone()
    if not r:
        return None
    p = os.path.join(RUNS, rid, r[0])
    if not os.path.exists(p):
        return None
    with gzip.open(p, "rt", encoding="utf-8") as f:
        return json.load(f)
ids = [r[0][4:] for r in db.execute("SELECT id FROM runs WHERE user_id = 0 AND id LIKE 'rs4-%'")]
agg = {"rs3": {}, "rs4": {}}
l3 = {"rs3": {}, "rs4": {}}
n = 0
for jid in sorted(ids):
    a, b = op("rs3-" + jid), op("rs4-" + jid)
    if not (isinstance(a, dict) and isinstance(b, dict)):
        continue
    n += 1
    for tag, d in (("rs3", a), ("rs4", b)):
        for k, v in (d.get("_filter_timings") or {}).items():
            if isinstance(v, (int, float)):
                agg[tag][k] = agg[tag].get(k, 0) + v
        st = d.get("l3_stats") or {}
        for k, v in st.items():
            if isinstance(v, (int, float)) and not isinstance(v, bool):
                l3[tag][k] = l3[tag].get(k, 0) + v
print("общих заданий:", n)
keys = sorted(set(agg["rs3"]) | set(agg["rs4"]), key=lambda k: -(agg["rs4"].get(k, 0)))
for k in keys:
    print(f"  {k}: {agg['rs3'].get(k, 0):.0f} с → {agg['rs4'].get(k, 0):.0f} с")
print("l3_stats (суммы):")
for k in sorted(set(l3["rs3"]) | set(l3["rs4"])):
    print(f"  {k}: {l3['rs3'].get(k, 0):.0f} → {l3['rs4'].get(k, 0):.0f}")
PY
