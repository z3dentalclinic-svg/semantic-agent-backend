#!/usr/bin/env bash
# Сколько стоил полный прогон: суммы стоимости из ответов /api/apply-filters в кабинете владельца
# (l3_stats.cost_usd и другие поля *cost* верхнего уровня) по прогонам «<тег>-<задание>». Только числа, без ключей.
# Запуск: Actions → Server task → ops/regtest_cost.sh (на VPS от root). Только чтение.
set -euo pipefail
cat > /tmp/rcost.py <<'PY_EOF'
import gzip, json, os, sqlite3
RUNS = "/var/data/runs/0"
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True, timeout=30)
cols = [r[1] for r in db.execute("PRAGMA table_info(run_ops)")]
print("run_ops:", cols)

def walk_cost(o, path, acc):
    if isinstance(o, dict):
        for k, v in o.items():
            p = path + "." + k if path else k
            if isinstance(v, (int, float)) and not isinstance(v, bool) and "cost" in k.lower():
                acc[p] = acc.get(p, 0.0) + float(v)
            elif isinstance(v, dict) and len(p) < 60:
                walk_cost(v, p, acc)

for tag in ("rs3", "rs4"):
    rows = db.execute("SELECT id, created_at FROM runs WHERE user_id = 0 AND id LIKE ? ORDER BY created_at",
                      (tag + "-%",)).fetchall()
    acc, n, nerr, ops_cost = {}, 0, 0, {}
    for rid, _ in rows:
        for op, c in db.execute("SELECT op, cost FROM run_ops WHERE run_id = ?", (rid,)):
            try:
                ops_cost[op] = ops_cost.get(op, 0.0) + float(c or 0)
            except Exception:
                pass
        r = db.execute("SELECT file FROM run_ops WHERE run_id = ? AND op = 'filters' ORDER BY id DESC LIMIT 1",
                       (rid,)).fetchone()
        if not r:
            continue
        p = os.path.join(RUNS, rid, r[0])
        if not os.path.exists(p):
            continue
        with gzip.open(p, "rt", encoding="utf-8") as f:
            d = json.load(f)
        n += 1
        if ((d.get("l3_stats") or {}).get("l3_error") or 0) > 0:
            nerr += 1
        walk_cost(d, "", acc)
    print(f"{tag}: прогонов {len(rows)}, с ответом фильтров {n}, из них с ошибками L3 {nerr}")
    print("   кабинет run_ops.cost по операциям:", {k: round(v, 2) for k, v in sorted(ops_cost.items())})
    for k, v in sorted(acc.items(), key=lambda t: -t[1])[:12]:
        print(f"   {k}: {v:.2f}")
PY_EOF
python3 /tmp/rcost.py
