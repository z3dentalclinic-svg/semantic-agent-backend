#!/usr/bin/env bash
# Планировщик Google в прогонах ОАЭ (метка ae1): сколько идей дал, у скольких ключей есть частота, какая гео-цель и
# язык ушли в запрос. Только числа и служебные поля, без ключей. Только чтение.
set -uo pipefail
python3 - <<'PY'
import gzip, json, os, sqlite3
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True); db.row_factory = sqlite3.Row
for i in range(1, 11):
    rid = f"ae1-ae-{i:02d}"
    o = db.execute("SELECT file FROM run_ops WHERE run_id = ? AND op = 'filters' ORDER BY id DESC", (rid,)).fetchone()
    if not o:
        continue
    d = json.load(gzip.open(os.path.join("/var/data/runs/0", rid, o["file"]), "rt", encoding="utf-8"))
    P = d.get("planner") or {}
    M = P.get("metrics") or {}
    vols = []
    for v in (M.values() if isinstance(M, dict) else []):
        x = v.get("avg_monthly_searches", v.get("avg", v.get("volume"))) if isinstance(v, dict) else v
        try:
            vols.append(int(x or 0))
        except Exception:  # noqa: BLE001
            pass
    st = {k: v for k, v in (P.get("ideas_stats") or {}).items() if not isinstance(v, (list, dict))}
    ms = {k: v for k, v in (P.get("metrics_stats") or {}).items() if not isinstance(v, (list, dict))}
    print(f"{rid}: ключей с метрикой {len(vols)}, с частотой >0: {sum(1 for x in vols if x > 0)}, макс {max(vols) if vols else None}")
    print(f"   идеи: {st}")
    print(f"   метрики: {ms}")
PY
