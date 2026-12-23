#!/usr/bin/env bash
# Сид «сто дубай» превратился в «стоп дубай» (прогон ae1-ae-01, 23.12). Что вернул light-search: seed / original_seed /
# поля исправления; запись раннера (typo, seed_used). Только чтение, бесплатно.
set -uo pipefail
python3 - <<'PY'
import gzip, json, os, sqlite3
rec = json.load(open("/var/data/regtest/ae1/ae-01.json", encoding="utf-8"))
print("раннер:", {k: rec.get(k) for k in ("typo", "typo_err", "seed_used", "raw")}, "| задание:", rec.get("job"))
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True); db.row_factory = sqlite3.Row
o = db.execute("SELECT file FROM run_ops WHERE run_id = 'ae1-ae-01' AND op = 'parse'").fetchone()
d = json.load(gzip.open(os.path.join("/var/data/runs/0/ae1-ae-01", o["file"]), "rt", encoding="utf-8"))
print("light-search:", {k: d.get(k) for k in d if k not in ("keywords", "anchors", "keywords_grey", "_trace", "parser_stats")
                        and not isinstance(d.get(k), (list, dict))})
for k in d:
    if isinstance(d.get(k), dict) and ("seed" in k or "correct" in k or "typo" in k or "spell" in k):
        print("  ", k, json.dumps(d[k], ensure_ascii=False)[:300])
PY
