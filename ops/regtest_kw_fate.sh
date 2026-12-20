#!/usr/bin/env bash
# Судьба ключей с подстрокой SUB в заданиях с суффиксом JOBS_SUFFIX: сколько VALID / GREY / TRASH и каким фильтром
# срезаны, в прогонах rs3 и rs5 (ответы /api/apply-filters из кабинета). Только числа — без ключей.
# Запуск: Actions → Server task → ops/regtest_kw_fate.sh (на VPS от root). Только чтение.
set -euo pipefail
SUB="алмат"
JOBS_SUFFIX="kz-L00"
cat > /tmp/kwfate.py <<'PY_EOF'
import collections, gzip, json, os, sqlite3, sys
SUB, SUF = sys.argv[1], sys.argv[2]
RUNS = "/var/data/runs/0"
T_LO, T_HI = 1797233400, 1797544800
jobs = [j for j in json.load(open("/var/data/regtest/jobs_all.json", encoding="utf-8")) if j["id"].endswith(SUF)]
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True, timeout=30)
def kt(k):
    return k if isinstance(k, str) else ((k.get("keyword") or k.get("query") or "") if isinstance(k, dict) else "")
def op_json(rid, op):
    r = db.execute("SELECT file FROM run_ops WHERE run_id = ? AND op = ? ORDER BY id DESC LIMIT 1", (rid, op)).fetchone()
    if not r:
        return None
    p = os.path.join(RUNS, rid, r[0])
    if not os.path.exists(p):
        return None
    with gzip.open(p, "rt", encoding="utf-8") as f:
        return json.load(f)
def find_run(tag, job):
    cands = [tag + "-" + job["id"]]
    if tag == "rs3":
        cands += [r[0] for r in db.execute(
            "SELECT id FROM runs WHERE user_id = 0 AND seed = ? AND created_at BETWEEN ? AND ? ORDER BY created_at DESC",
            (job["seed"], T_LO, T_HI))]
    for rid in cands:
        d = op_json(rid, "filters")
        if isinstance(d, dict):
            return d
    return None
for tag in ("rs3", "rs5"):
    c = collections.Counter()
    for job in jobs:
        d = find_run(tag, job)
        if not d:
            continue
        dec = {}
        for k in d.get("anchors") or []:
            dec[kt(k)] = ("T", "")
        for k in d.get("keywords") or []:
            dec[kt(k)] = ("V", "")
        for k in d.get("keywords_grey") or []:
            dec[kt(k)] = ("G", "")
        for kw, b in ((d.get("_trace") or {}).get("blocked_keywords") or {}).items():
            v = dec.get(kw, ("T", ""))[0]
            dec[kw] = (v, str((b or {}).get("blocked_by") or "").replace("_filter", ""))
        for kw, (v, by) in dec.items():
            if SUB in kw:
                c[v + ":" + by] += 1
    print(f"{tag} «{SUB}» в *{SUF}: всего {sum(c.values())}; " + ", ".join(f"{k}={n}" for k, n in c.most_common()))
PY_EOF
python3 /tmp/kwfate.py "$SUB" "$JOBS_SUFFIX"
