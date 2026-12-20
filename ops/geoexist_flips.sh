#!/usr/bin/env bash
# geo_exist: какой проход даёт переключения ключей между живыми прогонами rs3 и rs5 (ответы /api/apply-filters из
# кабинета). Печатаются только числа и названия полей трассы. Только чтение.
set -euo pipefail
cat > /tmp/geflips.py <<'PY_EOF'
import collections, gzip, json, os, sqlite3
RUNS = "/var/data/runs/0"
T_LO, T_HI = 1797233400, 1797544800
jobs = json.load(open("/var/data/regtest/jobs_all.json", encoding="utf-8"))
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True, timeout=30)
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
def kt(k):
    return k if isinstance(k, str) else ((k.get("keyword") or k.get("query") or "") if isinstance(k, dict) else "")
shown = False
stat = collections.Counter()
by_pass = collections.Counter()
for job in jobs:
    a, b = find_run("rs3", job), find_run("rs5", job)
    if not a or not b:
        continue
    def ge_info(d):
        tr = d.get("_geo_exist_trace") or (d.get("_trace") or {}).get("geo_exist_trace") or []
        out = {}
        for t in tr if isinstance(tr, list) else []:
            for kw in t.get("keywords") or []:
                out[kw] = t
        bl = (d.get("_trace") or {}).get("blocked_keywords") or {}
        cut = {kw for kw, v in bl.items() if "geo_exist" in str((v or {}).get("blocked_by") or "")}
        return out, cut
    ta, ca = ge_info(a)
    tb, cb = ge_info(b)
    global_keys = set(kt(k) for k in (a.get("keywords") or []) + (a.get("keywords_grey") or []) + (a.get("anchors") or []))
    global_keys &= set(kt(k) for k in (b.get("keywords") or []) + (b.get("keywords_grey") or []) + (b.get("anchors") or []))
    flips = (ca ^ cb) & global_keys
    stat["jobs"] += 1
    stat["flips"] += len(flips)
    stat["cut_rs3"] += len(ca & global_keys)
    stat["cut_rs5"] += len(cb & global_keys)
    if not shown and (ta or tb):
        t0 = next(iter((ta or tb).values()))
        print("поля трассы geo_exist:", sorted(t0.keys()))
        shown = True
    _lab = set(b.get("_c5_intl_keywords") or [])
    stat["has_label_field"] += 1 if "_c5_intl_keywords" in b else 0
    stat["ge_cut_rs5_labelled"] += len(cb & _lab)
    stat["flip_rs5cut_labelled"] += len((cb - ca) & _lab & global_keys)
    stat["flip_rs5cut"] += len((cb - ca) & global_keys)
    for kw in flips:
        t = (tb.get(kw) if kw in cb else ta.get(kw)) or {}
        other = (ta.get(kw) if kw in cb else tb.get(kw)) or {}
        by_pass[(str(t.get("by") or t.get("class") or "?"), str(other.get("class") or "нет в трассе"),
                 str(other.get("area") or "-"))] += 1
print("заданий", stat["jobs"], "| общих срезов geo_exist rs3", stat["cut_rs3"], "rs5", stat["cut_rs5"], "| переключений", stat["flips"])
print("в ответах rs5 есть поле метки С5:", stat["has_label_field"], "| срезано geo_exist в rs5 из ключей с меткой С5:",
      stat["ge_cut_rs5_labelled"], "| новых срезов geo_exist в rs5:", stat["flip_rs5cut"], "из них с меткой С5:",
      stat["flip_rs5cut_labelled"])
print("переключения: (чем срезан там, где срезан) | (класс в другом прогоне, ответ прохода 2 в другом прогоне)")
for k, v in by_pass.most_common(30):
    print(f"   {v:5d}  {k[0]} | {k[1]} | {k[2]}")
PY_EOF
python3 /tmp/geflips.py
