#!/usr/bin/env bash
# Время заданий двух полных прогонов (по id заданий, без сидов): среднее по группам и самые замедлившиеся.
set -uo pipefail
python3 - <<'PY'
import json, os, re, statistics as st
D = "/var/data/regtest"
def times(tag):
    out = {}
    p = os.path.join(D, tag)
    if not os.path.isdir(p):
        return out
    for f in os.listdir(p):
        if not f.endswith(".json") or f == "status.json":
            continue
        try:
            d = json.load(open(os.path.join(p, f)))
        except Exception:
            continue
        if not isinstance(d, dict) or not isinstance(d.get("steps"), dict):
            continue
        ms = sum(float(v.get("ms") or 0) for v in d["steps"].values() if isinstance(v, dict))
        out[d.get("id") or f[:-5]] = ms / 1000.0
    return out
def steps(tag, jid):
    try:
        d = json.load(open(os.path.join(D, tag, jid + ".json")))
        return {k: round(float(v.get("ms") or 0) / 1000) for k, v in d["steps"].items() if isinstance(v, dict)}
    except Exception:
        return {}
a, b = times("rs3"), times("rs4")
print("rs3:", len(a), "заданий; rs4:", len(b))
common = sorted(set(a) & set(b))
if common:
    print(f"общих {len(common)}: rs3 среднее {st.mean(a[j] for j in common):.0f} с, rs4 {st.mean(b[j] for j in common):.0f} с")
    grp = {}
    for j in common:
        g = re.sub(r"\d+$", "", j.split("-", 1)[1])
        grp.setdefault(g, []).append(j)
    for g, js in sorted(grp.items()):
        print(f"  группа {g}: {len(js)} заданий, rs3 {st.mean(a[j] for j in js):.0f} с → rs4 {st.mean(b[j] for j in js):.0f} с")
    worst = sorted(common, key=lambda j: b[j] - a[j], reverse=True)[:12]
    print("  больше всего замедлились: " + ", ".join(f"{j} {a[j]:.0f}→{b[j]:.0f}" for j in worst))
    agg = {}
    for j in common:
        sa, sb = steps("rs3", j), steps("rs4", j)
        for k in set(sa) | set(sb):
            x = agg.setdefault(k, [0, 0, 0])
            x[0] += sa.get(k, 0); x[1] += sb.get(k, 0); x[2] += 1
    print("  по шагам (сумма секунд rs3 → rs4): " + ", ".join(f"{k} {v[0]}→{v[1]}" for k, v in sorted(agg.items())))
PY
