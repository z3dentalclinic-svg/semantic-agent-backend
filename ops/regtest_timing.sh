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
        if not f.endswith(".json") or f in ("status.json",):
            continue
        try:
            d = json.load(open(os.path.join(p, f)))
        except Exception:
            continue
        jid = d.get("id") or f[:-5]
        sec = d.get("seconds") or d.get("sec") or d.get("elapsed")
        if isinstance(sec, (int, float)):
            out[jid] = float(sec)
        else:
            steps = d.get("steps") or {}
            if isinstance(steps, dict):
                tot = sum(float(v.get("s") or v.get("sec") or 0) for v in steps.values() if isinstance(v, dict))
                if tot:
                    out[jid] = tot
    return out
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
# что лежит в файле задания (ключи верхнего уровня) — для отладки формата
for tag in ("rs4",):
    p = os.path.join(D, tag)
    fs = [f for f in os.listdir(p) if f.endswith(".json") and f != "status.json"] if os.path.isdir(p) else []
    if fs:
        d = json.load(open(os.path.join(p, fs[0])))
        print("поля файла задания:", sorted(d.keys())[:30])
        st_ = d.get("steps")
        if isinstance(st_, dict):
            print("шаги:", {k: (sorted(v.keys()) if isinstance(v, dict) else type(v).__name__) for k, v in list(st_.items())[:6]})
PY
