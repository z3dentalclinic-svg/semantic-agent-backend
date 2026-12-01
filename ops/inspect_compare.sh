#!/usr/bin/env bash
# Разбор расхождений последней сверки chain_compare: для каждого ключа с разным вердиктом —
# что о нём записала трассировка на сервере и на Render (кто заблокировал, на каком слое).
set -uo pipefail
DIR=$(ls -d /opt/fgs/home/chain-compare-* | sort | tail -1)
echo "сверка: $DIR"
/opt/fgs/venv/bin/python - "$DIR" <<'PY'
import json, glob, sys
def kw(x): return (x if isinstance(x, str) else (x.get("query") or x.get("keyword") or "")).lower().strip()
def verd(r):
    v = {kw(k): "TRASH" for k in r.get("anchors") or []}
    v.update({kw(k): "GREY" for k in r.get("keywords_grey") or []}); v.update({kw(k): "VALID" for k in r.get("keywords") or []}); return v
def find(o, key, path=""):
    out = []
    if isinstance(o, dict):
        for k, v in o.items():
            if isinstance(k, str) and k.lower().strip() == key: out.append((f"{path}/{k}", v))
            out += find(v, key, f"{path}/{k}")
    elif isinstance(o, list):
        for i, v in enumerate(o):
            if isinstance(v, str) and v.lower().strip() == key: out.append((f"{path}[{i}]", v))
            elif isinstance(v, dict) and kw(v) == key: out.append((f"{path}[{i}]", v))
            else: out += find(v, key, f"{path}[{i}]")
    return out
for f in sorted(glob.glob(sys.argv[1] + "/*.json")):
    d = json.load(open(f, encoding="utf-8")); a, b = verd(d["vps"]), verd(d["render"])
    diff = sorted(k for k in set(a) | set(b) if a.get(k) != b.get(k))
    if not diff: continue
    print(f"\n== {d['seed']} (сырьё {len(d['raw'])}) ==")
    for side in ("vps", "render"):
        r = d[side]; print(f"  [{side}] ключи ответа: {sorted(r.keys())}")
    for k in diff:
        print(f"\n  КЛЮЧ {k!r}: в сырье={k in d['raw']}  сервер={a.get(k)} Render={b.get(k)}")
        for side in ("vps", "render"):
            hits = find(d[side], k)
            print(f"   [{side}] упоминаний: {len(hits)}")
            for p, v in hits[:8]:
                s = json.dumps(v, ensure_ascii=False); print(f"      {p}: {s[:300]}")
PY
