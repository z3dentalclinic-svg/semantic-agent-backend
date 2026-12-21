#!/usr/bin/env bash
# Сколько ключей с подстрокой WORD в каждом задании JOBSUB прогона TAG и в сохранённом сырье RAW (и из какого источника).
# Только числа, без ключей. Только чтение.
set -uo pipefail
TAG="rl12"; RAW="rs3"; JOBSUB="ru-C06 ua-C06"; WORD="сплит"
/usr/bin/python3 - "$TAG" "$RAW" "$JOBSUB" "$WORD" <<'PY'
import json, os, sys, collections
TAG, RAW, SUB, WORD = sys.argv[1:5]
R = "/var/data/regtest"
def walk_keys(o, depth=0):
    if depth > 4: return
    if isinstance(o, dict):
        yield ("dict", list(o.keys())[:20])
        for k, v in o.items():
            if isinstance(v, (dict, list)) and depth < 2:
                yield from (( f"{k}." + a, b) for a, b in walk_keys(v, depth + 1))
for fn in sorted(os.listdir(os.path.join(R, TAG))):
    if not any(x in fn for x in SUB.split()) or not fn.endswith(".json"): continue
    r = json.load(open(os.path.join(R, TAG, fn), encoding="utf-8"))
    n = sum(1 for k in r["dec"] if WORD in k.lower())
    line = f"{r['id']}: ключей {len(r['dec'])}, со «{WORD}» {n}"
    rp = os.path.join(R, RAW, fn)
    if os.path.exists(rp):
        raw = json.load(open(rp, encoding="utf-8"))
        src = raw.get("keywords_sources") or (raw.get("result") or {}).get("keywords_sources") or {}
        if src:
            c = collections.Counter()
            for k, s in src.items():
                if WORD in k.lower():
                    for x in (s or ["?"]): c[x] += 1
            line += f" | сырьё {RAW}: источники ключей со «{WORD}» {dict(c)}; всего по источникам " + str(dict(collections.Counter(x for s in src.values() for x in (s or ['?']))))
        else:
            # line += f" | сырьё {RAW}: поля верхнего уровня {list(raw.keys())[:15]}"
            rr = raw.get("raw")
            info = {}
            if isinstance(rr, dict):
                info["raw.поля"] = list(rr.keys())[:12]
                src2 = rr.get("keywords_sources") or {}
                if src2:
                    c = collections.Counter(x for k, s in src2.items() if WORD in k.lower() for x in (s or ["?"]))
                    info["источники «" + WORD + "»"] = dict(c)
                    info["все источники"] = dict(collections.Counter(x for s in src2.values() for x in (s or ["?"])))
                pl = rr.get("planner") or {}
                if isinstance(pl, dict):
                    info["planner"] = {k: pl.get(k) for k in ("ideas_total", "ideas_new", "ideas_error", "unsupported_country", "error") if k in pl}
            elif isinstance(rr, list):
                info["raw"] = f"список из {len(rr)}"
            st = raw.get("steps")
            if isinstance(st, (list, dict)):
                info["steps"] = (list(st.keys())[:10] if isinstance(st, dict) else [str(x.get("name") if isinstance(x, dict) else x)[:40] for x in st[:10]])
            line += f" | сырьё {RAW}: {info}"
    print(line)
PY
