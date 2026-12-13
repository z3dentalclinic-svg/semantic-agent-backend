#!/usr/bin/env bash
# Откуда в общей базе кириллические названия мелких городов (язык, пометки, население) — только чтение.
set -uo pipefail
cat > /tmp/gb_np.py <<'PY'
import sqlite3
b = sqlite3.connect("file:/var/data/geobase.sqlite?mode=ro&immutable=1", uri=True)
W = ["прадо", "чиа", "турбо", "калифорния", "малибу", "дент", "опп", "леад", "варта", "мае", "тиса", "зара",
     "окленд", "гамильтон", "вроцлав", "гданьск", "бирмингем", "манчестер", "сиэтл", "майами", "торонто",
     "умань", "аксу", "истра", "чита", "гавар", "цахкадзор", "хотов", "рогань"]
for w in W:
    rows = b.execute("SELECT p.cc, p.pop, p.fcode, n.lang, n.flags FROM name n JOIN place p ON p.gid = n.gid "
                     "WHERE n.key = ? AND p.fclass = 'P' AND p.pop >= 1000 ORDER BY p.pop DESC LIMIT 6", (w,)).fetchall()
    print(f"{w:12}", rows)
# сколько кириллических названий в индексе городов по языку названия
import re
CYR = re.compile(r"[а-яё]")
cnt = {}
for key, lang, cc, pop in b.execute("SELECT n.key, n.lang, p.cc, p.pop FROM name n JOIN place p ON p.gid = n.gid "
                                    "WHERE p.fclass = 'P' AND p.pop >= 1000 AND p.fcode != 'PPLX'"):
    if CYR.search(key):
        z = "zone" if cc in {"UA","RU","BY","KZ","UZ","KG","TJ","TM","AZ","AM","GE","MD","LT","LV","EE"} else "other"
        k = (lang or "''", z)
        cnt[k] = cnt.get(k, 0) + 1
for (lang, z), n in sorted(cnt.items(), key=lambda x: -x[1])[:30]:
    print("язык", lang, z, n)
PY
chmod 644 /tmp/gb_np.py
systemd-run --quiet --wait --pipe --collect -p User=fgs -p Nice=15 -p MemoryMax=1500M /opt/fgs/venv/bin/python /tmp/gb_np.py 2>&1 | tail -70
rm -f /tmp/gb_np.py
