#!/usr/bin/env bash
# Какие названия из brands.json / retailers.json (словари сервиса, публичные) — ещё и города в гео-базе (от 15 тыс.).
# Нужно перед тем, как BPF начнёт считать бренды не-городами (решение Andrew 20.12 «надо исправить все баги»).
set -uo pipefail
/usr/bin/python3 - <<'PY'
import json, sqlite3
br = [str(x).lower() for x in json.load(open("/opt/fgs/app/brands.json", encoding="utf-8"))["brands"]]
rt = [str(x).lower() for x in json.load(open("/opt/fgs/app/retailers.json", encoding="utf-8"))["retailers"]]
con = sqlite3.connect("file:/var/data/geobase.sqlite?mode=ro&immutable=1", uri=True)
out = []
for n in sorted(set(br) | set(rt)):
    rows = con.execute("""SELECT p.cc, p.pop, p.fcode FROM name n JOIN place p ON p.gid=n.gid WHERE n.key=? AND p.fclass IN ('P','A')
                          AND p.fcode NOT IN ('PPLX','PPLH','PPLQ','PPLW') ORDER BY p.pop DESC LIMIT 3""", (n,)).fetchall()
    if rows and rows[0][1] >= 15000:
        out.append((n, rows[0][0], rows[0][1], rows[0][2], "retailer" if n in rt else "brand"))
print("пересечений:", len(out))
for o in out:
    print("  ", o)
PY
