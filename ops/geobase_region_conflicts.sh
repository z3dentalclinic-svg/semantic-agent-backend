#!/usr/bin/env bash
# Регионы (ADM1) общей гео-базы, чьё название — крупный город другой страны, а в своей стране это название
# есть только на «чужих» языках (нет русского, английского и основного): «душанбе» — таджикское название
# региона Бишкек (KG), из-за него в KG ключи с Душанбе проходят как свои. Показывает, что отсеет правило
# «такое название региона не считать своим для этой страны». Только чтение базы; названия мест — не данные прогонов.
# Запуск: Actions → Server task → ops/geobase_region_conflicts.sh (на VPS от root).
set -euo pipefail
cat > /tmp/rconf.py <<'PY'
import sqlite3, collections
DB = "/var/data/geobase.sqlite"
ZONE = {"ua", "ru", "by", "kz", "uz", "kg", "tj", "tm", "az", "am", "ge", "md", "lt", "lv", "ee"}
STRONG = {"ru", "", "en"}
con = sqlite3.connect(f"file:{DB}?mode=ro&immutable=1", uri=True)

def alpha_ok(key):
    if not (3 <= len(key) <= 50):
        return False
    a = False
    for ch in key:
        if ch.isalpha():
            a = True
            o = ord(ch)
            if not (o < 0x80 or 0x0400 <= o <= 0x04FF):
                return False
        elif ch not in " -'0123456789":
            return False
    return a

# город-победитель по названию (как city_index: места P от 1000, без PPLX)
win, best = {}, {}
for key, cc, pop in con.execute("SELECT n.key, p.cc, p.pop FROM place p JOIN name n ON n.gid = p.gid "
                                "WHERE p.fclass='P' AND p.pop >= 1000 AND p.fcode <> 'PPLX'"):
    if not cc or not alpha_ok(key):
        continue
    pop = int(pop or 0)
    if pop > best.get(key, -1):
        best[key], win[key] = pop, cc.lower()
reg = collections.defaultdict(lambda: {"langs": set(), "pop": 0, "cc": ""})
for key, gid, cc, pop, lang in con.execute("SELECT n.key, p.gid, p.cc, p.pop, n.lang FROM place p "
                                           "JOIN name n ON n.gid = p.gid WHERE p.fclass='A' AND p.fcode='ADM1'"):
    if not cc or len(key) < 4 or not alpha_ok(key):
        continue
    r = reg[(key, gid)]
    r["langs"].add(lang or "")
    r["pop"], r["cc"] = int(pop or 0), cc.lower()
pairs = {(k, r["cc"]) for (k, g), r in reg.items()}
strong_pairs = {(k, r["cc"]) for (k, g), r in reg.items() if r["langs"] & STRONG}
drop = []
for (k, cc) in sorted(pairs - strong_pairs):
    w = win.get(k)
    if w and w != cc and best.get(k, 0) >= 15000:
        drop.append((k, cc, w, best[k]))
print(f"пар «название региона → страна»: {len(pairs):,}; без русского/английского/основного: {len(pairs - strong_pairs):,}")
print(f"из них название — город другой страны от 15 тыс.: {len(drop):,}")
zd = [d for d in drop if d[1] in ZONE or d[2] in ZONE]
print(f"касаются стран зоны (регион или город): {len(zd)}")
langs = {}
for (k, g), r in reg.items():
    langs.setdefault((k, r["cc"]), set()).update(r["langs"])
for k, cc, w, p in zd[:80]:
    print(f"   {k}: регион {cc} [{','.join(sorted(langs.get((k, cc), [])))}] — город {w} нас.{p}")
print("пример вне зоны:", [(k, cc, w) for k, cc, w, p in drop if not (cc in ZONE or w in ZONE)][:25])
PY
/usr/bin/python3 /tmp/rconf.py
