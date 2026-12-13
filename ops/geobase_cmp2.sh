#!/usr/bin/env bash
# Шаг 5 общей гео-базы: сравнение того, что видит geo_garbage, в старой /var/data/geo.sqlite и в общей
# гео-базе /var/data/geobase.sqlite (только чтение). Сравниваются кириллические названия городов
# (класс P/T): победитель — место с наибольшим населением, как выбирает geo_garbage. Берутся названия,
# у которых хотя бы в одной базе есть место от 5000 жителей. Вариант «без исторических названий»
# (флаг 8 в общей базе) — отдельной строкой.
set -uo pipefail
if systemctl is-active --quiet geobase-build; then echo "сборка базы ещё идёт — сравнение не запускаю"; exit 0; fi
cat > /tmp/gb_cmp2.py <<'PY'
import sqlite3, re, time, json
t0 = time.time()
THR = 5000
# geo_garbage спрашивает ключи с ё→е; берём русские и украинские буквы без ё
CYR = re.compile(r"^[а-яіїєґ' -]*[а-яіїєґ][а-яіїєґ' -]*$")
con = sqlite3.connect("file:/var/data/geobase.sqlite?mode=ro&immutable=1", uri=True)
con.execute("PRAGMA temp_store=FILE")
o = sqlite3.connect("file:/var/data/geo.sqlite?mode=ro&immutable=1", uri=True)
print("meta:", dict(con.execute("SELECT k, v FROM meta").fetchall()))
print("индексы старой базы:", [r[0] for r in o.execute("SELECT sql FROM sqlite_master WHERE type='index'")])
def top(c, sql):
    return {n for (n,) in c.execute(sql) if n and CYR.match(n)}
names = top(o, f"SELECT DISTINCT name FROM geo WHERE fclass IN ('P','T') AND pop >= {THR}")
print(f"старая база: {len(names):,} кир. названий с местом ≥{THR} ({time.time()-t0:.0f} с)")
nb = top(con, f"SELECT DISTINCT n.key FROM place p JOIN name n ON n.gid = p.gid WHERE p.fclass IN ('P','T') AND p.pop >= {THR}")
print(f"общая база: {len(nb):,} ({time.time()-t0:.0f} с)")
names |= nb
QO = "SELECT country, MAX(pop) FROM geo WHERE name = ? AND fclass IN ('P','T')"
HAS_INFL = bool(con.execute("SELECT 1 FROM sqlite_master WHERE name = 'name_infl'").fetchone())
print("падежные формы в базе:", HAS_INFL)
# общая база = названия (+ падежные формы из name_infl, если есть) — как читает geo_garbage
_INF = (" UNION ALL SELECT p.cc AS cc, p.pop AS pop FROM name_infl i JOIN place p ON p.gid = i.gid "
        "WHERE i.key = ? AND p.fclass IN ('P','T')") if HAS_INFL else ""
QN = ("SELECT cc, MAX(pop) FROM (SELECT p.cc AS cc, p.pop AS pop FROM name n JOIN place p ON p.gid = n.gid "
      "WHERE n.key = ? AND p.fclass IN ('P','T')" + _INF + ")")
QH = ("SELECT cc, MAX(pop) FROM (SELECT p.cc AS cc, p.pop AS pop FROM name n JOIN place p ON p.gid = n.gid "
      "WHERE n.key = ? AND p.fclass IN ('P','T') AND (n.flags & 8) = 0" + _INF + ")")
NARGS = 2 if HAS_INFL else 1
res = {"all": ([], [], []), "nohist": ([], [], [])}
for i, nm in enumerate(sorted(names)):
    ow = o.execute(QO, (nm,)).fetchone()
    for tag, q in (("all", QN), ("nohist", QH)):
        nw = con.execute(q, (nm,) * NARGS).fetchone()
        add, rem, chg = res[tag]
        if ow[0] is None and nw[0] is not None and (nw[1] or 0) >= THR:
            add.append((nm, nw[0], nw[1] or 0))
        elif nw[0] is None and ow[0] is not None and (ow[1] or 0) >= THR:
            rem.append((nm, ow[0], ow[1] or 0))
        elif ow[0] is not None and nw[0] is not None and ow[0] != nw[0]:
            chg.append((nm, ow[0], ow[1] or 0, nw[0], nw[1] or 0))
print(f"сравнено {len(names):,} названий ({time.time()-t0:.0f} с)")
for tag, title in (("all", "общая база"), ("nohist", "без исторических")):
    add, rem, chg = res[tag]
    add.sort(key=lambda x: -x[2]); rem.sort(key=lambda x: -x[2]); chg.sort(key=lambda x: -max(x[2], x[4]))
    print(f"== {title}: новые {len(add):,} | пропавшие {len(rem):,} | сменилась страна-победитель {len(chg):,}")
    print("  новые:", json.dumps([f"{a}:{b}:{c}" for a, b, c in add[:70]], ensure_ascii=False))
    print("  пропавшие:", json.dumps([f"{a}:{b}:{c}" for a, b, c in rem[:50]], ensure_ascii=False))
    print("  смена страны:", json.dumps([f"{a}: {b}:{c} → {d}:{e}" for a, b, c, d, e in chg[:90]], ensure_ascii=False))
# то же — только места русскоязычной зоны и стран, куда RU-версия выходит первыми
FOCUS = {"UA", "RU", "BY", "KZ", "UZ", "KG", "TJ", "TM", "AZ", "AM", "GE", "MD", "LT", "LV", "EE",
         "PL", "DE", "IL", "US", "GB", "CA", "AU", "NZ", "FR", "ES", "IT", "CZ", "TR"}
for tag, title in (("all", "общая база"),):
    add, rem, chg = res[tag]
    rem_f = [x for x in rem if x[1] in FOCUS]
    chg_f = [x for x in chg if x[1] in FOCUS or x[3] in FOCUS]
    print(f"== {title}, зона и первые страны: пропавшие {len(rem_f):,} | смена страны {len(chg_f):,}")
    print("  пропавшие:", json.dumps([f"{a}:{b}:{c}" for a, b, c in rem_f[:150]], ensure_ascii=False))
    print("  смена страны:", json.dumps([f"{a}: {b}:{c} → {d}:{e}" for a, b, c, d, e in chg_f[:150]], ensure_ascii=False))
print(f"готово за {time.time()-t0:.0f} с")
PY
chmod 644 /tmp/gb_cmp2.py
systemd-run --quiet --wait --pipe --collect -p User=fgs -p Nice=15 -p IOSchedulingClass=idle -p MemoryMax=2000M \
  /opt/fgs/venv/bin/python /tmp/gb_cmp2.py 2>&1 | tail -60
rm -f /tmp/gb_cmp2.py
