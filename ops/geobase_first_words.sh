#!/usr/bin/env bash
# Сколько названий общей гео-базы начинается с данного слова (только чтение, только числа и общие слова).
# Нужно для П7: слово-пометка («мкр», «жк», «микрорайон») начинает много названий, обрывок названия — одно-два.
set -uo pipefail
cat > /tmp/gb_first.py <<'PY'
import sqlite3, re, collections
con = sqlite3.connect("file:/var/data/geobase.sqlite?mode=ro&immutable=1", uri=True)
CYR = re.compile("^[а-яёіїєґўәғқңөұүһ]")
def first_counts(sql):
    c = collections.Counter()
    for (k,) in con.execute(sql):
        if not k or not CYR.match(k):
            continue
        parts = re.split(r"[ \-]", k, 1)
        if len(parts) == 2 and parts[1]:
            c[parts[0]] += 1
    return c
dn = first_counts("SELECT DISTINCT key FROM district")
nm = first_counts("SELECT DISTINCT key FROM name")
for w in ["мкр", "мкр.", "мкрн", "жк", "ж.к.", "микрорайон", "квартал", "кв.", "посёлок", "поселок", "санкт", "ханты",
          "йошкар", "южно", "усть", "набережные", "нижний", "новый", "улица", "село", "массив", "жилмассив"]:
    print(f"{w:12} районы {dn.get(w,0):6}  названия {nm.get(w,0):6}")
print("топ первых слов (районы):", [(w, n) for w, n in dn.most_common(40)])
print("топ первых слов (названия):", [(w, n) for w, n in nm.most_common(40)])
PY
/opt/fgs/venv/bin/python /tmp/gb_first.py 2>&1 | tail -40
