"""П8: крупный город важнее одноимённого района (dbc_0.1, 2026-12-13, RU-версия).

Проблема: в districts.json названия крупных городов записаны районами других городов:
«ташкент» — район Соль-Илецка (ru), «витебск» — Воронежа (ru), «черкассы» — Твери (ru),
«кострома» — Кременчуга (ua), «тирасполь» — Витебска (by), «варшава» — Славянска (ua).
Из-за этого гео-фильтры видят у города две страны (L0 GEO_DB: «черкассы» → {ua, ru} —
в RU-прогоне свой) и режут/пропускают ключ с причиной «район чужого города → соль-илецк».

Правило (записи считаются заново командой compute):
  1) имя кириллицей, от 4 букв, одно слово (допустим дефис);
  2) все разборы pymorphy3 — топоним (Geox): не фамилия, не имя, не нарицательное слово;
  3) крупнейшее место GeoNames (cities1000, имена + альт-имена) с этим именем — от 100 000 жителей,
     и его страна отличается от страны записи;
  4) страна записи или страна города — одна из 15 стран RU-версии;
  5) в стране записи нет места с этим именем от 15 000 жителей;
  6) ни в одной другой стране RU-версии нет места с этим именем от 15 000 жителей
     (многострановые имена — отдельная задача Р2);
  7) крупный город — не сам город записи (другой geonameid и дальше 50 км).
Запись, прошедшая все условия, убирается из districts.json; её прежнее значение
хранится в districts_bigcity_fix_2026-12-13.json рядом с этим файлом.

Запуск из корня репозитория:
    python geo/districts_bigcity_fix.py compute   # пересчитать список (пишет JSON, файл районов не трогает)
    python geo/districts_bigcity_fix.py apply     # убрать записи из districts.json
    python geo/districts_bigcity_fix.py revert    # вернуть записи (откат)
"""
import json
import math
import os
import re
import sys
from collections import defaultdict

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DISTRICTS = os.path.join(ROOT, "districts.json")
FIXES = os.path.join(os.path.dirname(os.path.abspath(__file__)), "districts_bigcity_fix_2026-12-13.json")

RU_SCOPE = {"ua", "ru", "by", "kz", "uz", "kg", "tj", "tm", "az", "am", "ge", "md", "lt", "lv", "ee"}
BIG_CITY_POP = 100_000
SAME_NAME_TOWN_POP = 15_000
SAME_CITY_KM = 50
_CYR = re.compile("[а-яіїєґёўәғқңөұүһ]")


def _km(a, b):
    la1, lo1, la2, lo2 = map(math.radians, (a["latitude"], a["longitude"], b["latitude"], b["longitude"]))
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 6371 * 2 * math.asin(math.sqrt(h))


def compute(data: dict) -> dict:
    import geonamescache
    import pymorphy3
    morph = pymorphy3.MorphAnalyzer()
    cities = geonamescache.GeonamesCache(min_city_population=1000).get_cities()
    best = {}                                            # имя → крупнейшее место
    cc_pop = defaultdict(lambda: defaultdict(int))       # имя → страна → max население
    for c in cities.values():
        pop = c.get("population", 0)
        cc = c["countrycode"].lower()
        for n in {c["name"]} | set(c.get("alternatenames", [])):
            n = n.lower().replace("ё", "е")
            if len(n) < 3:
                continue
            cc_pop[n][cc] = max(cc_pop[n][cc], pop)
            if n not in best or pop > best[n]["population"]:
                best[n] = c
    out = {}
    for pos, (name, rec) in enumerate(data.items()):
        key = name.lower().replace("ё", "е")
        if not _CYR.search(key) or len(key) < 4 or " " in key:
            continue
        parses = morph.parse(key)
        if not parses or not all("Geox" in str(p.tag) for p in parses):
            continue
        big = best.get(key)
        if not big or big["population"] < BIG_CITY_POP:
            continue
        x = (rec.get("country") or "").lower()
        y = big["countrycode"].lower()
        if x in ("", "unknown") or x == y:
            continue
        if x not in RU_SCOPE and y not in RU_SCOPE:
            continue
        if cc_pop[key].get(x, 0) >= SAME_NAME_TOWN_POP:
            continue
        if any(cc not in (x, y) and cc in RU_SCOPE and p >= SAME_NAME_TOWN_POP for cc, p in cc_pop[key].items()):
            continue
        own = best.get((rec.get("city") or "").lower().replace("ё", "е"))
        if own and (own["geonameid"] == big["geonameid"] or _km(own, big) <= SAME_CITY_KM):
            continue
        out[name] = {"record": rec, "pos": pos, "big_city": big["name"], "big_country": y,
                     "pop": big["population"]}
    return out


def main(mode: str) -> None:
    with open(DISTRICTS, encoding="utf-8") as f:
        data = json.load(f)
    if mode == "compute":
        fixes = compute(data)
        with open(FIXES, "w", encoding="utf-8") as f:
            json.dump(fixes, f, ensure_ascii=False, indent=1)
        print(f"compute: {len(fixes)} records → {os.path.basename(FIXES)}")
        return
    with open(FIXES, encoding="utf-8") as f:
        fixes = json.load(f)
    changed = skipped = 0
    if mode == "apply":
        for name, fx in fixes.items():
            if data.get(name) != fx["record"]:
                skipped += 1          # запись изменилась с момента расчёта — не трогаем
                continue
            del data[name]
            changed += 1
    else:
        # возвращаем записи на прежние места (pos — индекс в исходном файле), чтобы файл совпал байт в байт
        items = list(data.items())
        for name, fx in sorted(fixes.items(), key=lambda kv: kv[1]["pos"]):
            if name in data:
                skipped += 1
                continue
            items.insert(fx["pos"], (name, fx["record"]))
            changed += 1
        data = dict(items)
    with open(DISTRICTS, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False)   # тот же формат, что у исходного файла
    print(f"{mode}: changed {changed}, skipped {skipped}")


if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in ("compute", "apply", "revert"):
        sys.exit("usage: python geo/districts_bigcity_fix.py compute|apply|revert")
    main(sys.argv[1])
