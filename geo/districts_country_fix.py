"""Правка стран в districts.json (dcf_0.1, 2026-12-12, открытие стран RU-версии).

Проблема: у части записей districts.json страна записана не та, что у их города
(районы Бишкека — ru, Вильнюса — by, Кишинёва — ua, Шахт/Воронежа — ua и т.п.).
Все гео-фильтры (geo_garbage ПРОВЕРКИ 5–6, batch_post_filter, L0 detect_geo / foreign_geo)
берут страну района отсюда и режут свой район как чужой.

Правка — точечная: только записи, у которых новая страна одна из 14 постсоветских стран
(ru by kz uz kg tj tm az am ge md lt lv ee), и только если:
  1) старая страна — настоящий код (не unknown);
  2) имя города записи во всём GeoNames cities1000 (имена + альт-имена) принадлежит ровно одной стране,
     и это город от 15 000 жителей;
  3) имя района само не является городом старой страны (многострановые имена не трогаем);
  4) имя района не номерное («10 микрорайон») и не нарицательное (pymorphy3: известное NOUN/ADJF без Geox),
     и без слов микрорайон / мкр / квартал / отделение / «лет».
Список правок с прежними значениями — districts_country_fix_2026-12-12.json рядом с этим файлом.

Запуск из корня репозитория:
    python geo/districts_country_fix.py apply    # применить правки к districts.json
    python geo/districts_country_fix.py revert   # вернуть прежние страны (откат)
"""
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DISTRICTS = os.path.join(ROOT, "districts.json")
FIXES = os.path.join(os.path.dirname(os.path.abspath(__file__)), "districts_country_fix_2026-12-12.json")


def main(mode: str) -> None:
    with open(DISTRICTS, encoding="utf-8") as f:
        data = json.load(f)
    with open(FIXES, encoding="utf-8") as f:
        fixes = json.load(f)
    want_from, want_to = ("old", "new") if mode == "apply" else ("new", "old")
    changed = skipped = 0
    for name, fx in fixes.items():
        rec = data.get(name)
        if rec is None or (rec.get("country") or "").lower() != fx[want_from]:
            skipped += 1            # запись изменилась с момента расчёта — не трогаем
            continue
        rec["country"] = fx[want_to]
        changed += 1
    with open(DISTRICTS, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False)   # тот же формат, что у исходного файла
    print(f"{mode}: changed {changed}, skipped {skipped}")


if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in ("apply", "revert"):
        sys.exit("usage: python geo/districts_country_fix.py apply|revert")
    main(sys.argv[1])
