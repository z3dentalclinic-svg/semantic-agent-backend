"""
l0_selftest_en.py — самопроверка английского L0 на известных случаях (без файлов прогонов и без сети).

  python -m parser.l0_selftest_en

Каждый случай: сид, набор ключей со сведениями пре-фильтра и ожидаемый вердикт (и сигнал, если важен).
Ключи здесь — учебные примеры из разбора 14.12.2026 и разметки Andrew 20.12.2026, настоящих прогонов в файле нет.
Полоса пре-фильтра (живой / спорный) в случаях оставлена, чтобы было видно: на решение L0 она больше не влияет.
"""
import importlib.util
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _load(name: str, relpath: str):
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, os.path.join(ROOT, relpath))
    m = importlib.util.module_from_spec(spec)
    sys.modules[name] = m
    spec.loader.exec_module(m)
    return m


_load('pre_filter_en', os.path.join('filters', 'pre_filter_en.py'))
l0 = _load('l0_filter_en', os.path.join('filters', 'l0_filter_en.py'))

GEO = l0.GeoNames({'portland': 650000, 'hoi an': 120000, 'dublin': 1024027, 'cork': 224004, 'london': 8961989,
                   'pakistan': 220000000, 'ireland': 5000000, 'kildare': 8634, 'tyre': 135204, 'palermo': 648260,
                   'medan': 1750971, 'cavan': 11741, 'uk': 3000000, 'rosemont': 22681, 'dublin airport': 20000},
                  codes={'or', 'tx', 'ie', 'nz', 'pk'})
L, D = 'живой', 'спорный'
QUAL = {'buy', 'price', 'cost', 'reviews', 'review', 'comparison', 'specs', 'alternatives', 'forum', 'problems'}   # как в метках парсера fin_*


def case(seed, rows):
    """rows: (ключ, полоса, класс, доля «нашей буквы» или None, ожидаемый вердикт, ожидаемый сигнал или '')."""
    ev = {}
    for k, band, mech, lone, _lab, _sig in rows:
        e = {'band': band, 'mech': mech}
        if lone is not None:
            e['lone'] = lone
        ev[k] = e
    f = l0.L0FilterEN(seed, geo=GEO, keys_for_forms=list(ev), qualifiers=QUAL)
    f.prepare(list(ev), ev)
    bad = []
    for k, band, mech, lone, lab, sig in rows:
        r = f.classify(k)
        if r['label'] != lab or (sig and sig not in r['signals']):
            bad.append(f"  сид «{seed}»: «{k}» → {r['label']} {r['signals']} ({r['reason']}); ждали {lab} {sig}")
    return len(rows), bad


CASES = [
    ("iphone repair", [
        ("iphone repair", L, 'A', None, 'VALID', 'exact_seed'),
        ("iphone repairs dublin", L, 'A', None, 'VALID', 'geo'),
        ("iphone repair portland or", L, 'A', None, 'VALID', 'geo'),            # OR — штат Орегон, не союз
        ("iphone repair hoi an", L, 'A', None, 'VALID', 'geo'),                 # Хойан, не артикль
        ("iphone repair and", L, 'A', None, 'TRASH', '-fragment'),
        ("iphone repair my", L, 'A', None, 'TRASH', '-fragment'),
        ("how to take iphone out of repair mode on find my", L, 'A', None, 'VALID', ''),   # Find My — название
        ("iphone ready for repair find my", L, 'A', None, 'VALID', ''),
        ("iphone in repair mode on find my", L, 'A', None, 'VALID', ''),
        ("a iphone repair", L, 'A', 1.0, 'TRASH', '-glue'),
        ("iphone x repair", L, 'A', 0.5, 'VALID', 'pair'),
        ("iphone x screen repair", L, 'A', 0.5, 'VALID', 'pair'),
        ("iphone x repair cost", L, 'A', 0.5, 'VALID', 'pair'),
        ("iphone repair q", L, 'A', 0.6, 'GREY', ''),                           # буква без опоры
        ("https support apple com iphone repair", L, 'A', None, 'TRASH', '-tech_garbage'),
        ("riparazione iphone palermo fast repair recensioni", L, 'A', None, 'TRASH', '-wrong_language'),
        # ("how to prepare.my iphone for.repair", L, 'A', None, 'VALID', ''),      # l0_en_0.2: точка между словами — не мусор
        ("how to prepare.my iphone for.repair", L, 'A', None, 'TRASH', '-dot_glue'),   # l0_en_0.3: точка между буквами — мусор (Andrew 20.12)
        ("iphone repair near.me", L, 'A', None, 'TRASH', '-dot_glue'),
        ("iphone+12+mini+screen 3a+lcd 2foled+ 2b+digitizer+repair+part 2c+kit", L, 'A', None, 'TRASH', '-plus_glue'),   # l0_en_0.5: закодированная ссылка
        ("used+gsm+unlocked iphone repair", L, 'A', None, 'TRASH', '-plus_glue'),
        ("best buy geek squad + iphone repair prices", L, 'A', None, 'VALID', None),    # отдельный плюс — не склейка
        ("iphone repair cost with applecare+", L, 'A', None, 'VALID', None),            # плюс в конце слова
        ("how.do.i get iphone out of repair mode", L, 'A', None, 'TRASH', '-dot_glue'),
        # ("apple.com iphone repair cost", L, 'A', None, 'TRASH', '-dot_glue'),         # l0_en_0.3: адрес сайта — тоже точка между буквами
        ("apple.com iphone repair cost", L, 'A', None, 'VALID', ''),                  # l0_en_0.4: домены резать нельзя (Andrew 20.12)
        ("iphone repair iphone-repair.my", L, 'A', None, 'VALID', ''),                # адрес сайта в конце ключа — не обрыв на «my»
        ("iphone repair amazon.co.uk", L, 'A', None, 'VALID', ''),
        ("iphonerepair.pk", L, 'A', None, 'GREY', ''),                                # адрес сайта без сида — как любой ключ без сида
        ("is.it possible to repair an iphone", L, 'A', None, 'TRASH', '-dot_glue'),   # служебное слово + «it» — склейка, не домен Италии
        ("iphone repair shop.nyc", L, 'A', None, 'TRASH', '-dot_glue'),
        ("iphone repair st. paul mn", L, 'A', None, 'VALID', ''),                      # точка после слова с пробелом — правило не трогает
        ("iphone 6.5 inch screen repair", L, 'A', None, 'VALID', ''),                  # число с точкой — не трогает
        ("iphone repair in the u.s.a", L, 'A', None, 'VALID', ''),                     # буквы через точку — сокращение
        ("iphone/ipad repair dublin", L, 'A', None, 'GREY', ''),                # косая черта — не склейка (а сид тут не найден)
        ("iphone repair hiking/running case", L, 'A', None, 'VALID', ''),
        ("ulasan iphone repair medan", L, 'A', None, 'GREY', '-foreign_word'),
        ("phone repair kildare", L, 'A', None, 'GREY', ''),
        ("iphone screen replacement", L, 'A', None, 'GREY', ''),
        ("iphone repair rosemont", D, 'B', None, 'VALID', 'geo'),               # спорный по пре-фильтру — L0 это не учитывает
        ("iphone battery repair", L, 'A', None, 'VALID', ''),
        ("iphone battery repair cost", L, 'A', None, 'VALID', ''),
        ("cheap iphone battery repair", L, 'A', None, 'VALID', ''),
        ("iphone battery repair dublin", D, 'A', None, 'VALID', 'support'),
        ("iphone 11 digitizer repair", D, 'A', None, 'VALID', ''),
        ("iphone won t charge repair", L, 'A', 1.0, 'VALID', 'func'),           # потерянный апостроф
        ("iphone repair motherboard", L, 'A', None, 'VALID', 'word'),
        ("ubreakifix iphone repair", L, 'A', None, 'VALID', 'name'),
    ]),
    ("mobile tyre fitting near me", [
        ("t mobile tyre fitting near me", L, 'A', 0.9998, 'TRASH', '-glue'),
        ("mobile tyre fitters near me", L, 'A', None, 'VALID', ''),
        ("mobile tire fitting dublin", L, 'A', None, 'VALID', 'geo'),
        # ("mobile.tyre fitting near me", L, 'A', None, 'VALID', 'exact_seed'),   # l0_en_0.2
        ("mobile.tyre fitting near me", L, 'A', None, 'TRASH', '-dot_glue'),
        ("mobile tyre repair cavan", L, 'A', None, 'GREY', ''),
        ("3 mobile stores ireland", L, 'A', None, 'GREY', ''),
    ]),
    ("rtx 3060 price", [
        ("rtx 3080 price ireland", L, 'A', None, 'TRASH', '-wrong_model'),
        ("rtx3060 price", L, 'A', None, 'VALID', ''),
        ("rtx 3060 ti price in pakistan", L, 'A', None, 'VALID', ''),
        ("rtx 3060 vs rtx 3060 ti price", L, 'A', None, 'VALID', ''),
        ("3060 ti price", L, 'A', None, 'VALID', ''),                           # число модели есть — приставка rtx не обязательна
        ("how much is rtx 3060", L, 'A', None, 'VALID', ''),                    # l0_en_0.6: уточнитель обязателен, но «how much» — вопрос о цене, он заменяет price
        ("rtx 3060 cost", L, 'A', None, 'GREY', ''),                            # синоним уточнителя узнаёт L2 (по словарю), L0 оставляет спорным
        ("rtx 3060 12gb", L, 'A', None, 'GREY', ''),                            # Andrew 20.12.2026: без цены — мусор; L0 оставляет спорным
        ("is rtx 3060 worth it", L, 'A', None, 'GREY', ''),
        ("rtx 3060 ram size", L, 'A', None, 'GREY', ''),
        ("rtx 3060 prices in ireland", L, 'A', None, 'VALID', 'geo'),           # форма слова price
        ("rtx series price", L, 'A', None, 'GREY', ''),                         # нет самой модели
    ]),
    ("epson et 2850 driver download", [
        ("epson et2850 driver download", L, 'A', None, 'VALID', ''),
        ("epson et-2850 drivers download", L, 'A', None, 'VALID', ''),
        ("et 2850 driver download", L, 'A', None, 'VALID', ''),
        ("epson et 2820 driver download", L, 'A', None, 'TRASH', '-wrong_model'),
        ("epson ecotank 2850 driver download", L, 'A', None, 'VALID', ''),
        ("epson driver download", L, 'A', None, 'GREY', ''),
    ]),
    ("samsung galaxy s21 screen repair", [
        ("samsung s21 screen repair", L, 'A', None, 'VALID', ''),
        ("s21fe screen repair", L, 'A', None, 'VALID', ''),
        ("samsung a21s screen repair", L, 'A', None, 'TRASH', '-wrong_model'),
        ("samsung screen repair ireland", L, 'A', None, 'GREY', ''),
        ("samsung galaxy s21 screen replacement", L, 'A', None, 'GREY', ''),
    ]),
    ("car hire no deposit", [
        ("carers allowance boards", L, 'A', None, 'GREY', ''),                  # carer — не форма слова car
        ("car hire deposit", L, 'A', None, 'GREY', ''),                         # потеряно отрицание
        ("hire a car no deposit", L, 'A', 0.4, 'VALID', 'func'),
        # ("booking.com car hire no deposit", L, 'A', None, 'VALID', ''),         # l0_en_0.2
        # ("booking.com car hire no deposit", L, 'A', None, 'TRASH', '-dot_glue'),  # l0_en_0.3
        ("booking.com car hire no deposit", L, 'A', None, 'VALID', ''),            # l0_en_0.4: адрес сайта не режем
        ("car hire no deposit booking.com", L, 'A', None, 'VALID', ''),
        ("no deposit car hire dublin airport", L, 'A', None, 'VALID', 'geo'),
        ("www carhire ie", L, 'E', None, 'TRASH', '-tech_garbage'),
    ]),
    ("how much does it cost to replace a boiler", [
        ("boiler replacement cost", L, 'A', None, 'VALID', ''),
        ("how much does it cost to replace boiler", L, 'A', None, 'VALID', 'exact_seed'),
        ("how much does it cost to remove a boiler", L, 'A', None, 'GREY', ''),
        ("how much to replace a gas boiler ireland", L, 'A', None, 'VALID', 'geo'),   # без «cost», но «how much» — вопрос о цене
        ("how long does it take to replace a boiler", L, 'A', None, 'GREY', ''),      # вопрос не о цене
    ]),
    ("what is a heat pump", [
        ("why is a heat pump called a heat pump", L, 'A', None, 'VALID', ''),         # сид дважды — настоящий вопрос
        ("i heat pump", D, 'A', 1.0, 'GREY', ''),
        ("heat pump grants ireland", L, 'A', None, 'VALID', 'geo'),
    ]),
    ("solicitors london", [
        ("solicitors london for no", L, 'E', None, 'TRASH', '-fragment'),
        ("o connor solicitors london", L, 'A', 1.0, 'VALID', 'pair'),
        ("o connor solicitors london reviews", L, 'A', 0.0, 'VALID', 'pair'),
        ("michael o connor solicitors london", L, 'A', 0.0, 'VALID', 'pair'),
        ("r & b solicitors london", L, 'E', 0.9866, 'GREY', ''),                # буквы без опоры
        ("lawyer london 24 hours", L, 'A', None, 'GREY', ''),
        ("solicitors dublin", L, 'A', None, 'GREY', ''),                        # место из сида обязательно
        ("roe solicitors dublin", L, 'A', None, 'GREY', ''),
        ("immigration solicitors in london", L, 'A', None, 'VALID', ''),
    ]),
    ("is it worth getting solar panels", [
        # ("is it worth getting solar panels on my.roof", L, 'A', None, 'VALID', ''),   # l0_en_0.2
        ("is it worth getting solar panels on my.roof", L, 'A', None, 'TRASH', '-dot_glue'),
        ("is it worth getting a solar panel", L, 'A', 0.5, 'VALID', ''),        # «a» пишет и сам Google
        ("are solar panels worth it", L, 'A', None, 'GREY', ''),
    ]),
    ("import car from uk", [
        ("importing a car from ireland to uk", L, 'A', None, 'TRASH', '-geo_direction'),   # направление обратное
        ("import car from uk to ireland", L, 'A', None, 'VALID', 'geo'),
        ("import car to ireland from uk", L, 'A', None, 'VALID', 'geo'),
        ("how long does it take to import a car from.uk", L, 'A', None, 'TRASH', '-dot_glue'),   # «from» + uk — склейка, не домен
        ("gov.uk import car from uk", L, 'A', None, 'VALID', ''),                             # адрес сайта не режем
        ("uk car import", L, 'A', None, 'VALID', 'exact_seed'),
        ("import a car from the uk", L, 'A', None, 'VALID', ''),
        ("import car from england to ireland", L, 'A', None, 'GREY', ''),        # «uk» в ключе нет
        ("meat from ireland to uk", L, 'A', None, 'GREY', ''),
    ]),
    ("can you take ibuprofen", [
        ("can i take ibuprofen", L, 'A', 1.0, 'VALID', ''),
        ("can i take ibuprofen with food", L, 'A', 1.0, 'VALID', ''),
        ("how often can i take ibuprofen", L, 'A', 1.0, 'VALID', ''),
        ("can you take i ibuprofen", L, 'A', 1.0, 'TRASH', '-glue'),
        ("can you take ibuprofen on an", L, 'A', None, 'TRASH', '-fragment'),
        ("why shouldn t you take ibuprofen", L, 'A', 1.0, 'VALID', ''),
        ("can you take ibuprofen with gas x", L, 'A', 1.0, 'VALID', 'pair'),
        ("can you take gas x with ibuprofen", L, 'A', 1.0, 'VALID', 'pair'),
        ("can u take ibuprofen with gas x", D, 'A', 1.0, 'GREY', ''),           # «u» без опоры
        ("can you take ibuprofen after gas x", L, 'A', 1.0, 'VALID', 'pair'),
    ]),
]


# 0.7: пометка «двойной ключ» (double_link) — фразы написаны вручную; None — ключ не двойной
DOUBLE = {
    "iphone repair": {"iphone and laptop repair": 'and', "iphone & ipad repair photos": 'and', "iphone sales and repair near me": 'and', "iphone repair or replacement": 'or',
                      "iphone repair vs android repair": 'vs', "iphone repair after water damage": 'after',
                      "iphone repair": None, "iphone and repairs": None, "iphone screen and repair kit": None, "iphone case repair": None, "iphone repair portland or": None,
                      "iphone screen repair without losing data": None, "laptop and tablet repair": None, "iphone screen and battery": None},
    "can you take ibuprofen": {"can you donate blood after taking ibuprofen": 'after', "can you take ibuprofen or aspirin": 'or', "how to take paracetamol and ibuprofen together": 'and',
                               "can you get a tattoo if you take ibuprofen": 'if', "can you take ubrelvy if you have taken ibuprofen": 'if', "can you take tylenol if you've had ibuprofen": 'if',
                               "can you take ibuprofen a few hours after taking naproxen": 'after', "how long after taking mefenamic acid can you take ibuprofen": 'after',
                               "how long after taking ibuprofen can you take naproxen": 'after', "can you take more paracetamol than ibuprofen": 'than', "can you take senna with ibuprofen": 'with',
                               "can you take naproxen with an ibuprofen allergy": None, "can you take naproxen if you have ibuprofen allergy": None, "can you take aspirin if allergic to ibuprofen": None,
                               "what can you take if you can t take ibuprofen": None, "can you take tylenol if you can't take ibuprofen": None, "what can you take if you cannot take ibuprofen or tylenol": None,
                               "what can you take instead of tylenol or ibuprofen": None, "what can you take other than ibuprofen": None, "can you take tylenol if ibuprofen doesn t work": None,
                               "can you take and ibuprofen": None, "can you take with ibuprofen": None, "if you take an ibuprofen": None, "can you take ibuprofen": None},
    "best women's running shoes": {"best women's running and gym shoes": 'and', "best women's hiking and running shoes": 'and', "best shoes for weightlifting and running women": 'and',
                                   "best women's running shoes for flat feet": None, "best insoles for women's running shoes": None},
    "car hire no deposit": {"car and van hire no deposit": 'and', "car hire no deposit and no credit card": 'and', "car hire no deposit": None, "cheap car hire no deposit dublin": None},
    "what is a heat pump": {"what is a heat pump vs gas boiler": 'vs', "what is a heat pump and how does it work": 'and', "pump before or after heat exchanger": None, "what is a heat pump": None},
}


def doubles():
    n, bad = 0, []
    for seed, rows in DOUBLE.items():
        f = l0.L0FilterEN(seed, geo=GEO, keys_for_forms=list(rows), qualifiers=QUAL)
        f.prepare(list(rows))
        for k, want in rows.items():
            n += 1
            got = f.double_link(k)
            if got != want:
                bad.append(f"  двойной ключ, сид «{seed}»: «{k}» → {got}; ждали {want}")
    r = l0.apply_l0_filter_en({'keywords': ["iphone and laptop repair", "iphone case repair", "iphone repair and"]}, "iphone repair", geo=GEO, qualifiers=QUAL)
    n += 1
    if [t.get('double') for t in r['_l0_trace']] != ['and', None, None]:
        bad.append(f"  пометка в записях L0: {[t.get('double') for t in r['_l0_trace']]}")
    return n, bad


def main() -> int:
    total, bad = 0, []
    for seed, rows in CASES:
        n, b = case(seed, rows)
        total += n
        bad += b
    n, b = doubles()                                        # 0.7
    total += n
    bad += b
    print(f"L0 EN {l0.L0_EN_BUILD}: случаев {total}, не сошлось {len(bad)}")
    for b in bad:
        print(b)
    return 1 if bad else 0


if __name__ == '__main__':
    raise SystemExit(main())
