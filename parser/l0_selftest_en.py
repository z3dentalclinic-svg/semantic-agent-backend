"""
l0_selftest_en.py — самопроверка английского L0 на известных случаях (без файлов прогонов и без сети).

  python -m parser.l0_selftest_en

Каждый случай: сид, набор ключей со сведениями пре-фильтра и ожидаемый вердикт (и сигнал, если важен).
Ключи здесь — учебные примеры из разбора 14.12.2026, настоящих прогонов в файле нет.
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


def case(seed, rows):
    """rows: (ключ, полоса, класс, доля «нашей буквы» или None, ожидаемый вердикт, ожидаемый сигнал или '')."""
    ev = {}
    for k, band, mech, lone, _lab, _sig in rows:
        e = {'band': band, 'mech': mech}
        if lone is not None:
            e['lone'] = lone
        ev[k] = e
    f = l0.L0FilterEN(seed, geo=GEO, keys_for_forms=list(ev))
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
        ("how to prepare.my iphone for.repair", L, 'A', None, 'TRASH', '-glued'),
        ("iphone/ipad repair dublin", L, 'A', None, 'GREY', ''),                # косая черта — не склейка (а сид тут не найден)
        ("iphone repair hiking/running case", L, 'A', None, 'VALID', ''),
        ("ulasan iphone repair medan", L, 'A', None, 'GREY', '-foreign_word'),
        ("phone repair kildare", L, 'A', None, 'GREY', ''),
        ("iphone screen replacement", L, 'A', None, 'GREY', ''),
        ("iphone repair rosemont", D, 'B', None, 'GREY', '-tail_built'),             # понятный хвост, но достроен Google
        ("iphone battery repair", L, 'A', None, 'VALID', ''),
        ("iphone battery repair cost", L, 'A', None, 'VALID', ''),
        ("cheap iphone battery repair", L, 'A', None, 'VALID', ''),
        ("iphone battery repair dublin", D, 'A', None, 'VALID', 'support'),     # спорный, но слово с опорой
        ("iphone 11 digitizer repair", D, 'A', None, 'GREY', ''),               # спорный, слово без опоры
        ("iphone won t charge repair", L, 'A', 1.0, 'VALID', 'func'),           # потерянный апостроф
        ("iphone repair motherboard", L, 'A', None, 'VALID', 'word'),
        ("ubreakifix iphone repair", L, 'A', None, 'VALID', 'name'),
    ]),
    ("mobile tyre fitting near me", [
        ("t mobile tyre fitting near me", L, 'A', 0.9998, 'TRASH', '-glue'),
        ("mobile tyre fitters near me", L, 'A', None, 'VALID', ''),
        ("mobile tire fitting dublin", L, 'A', None, 'VALID', 'geo'),
        ("mobile.tyre fitting near me", L, 'A', None, 'TRASH', '-glued'),
        ("mobile tyre repair cavan", L, 'A', None, 'GREY', ''),
        ("3 mobile stores ireland", L, 'A', None, 'GREY', ''),
    ]),
    ("rtx 3060 price", [
        ("rtx 3080 price ireland", L, 'A', None, 'TRASH', '-wrong_model'),
        ("rtx3060 price", L, 'A', None, 'VALID', ''),
        ("rtx 3060 ti price in pakistan", L, 'A', None, 'VALID', ''),
        ("rtx 3060 vs rtx 3060 ti price", L, 'A', None, 'VALID', ''),
        ("3060 ti price", L, 'A', None, 'VALID', ''),                           # число модели есть — приставка rtx не обязательна
        ("how much is rtx 3060", L, 'A', None, 'GREY', ''),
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
        ("booking.com car hire no deposit", L, 'A', None, 'VALID', ''),
        ("no deposit car hire dublin airport", L, 'A', None, 'VALID', 'geo'),
        ("www carhire ie", L, 'E', None, 'TRASH', '-tech_garbage'),
    ]),
    ("how much does it cost to replace a boiler", [
        ("boiler replacement cost", L, 'A', None, 'VALID', ''),
        ("how much does it cost to replace boiler", L, 'A', None, 'VALID', 'exact_seed'),
        ("how much does it cost to remove a boiler", L, 'A', None, 'GREY', ''),
    ]),
    ("what is a heat pump", [
        ("what is a heat pump or heat pump", D, 'B', None, 'GREY', '-tail_built'),   # спорный, достроен Google
        ("why is a heat pump called a heat pump", L, 'A', None, 'VALID', ''),         # сид дважды — настоящий вопрос
        ("i heat pump", D, 'A', 1.0, 'GREY', ''),
        ("heat pump grants ireland", L, 'A', None, 'VALID', 'geo'),
    ]),
    ("solicitors london", [
        ("solicitors for no", L, 'E', None, 'TRASH', '-fragment'),
        ("o connor solicitors cork", L, 'A', 1.0, 'VALID', 'pair'),
        ("o connor solicitors reviews", L, 'A', 0.0, 'VALID', 'pair'),
        ("michael o connor solicitors", L, 'A', 0.0, 'VALID', 'pair'),
        ("r & b solicitors", L, 'E', 0.9866, 'GREY', ''),
        ("lawyer london 24 hours", L, 'A', None, 'GREY', ''),
        ("solicitors dublin", L, 'A', None, 'VALID', 'geo'),                    # гео сида не обязательно
    ]),
    ("is it worth getting solar panels", [
        ("is it worth getting solar panels on my.roof", L, 'A', None, 'TRASH', '-glued'),
        ("is it worth getting a solar panel", L, 'A', 1.0, 'VALID', ''),        # Google сам поменял panels → panel
        ("are solar panels worth it", L, 'A', None, 'GREY', ''),
    ]),
    ("can you take ibuprofen", [
        ("can i take ibuprofen", L, 'A', 1.0, 'VALID', ''),
        ("can you take i ibuprofen", L, 'A', 1.0, 'TRASH', '-glue'),
        ("can you take ibuprofen on an", L, 'A', None, 'TRASH', '-fragment'),
        ("why shouldn t you take ibuprofen", L, 'A', 1.0, 'VALID', ''),
        ("can you take ibuprofen with gas x", L, 'A', 1.0, 'VALID', 'pair'),
        ("can you take gas x with ibuprofen", L, 'A', 1.0, 'VALID', 'pair'),
        ("can u take ibuprofen with gas x", D, 'A', 1.0, 'GREY', ''),           # «u» без опоры
        ("can you take ibuprofen after gas x", L, 'A', 1.0, 'VALID', 'pair'),
    ]),
]


def main() -> int:
    total, bad = 0, []
    for seed, rows in CASES:
        n, b = case(seed, rows)
        total += n
        bad += b
    print(f"L0 EN {l0.L0_EN_BUILD}: случаев {total}, не сошлось {len(bad)}")
    for b in bad:
        print(b)
    return 1 if bad else 0


if __name__ == '__main__':
    raise SystemExit(main())
