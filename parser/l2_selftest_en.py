"""
l2_selftest_en.py — самопроверка английского L2 на известных случаях (без файлов прогонов, без сети и без модели).

  python -m parser.l2_selftest_en

Проверяется: решение по спорным ключам (подъём в VALID по частоте слов хвоста в принятых ключах и условия,
при которых ключ не поднимается); вид результата основной функции. Ключи — учебные примеры по образцу разметки
Andrew 20.12.2026, настоящих прогонов в файле нет. Принятые ключи сбора строятся здесь же: слово, которое должно
считаться частым, стоит в хвосте пяти принятых ключей (порог русского L2: log2(df + 1) ≥ 2,5).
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
_load('l1_5_filter_en', os.path.join('filters', 'l1_5_filter_en.py'))
l2 = _load('l2_filter_en', os.path.join('filters', 'l2_filter_en.py'))

NAMES = {'atlanta': 463878, 'cork': 224004, 'dublin': 1024027, 'ireland': 5000000, 'london': 8961989, 'rome': 2318895,
         'uk': 3000000}
CITIES = ['atlanta', 'cork', 'dublin', 'rome', 'ireland']
GEO = l0.GeoNames(NAMES, codes={'ie', 'uk'})
QUAL = {'buy', 'price', 'cost', 'reviews', 'review', 'comparison', 'specs', 'alternatives', 'forum', 'problems'}   # как в метках парсера fin_*
V, G = 'VALID', 'GREY'


def batch(seed, frequent, rare=()):
    """Принятые ключи сбора: каждое слово из frequent — в хвосте пяти ключей, из rare — в хвосте двух."""
    out = [seed]
    for w in frequent:
        out += [f"{seed} {w} {c}" for c in CITIES]
    for w in rare:
        out += [f"{seed} {w} {c}" for c in CITIES[:2]]
    return out


CLOSE = lambda v, w: {'action': 'close', 'action_closest': (v, w)}   # запись L1.5: близкое к действию слово

# (сид, частые слова, редкие слова, [(ключ, сведения L1.5, ждём, начало причины)])
CASES = [
    ('iphone repair', ['fix', 'port', 'screen', 'battery', 'replacement'], ['refurbished', 'ringer'], [
        ('fix iphone port', None, V, 'PMI'),                                   # синоним действия по словарю, слова хвоста частые
        ('fix iphone', None, V, 'PMI'),
        ('iphone screen replacement dublin', CLOSE(0.704, 'replacement'), V, 'PMI'),   # близкое слово нашёл L1.5, и оно частое
        ('iphone screen replacement dublin', None, G, 'нет действия сида'),      # без записи L1.5 близкое слово не доказано
        ('refurbished iphone dublin', CLOSE(0.702, 'refurbished'), G, 'слово вместо действия сида редкое'),
        ('fix iphone ringer', None, G, 'PMI'),                                 # редкое слово хвоста
        ('fix iphone 14 dublin', None, V, 'PMI'),                              # число и место хвост не портят
        ('apple repair cork', None, G, 'предмет сида'),                        # предмет заменён — L2 не поднимает
        ('iphone repair type c', None, G, 'сид найден'),                       # спорный из-за буквы — L2 не разбирает
        ('fix iphone bildschirm', None, G, 'слово другого языка'),
        ('fix iphone screen for', None, G, 'обрыв'),
    ]),
    ('car hire no deposit', ['cheap', 'airport', 'rental', 'seater'], ['excess'], [
        ('car rental no deposit atlanta', None, V, 'PMI'),
        ('car hire dublin', None, V, 'якоря сида названы'),                    # в хвосте только место
        ('cheap car hire cork', None, V, 'PMI'),
        ('7 seater car hire ireland', None, V, 'PMI'),
        ('car hire deposit dublin', None, G, 'нет отрицания сида'),            # «deposit» без «no» — смысл обратный
        ('car hire without deposit dublin', None, V, 'якоря сида названы'),    # without — тоже отрицание
        ('car hire excess insurance', None, G, 'PMI'),
        ('van hire no deposit', None, G, 'предмет сида'),
    ]),
    ('solicitors london', ['immigration', 'family'], [], [
        ('immigration solicitors', None, G, 'нет места сида'),                 # место из сида обязательно
        ('solicitors near me', None, G, 'нет места сида'),
        ('immigration lawyers london', None, G, 'предмет сида'),
    ]),
    ("best women's running shoes", ['wide', 'nike', 'trail'], ['casual'], [
        ("women's running shoes wide", None, V, 'PMI'),                        # нет «best»
        ('nike running shoes', None, V, 'PMI'),                                # нет «best women's»
        ("women's running shoes 6.5", None, V, 'якоря сида названы'),
        ("best women's shoes wide", None, G, 'предмет сида'),                  # предмет назван не целиком (нет running)
        ("best women's running shorts", None, G, 'предмет сида'),
        ('shoes for running wide', None, G, 'предмет сида'),                   # 0.2: предмет разорван
        ('runners or shoes', None, G, 'предмет сида'),
        ('black shoes not runners', None, G, 'предмет сида'),
        ('wide running shoes nike', None, V, 'PMI'),
        ("women's running shoes casual", None, G, 'PMI'),
    ]),
    ('samsung galaxy s21 screen repair', ['ultra', 'phone'], [], [
        ('s21 ultra repair', None, V, 'PMI'),                                  # модель и действие на месте
        ('galaxy s21 repair', None, V, 'якоря сида названы'),
        ('galaxy s21 ultra screen', None, G, 'нет действия сида'),
    ]),
    ('can you take ibuprofen', ['paracetamol', 'headache'], ['cat'], [
        ('can ibuprofen be taken with paracetamol', None, V, 'PMI'),           # слово вопроса есть (taken — форма take)
        ('ibuprofen taken for headache', None, V, 'PMI'),
        ('ibuprofen taken 400mg', None, V, 'якоря сида названы'),
        ('ibuprofen and paracetamol', None, G, 'нет слова вопроса сида'),      # 0.3: тема та же, вопрос другой
        ('ibuprofen 400mg', None, G, 'нет слова вопроса сида'),
        ('ibuprofen taken by cats', None, G, 'PMI'),
    ]),
    ('rtx 3060 price', ['ti', 'msi', 'laptop'], ['white'], [                  # l2_en_0.4: уточнитель сида обязателен
        ('how much is rtx 3060', None, G, 'сид найден'),                      # «how much» — вопрос о цене: сид найден уже в L0
        ('rtx 3060 cost dublin', None, V, 'якоря сида названы'),              # cost — синоним price по словарю
        ('rtx 3060 laptop cost', None, V, 'PMI'),
        ('rtx 3060 12gb', None, G, 'нет уточнителя сида'),                    # Andrew 20.12.2026: без цены — мусор
        ('is rtx 3060 worth it', None, G, 'нет уточнителя сида'),
        ('rtx 3060 ram size', None, G, 'нет уточнителя сида'),
        ('rtx 3060 laptop', None, G, 'нет уточнителя сида'),                  # частое слово хвоста уточнитель не заменяет
        ('rtx 3060 white cost', None, G, 'PMI'),
    ]),
    ('how much does it cost to replace a boiler', ['gas', 'oil'], [], [
        ('how much to replace a gas boiler dublin', None, G, 'сид найден'),   # нет «cost», но вопрос о цене: сид найден уже в L0
        ('how long does it take to replace a boiler', None, G, 'нет уточнителя сида'),
        ('gas boiler replacement price', None, V, 'PMI'),
        ('boiler replacement price', None, V, 'якоря сида названы'),          # price — синоним cost
    ]),
    ('is it worth getting solar panels', ['battery', 'ireland'], [], [
        ('are solar panels worth it', None, V, 'якоря сида названы'),          # одно из слов вопроса (worth) на месте
        ('getting solar panels with battery', None, V, 'PMI'),
        ('solar panels battery', None, G, 'нет слова вопроса сида'),
    ]),
]


def main() -> int:
    bad, n = [], 0
    for seed, freq, rare, rows in CASES:
        valid = batch(seed, freq, rare)
        keys = valid + [k for k, _, _, _ in rows]
        f = l0.L0FilterEN(seed, geo=GEO, keys_for_forms=keys, qualifiers=QUAL)
        f.prepare(keys)
        for k, d15, lab, why in rows:
            flt = l2.L2FilterEN(f, valid, {k: d15} if d15 else {})
            r = flt.classify(k)
            n += 1
            if r['label'] != lab or not r['reason'].startswith(why):
                bad.append(f"  сид «{seed}»: «{k}» → {r['label']} ({r['reason']}); ждали {lab} «{why}…»")
    # частота считается только по принятым ключам: спорные сами себя не поднимают
    valid = batch('iphone repair', ['fix'])
    grey = [f"fix iphone ringer {c}" for c in CITIES] + ['fix iphone ringer']
    out = l2.apply_l2_filter_en({'keywords': list(valid), 'keywords_grey': list(grey)}, 'iphone repair', geo=GEO, qualifiers=QUAL)
    n += 1
    if out['l2_stats']['l2_valid'] != 0 or len(out['keywords_grey']) != len(grey):
        bad.append(f"  спорные подняли сами себя: {out['l2_stats']}")
    # основная функция: вид результата, как у русского apply_l2_filter; строки и словари, повторы, записи L1.5
    valid = batch('iphone repair', ['fix', 'port', 'replacement'])
    res = {'keywords': list(valid),
           'keywords_grey': ['fix iphone port', {'query': 'iphone port replacement', 'src': 'x'}, 'apple repair cork', 'fix iphone ringer'],
           '_l1_5_diag': [{'keyword': 'iphone port replacement', 'diag': CLOSE(0.704, 'replacement')}]}
    out = l2.apply_l2_filter_en(res, 'iphone repair', geo=GEO, qualifiers=QUAL)
    st = out['l2_stats']
    n += 1
    up = out['keywords'][len(valid):]
    if up[:1] != ['fix iphone port'] or len(up) != 2 or not isinstance(up[1], dict) or up[1].get('src') != 'x' \
            or up[1]['l2']['label'] != 'VALID' or out['keywords_grey'] != ['apple repair cork', 'fix iphone ringer'] \
            or (st['input_grey'], st['l2_valid'], st['l2_grey'], st['l2_trash'], st['reduction_pct']) != (4, 2, 2, 0, 50.0) \
            or st['l0_valid_for_knn'] != len(valid) or out['keywords_grey_count'] != 2 \
            or [t['label'] for t in out['l2_trace']] != [V, V, G, G] or out['l2_trace'][0]['decided_by'] != 'l2_en' \
            or out['l2_config']['pmi_valid_threshold'] != 2.5 or out['l2_config']['build'] != l2.L2_EN_BUILD:
        bad.append(f"  основная функция: {up} | {out['keywords_grey']} | {st} | {[t['label'] for t in out['l2_trace']]}")
    # l2_en_0.5: ключ с пометкой L1.5 «уточнения сида нет и близкого условия нет» (far) — поднять по частым словам хвоста или в мусор
    seedm = 'mobile tyre fitting near me'
    validm = batch(seedm, ['emergency', 'price'], ['kwik'])
    FAR = lambda w, v=0.2: {'condition': [('mobile', v, w)], 'condition_zone': 'far'}
    greym = ['emergency tyre fitting near me', 'tyre fitting dublin', 'kwik tyre fitting near me', 'tyre fitting price cork',
             'tyre fitting cork', 'kwik tyre fitting cork', 'emergency tyre fitting cork']
    d15m = [{'keyword': 'emergency tyre fitting near me', 'diag': FAR('emergency', 0.171)},
            {'keyword': 'tyre fitting dublin', 'diag': FAR('dublin')},
            {'keyword': 'kwik tyre fitting near me', 'diag': FAR('kwik')},
            {'keyword': 'tyre fitting price cork', 'diag': FAR('price')},
            {'keyword': 'emergency tyre fitting cork', 'diag': {'condition': [('mobile', 0.5, 'emergency')], 'condition_zone': 'near'}}]
    mk = lambda diag: {'keywords': list(validm), 'keywords_grey': list(greym), '_l1_5_diag': [dict(d) for d in diag]}
    outm = l2.apply_l2_filter_en(mk(d15m), seedm, geo=GEO, qualifiers=QUAL)
    stm = outm['l2_stats']
    tr = {t['keyword']: t for t in outm['l2_trace']}
    n += 1
    want = {'emergency tyre fitting near me': (V, 'kept_frequent'),      # частое слово хвоста — идёт дальше (Andrew: «разве не релевантен?»)
            'tyre fitting price cork': (V, 'kept_frequent'),
            'tyre fitting dublin': ('TRASH', 'cut_places_only'),         # в хвосте только место — условию взяться неоткуда
            'kwik tyre fitting near me': ('TRASH', 'cut_not_raised'),    # редкое слово хвоста — как резал L1.5 0.6
            'tyre fitting cork': (V, None),                              # без пометки — как в 0.4: в хвосте только место, поднят
            'kwik tyre fitting cork': (G, None),                         # без пометки — как в 0.4: редкое слово, спорный
            'emergency tyre fitting cork': (V, None)}                    # пометка «середина» — L2 не режет и не трогает
    got = {k: (tr[k]['label'], tr[k].get('condition')) for k in greym}
    if got != want or (stm['l2_valid'], stm['l2_trash'], stm['l2_grey'], stm['cond_far'], stm['cond_far_kept'], stm['cond_far_cut']) != (4, 2, 1, 4, 2, 2) \
            or outm['keywords_grey'] != ['kwik tyre fitting cork'] or any(k in outm['keywords'] for k in ('tyre fitting dublin', 'kwik tyre fitting near me')) \
            or not tr['tyre fitting dublin']['decision'].startswith('нет уточнения сида «mobile» и близкого к нему условия; в хвосте только места') \
            or not tr['kwik tyre fitting near me']['decision'].startswith('нет уточнения сида «mobile» и близкого к нему условия; PMI'):
        bad.append(f"  ключи без уточнения сида: {got} | {stm} | {outm['keywords_grey']} | {tr['tyre fitting dublin']['decision']} | {tr['kwik tyre fitting near me']['decision']}")
    # без записей L1.5 (уточнений в справке нет) — как 0.4: в мусор L2 не отправляет
    outn = l2.apply_l2_filter_en(mk([]), seedm, geo=GEO, qualifiers=QUAL)
    n += 1
    if outn['l2_stats']['l2_trash'] != 0 or outn['l2_stats']['cond_far'] != 0 or sorted(outn['keywords_grey']) != ['kwik tyre fitting cork', 'kwik tyre fitting near me'] \
            or any(t['label'] == 'TRASH' for t in outn['l2_trace']):
        bad.append(f"  без пометок L1.5 решение изменилось: {outn['l2_stats']} {outn['keywords_grey']}")
    # откат к 0.4 (COND_FAR_CUT = False): пометка не учитывается
    l2.COND_FAR_CUT = False
    try:
        outo = l2.apply_l2_filter_en(mk(d15m), seedm, geo=GEO, qualifiers=QUAL)
    finally:
        l2.COND_FAR_CUT = True
    n += 1
    if outo['l2_stats']['l2_trash'] != 0 or [t['label'] for t in outo['l2_trace']] != [t['label'] for t in outn['l2_trace']] or outo['keywords_grey'] != outn['keywords_grey']:
        bad.append(f"  откат к 0.4: {outo['l2_stats']} {outo['keywords_grey']}")
    # спорных нет — результат не меняется; пустые ключи остаются на месте
    out2 = l2.apply_l2_filter_en({'keywords': ['iphone repair'], 'keywords_grey': []}, 'iphone repair', geo=GEO, qualifiers=QUAL)
    out3 = l2.apply_l2_filter_en({'keywords': ['iphone repair'], 'keywords_grey': ['']}, 'iphone repair', geo=GEO, qualifiers=QUAL)
    n += 1
    if out2['keywords'] != ['iphone repair'] or out2['l2_stats']['input_grey'] != 0 or out3['keywords_grey'] != ['']:
        bad.append(f"  пустой вход: {out2} {out3}")
    print(f"L2 EN {l2.L2_EN_BUILD}: случаев {n}, не сошлось {len(bad)}")
    for b in bad:
        print(b)
    return 1 if bad else 0


if __name__ == '__main__':
    raise SystemExit(main())
