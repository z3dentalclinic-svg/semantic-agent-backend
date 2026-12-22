"""
l15_selftest_en.py — самопроверка английского L1.5 на известных случаях (без файлов прогонов, без сети и без модели).

  python -m parser.l15_selftest_en

Проверяется: разбор сида на предмет и действие; решение по ключам «сид не найден»; вид результата основной функции.
Ключи — учебные примеры из разметки Andrew 20.12.2026 (260 ключей и проверка 100 срезанных), настоящих прогонов
в файле нет. Близости слов взяты из замера моделью сервиса (MiniLM) 20.12.2026; для пар, которых в таблице нет,
близость считается неизвестной — как если бы слова были далеки.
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
l15 = _load('l1_5_filter_en', os.path.join('filters', 'l1_5_filter_en.py'))

NAMES = {'atlanta': 463878,
 'carlow': 24272,
 'cork': 224004,
 'croydon': 173314,
 'dublin': 1024027,
 'ireland': 5000000,
 'london': 8961989,
 'mullingar': 20928,
 'rome': 2318895,
 'uk': 3000000,
 'waterford': 53504}
GEO = l0.GeoNames(NAMES, codes={'ie', 'uk'})
GEO.countries = {'atlanta': {'US': 463878},
 'carlow': {'IE': 24272},
 'cork': {'IE': 224004},
 'croydon': {'GB': 173314},
 'dublin': {'IE': 1024027, 'US': 49000},
 'ireland': {'IE': 5000000},
 'london': {'GB': 8961989},
 'mullingar': {'IE': 20928},
 'rome': {'IT': 2318895},
 'uk': {'GB': 3000000},
 'waterford': {'IE': 53504}}   # {место: {страна: население}}
QUAL = {'buy', 'price', 'cost', 'reviews', 'review', 'comparison', 'specs', 'alternatives', 'forum', 'problems'}   # как в метках парсера fin_*
G, T = 'GREY', 'TRASH'

# близость (слово или пара слов ключа, слово сида) по MiniLM — замер на сервере 20.12.2026
SIM = {
    ('advil', 'ibuprofen'): 0.415, ('apple', 'iphone'): 0.664, ('apple screen', 'iphone'): 0.654, ('best', 'iphone'): 0.250,
    ('best buy', 'iphone'): 0.140, ('bettystown', 'iphone'): 0.112, ('burnt', 'boiler'): 0.508, ('burnt valve', 'boiler'): 0.566,
    ('buy', 'iphone'): 0.201, ('cardiac', 'pump'): 0.372, ('carlow', 'car'): 0.281, ('client', 'solicitors'): 0.383, ('driving', 'import'): 0.286,
    ('dublin', 'fitting'): 0.415, ('dublin', 'hire'): 0.279, ('dublin phone', 'hire'): 0.180, ('duty', 'car'): 0.278,
    ('expired', 'ibuprofen'): 0.081, ('firms', 'solicitors'): 0.531, ('firms private', 'solicitors'): 0.410, ('flight', 'solicitors'): 0.141,
    ('flight snn', 'solicitors'): 0.079, ('garage', 'fitting'): 0.316, ('garage mullingar', 'fitting'): 0.265, ('grt', 'car'): 0.514,
    ('hour', 'fitting'): 0.444, ('hour puncture', 'fitting'): 0.364, ('ireland', 'car'): 0.229, ('ireland', 'repair'): 0.222,
    ('ireland', 'running shoes'): 0.069, ('ireland', 'shoes'): 0.135, ('irish', 'import'): 0.275, ('lady', 'running shoes'): 0.089,
    ('lady', 'shoes'): 0.196, ('law', 'solicitors'): 0.567, ('law firms', 'solicitors'): 0.728, ('mic', 'repair'): 0.430,
    ('mullingar', 'fitting'): 0.460, ('number', 'hire'): 0.402, ('paying', 'car'): 0.325, ('paying duty', 'car'): 0.199, ('phone', 'hire'): 0.262,
    ('phone', 'iphone'): 0.573, ('phone number', 'hire'): 0.311, ('private', 'solicitors'): 0.358, ('private client', 'solicitors'): 0.345,
    ('puncture', 'fitting'): 0.602, ('puncture repair', 'fitting'): 0.316, ('repair', 'fitting'): 0.471, ('repair dublin', 'fitting'): 0.318,
    ('replacement', 'repair'): 0.704, ('sale', 'repair'): 0.325, ('sales', 'hire'): 0.360, ('sales dublin', 'hire'): 0.253,
    ('screen', 'iphone'): 0.343, ('service', 'fitting'): 0.398, ('shaver', 'running shoes'): 0.066, ('shaver', 'shoes'): 0.216,
    ('shaver ireland', 'running shoes'): 0.025, ('shaver ireland', 'shoes'): 0.159, ('snn', 'solicitors'): 0.255, ('support', 'repair'): 0.348,
    ('theory', 'pump'): 0.278, ('valve', 'boiler'): 0.390, ('video', 'repair'): 0.252, ('waterford', 'iphone'): 0.124,
}


def sim(a, b):
    return SIM.get((a, b))


# ── l15_en_0.6: уточнение сида из справки. Близость (кусок ключа, уточнение) — замер на сервере 22.12.2026 ──
SIM.update({
    ('no credit', 'no deposit'): 0.706, ('no credit card', 'no deposit'): 0.637, ('credit card', 'no deposit'): 0.380,
    ('without a credit', 'no deposit'): 0.646, ('with debit card', 'no deposit'): 0.454, ('debit card', 'no deposit'): 0.434,
    ('cheap', 'no deposit'): 0.494, ('kildare', 'no deposit'): 0.276, ('7 seater', 'no deposit'): 0.171, ('rental', 'no deposit'): 0.423,
    ('ladies', "women's"): 0.787, ('for men', "women's"): 0.564, ("men's", "women's"): 0.669, ('nike', "women's"): 0.382,
    ('athletic', 'running'): 0.549, ('walking', 'running'): 0.504, ('jogging', 'running'): 0.838,
    ('van', 'mobile'): 0.418, ('galway', 'mobile'): 0.276, ('emergency', 'mobile'): 0.171,
})
# сид → уточнения из справки о сиде → (ключ, ожидаемый вердикт, ожидаемый сигнал или '', ожидаемая зона или None)
COND_CASES = [
    ('car hire no deposit', ['no deposit'], [
        ('car hire no credit card dublin', G, '', 'same'),              # то же условие другими словами (Andrew 22.12.2026: валид)
        ('can you hire a car without a credit card', G, '', 'same'),
        ('car hire with debit card dublin', G, '', 'near'),             # середина — как раньше, спорный
        ('cheap car hire kildare', G, '', 'near'),
        ('7 seater car hire kildare', G, '', 'far'),                    # условия нет — с 0.7 пометка far, решает L2 (до 0.7: мусор сразу)
        ('car hire dublin', G, '', 'far'),
        ('car rental kildare', G, '', 'far'),                           # rental — синоним hire, а не условие (0,423 < 0,43)
        ('car hire without deposit dublin', G, '', None),               # слово-уточнение на месте — правило не при чём
        ('car rental no deposit atlanta', G, '', None),
        ('n2 car sales dublin phone number', T, '-no_action', 'far'),   # мусор и без правила уточнения: нет действия (в 0.6 первым срабатывало правило уточнения)
    ]),
    ('mobile tyre fitting near me', ['mobile'], [
        ('tyre fitting galway', G, '', 'far'),
        ('emergency tyre fitting near me', G, '', 'far'),             # Andrew 22.12.2026: «разве не релевантен?» — L1.5 не режет, решает L2
        ('van tyre fitting near me', G, '', 'far'),                     # 0,418 < 0,43
        ('mobile tyre repair near me', G, '', None),                    # ценные ключи по шинам: уточнение на месте
        ('mobile tyres galway', G, '', None),
    ]),
    ("best women's running shoes", ['women s', 'running'], [
        ('best ladies running shoes', G, '', 'same'),
        ('best running shoes for men ireland', G, '', 'near'),          # противоположное — в спорные, решит модель
        ('best running shoes nike', G, '', 'far'),
        ("best women's walking shoes", G, '', 'near'),                  # нет «running»: walking 0,504 — середина
        ("best women's jogging shoes", G, '', 'same'),
        ("best women's shoes ireland", G, '', 'far'),                   # нет «running» и ничего близкого
    ]),
    ('rtx 3060 price', ['price'], [                                     # уточнитель из меток парсера — работает прежнее правило 0.4
        ('rtx 3060 12gb', T, '-no_qualifier', None),
        ('rtx 3060 cost', G, '', None),
    ]),
    ('import car from uk', ['from'], [                                  # служебное слово уточнением не считается
        ('import car uk to ireland', G, '', None),
    ]),
    ('is it worth getting solar panels', ['worth'], [                   # сид-вопрос: правило не работает
        ('getting solar panels cost', G, '', None),
    ]),
    ('iphone repair', ['emergency'], [                                  # слово не из сида уточнением не считается
        ('fix iphone port', G, '', None),
    ]),
]


# сид → (действие, предмет, определение предмета, определение обязательно, сид-вопрос)
STRUCT = [
    ("best women's running shoes", None, 'shoes', ['running'], False, False),
    ("can you take ibuprofen", 'take', 'ibuprofen', [], False, True),
    ("car hire no deposit", 'hire', 'car', [], False, False),
    ("epson et 2850 driver download", 'download', 'driver', [], False, False),
    ("how much does it cost to replace a boiler", 'replace', 'boiler', [], False, True),
    ("import car from uk", 'import', 'car', [], False, False),
    ("iphone repair", 'repair', 'iphone', [], False, False),
    ("is it worth getting solar panels", 'getting', 'panels', ['solar'], True, True),
    ("mobile tyre fitting near me", 'fitting', 'tyre', [], False, False),
    ("rtx 3060 price", None, None, [], False, False),
    ("samsung galaxy s21 screen repair", 'repair', 'screen', [], False, False),
    ("solicitors london", None, 'solicitors', [], False, False),
    ("what is a heat pump", None, 'pump', ['heat'], True, True),
]

# сид → (ключ, ожидаемый вердикт, ожидаемый сигнал или '')
CASES = [
    ('iphone repair', [
        ('fix iphone port', G, ''),
        ('iphone 11 mic 2 replacement', G, ''),
        ('apple screen repair best buy', G, ''),
        ('phone repair bettystown', T, '-no_object'),                                       # phone — не iphone (разметка Andrew)
        ('does iphone support 4k video', T, '-no_action'),
        ('iphone 8 army case', T, '-no_action'),                                            # сид из двух слов: правило «остальной сид на месте» не действует
        ('ps5 repair waterford', T, '-no_object'),
    ]),
    ('car hire no deposit', [
        ('car rental no deposit atlanta', G, ''),                                           # rental — синоним hire по словарю
        ('car hire short term', G, ''),
        ('n2 car sales dublin phone number', T, '-no_action'),
        # ('car finance ireland no deposit', G, ''),                                        # l15_en_0.3: остальной сид на месте — оставался спорным
        # ('car finance ireland no deposit', T, '-other_head'),                             # l15_en_0.4 (Andrew 20.12.2026: мусор, сразу отбрасывать): после car стоит finance
        # ('no deposit car insurance ireland', T, '-other_head'),
        ('car finance ireland no deposit', G, ''),                                          # l15_en_0.5: правило выключено (оно резало и шины) — мусор остаётся спорным
        ('no deposit car insurance ireland', G, ''),
        ('cars no deposit', G, ''),                                                         # после предмета нет другого слова — спорный
        ('buy car with no deposit', G, ''),
        ('grt hire carlow', T, '-no_object'),
        ('4x4 hire ireland', T, '-no_object'),                                              # спорный по разметке Andrew 20.12 — оставлен в мусоре: слова car нет
    ]),
    ('mobile tyre fitting near me', [
        ('tyre garage mullingar', T, '-no_action'),
        # ('mobile tyre repair near me', T, '-no_action'),                                  # до l15_en_0.2: repair — не fitting (проверка 100 ключей, Andrew: мусор)
        # ('mobile tyre repair near me', G, ''),                                            # l15_en_0.3: остальной сид (mobile, tyre) на месте — не режем
        # ('mobile tyre repair near me', T, '-other_head'),                                 # l15_en_0.4: после предмета другая услуга (Andrew, проверка 100 ключей: мусор)
        # ('mobile tyre service near me', T, '-other_head'),
        ('mobile tyre repair near me', G, ''),                                              # l15_en_0.5 (Andrew 20.12.2026, 21:02): очень ценные ключи, в мусор нельзя
        ('mobile tyre service near me', G, ''),
        ('mobile tyre replacement dublin', G, ''),
        ('mobile tire installation near me', G, ''),
        ('mobile tyres dublin', G, ''),                                                     # l15_en_0.3: действие опущено, после предмета место — спорный
        ('dwyers mobile tyres', G, ''),
        ('mobile tyres near me', G, ''),
        ('mobile tyre fitters dublin', G, ''),                                              # fitters — слово того же корня, что fitting
        ('mobile tyres prices', G, ''),                                                     # prices — уточнитель, а не другой предмет
        ('foley tyres', T, '-no_action'),                                                   # только название фирмы (Andrew: скорее мусор)
        ('tyre repair dublin', T, '-no_action'),                                            # нет «mobile» — остального сида нет
        ('j & v tyres and service and 24 hour puncture repair dublin', G, ''),
    ]),
    ('import car from uk', [
        ('import car to ireland calculator', G, ''),                                        # у сида с направлением (from uk) место не проверяется
        ('driving in uk with irish car', T, '-no_action'),
        ('bringing a car from uk to ireland', G, ''),                                       # l15_en_0.3 (Andrew 20.12.2026): car и from uk на месте
        ('buy car from uk', G, ''),
        ('duty on cars from uk to ireland', G, ''),
        ('what cars are from the uk', G, ''),                                               # действия нет совсем — тоже спорный, не мусор
        # ('what car brands are from uk', T, '-other_head'),                                # l15_en_0.4: предмет уже не car, а brands
        ('what car brands are from uk', G, ''),                                             # l15_en_0.5: правило выключено
        ('how to register a car in uk', T, '-no_action'),                                   # место сида стоит с другим предлогом
        ('how much does it cost to ship a car from japan to uk', T, '-no_action'),          # направление обратное сиду
        ('car quotes ireland', T, '-no_action'),
        ('how much can i import from uk without paying duty', T, '-no_object'),
    ]),
    ('epson et 2850 driver download', [
        ('epson et 2850 drivers windows 10', G, ''),                                        # у сида с моделью хватает модели и предмета
        ('epson et 2850 software download', G, ''),
        ('epson et 2850 drivet download review', G, ''),                                    # опечатка в слове сида
        ('epson dtf printer ireland', T, '-no_model'),
    ]),
    ('samsung galaxy s21 screen repair', [
        ('samsung galaxy s21 screen replacement rome', G, ''),
        ('repair samsung s21', G, ''),                                                      # у сида с моделью хватает модели и действия
        ('samsung s21 for sale ireland', T, '-no_action'),
        ('samsung tv screen repair', T, '-no_model'),
    ]),
    ('rtx 3060 price', [
        ('rtx series price', T, '-no_model'),
        ('rtx 3060 12gb', T, '-no_qualifier'),                                              # l15_en_0.4 (Andrew 20.12.2026): без цены — мусор, сразу
        ('is rtx 3060 worth it', T, '-no_qualifier'),
        ('rtx 3060 ram size', T, '-no_qualifier'),
        ('rtx 3060 ti ireland', T, '-no_qualifier'),
        ('rtx 3060 cost', G, ''),                                                           # cost — синоним price: спорный, поднимает L2
        ('rtx 3060 costs in dublin', G, ''),
        ('rtx 4060 12gb', T, '-no_model'),                                                  # нет и модели — режется по модели
    ]),
    ('solicitors london', [
        ('london law firms private client', G, ''),                                         # law firms близко к solicitors
        ('roe solicitors dublin', T, '-foreign_geo'),
        ('solicitor dawson street', G, ''),                                                 # другого места нет — остаётся в GREY
        ('solicitors croydon', G, ''),                                                      # место той же страны — не мусор
        ('flight snn to london', T, '-no_object'),
    ]),
    ('what is a heat pump', [
        ('what is the cardiac pump theory', T, '-no_object'),
        ('ovum heatpump', G, ''),                                                           # слитное написание близко к heat pump
    ]),
    ('is it worth getting solar panels', [
        ('does adding solar increase home value', G, ''),                                   # есть определяющее слово предмета
        ('are pv panels worth it', T, '-no_object'),                                        # нет определяющего слова solar (Andrew: мусор)
        ('are new solar panels more efficient', G, ''),
    ]),
    ("best women's running shoes", [
        ('novo shoes ireland', G, ''),
        ('best lady shaver ireland', T, '-no_object'),
    ]),
    ('can you take ibuprofen', [
        ('do u need to eat with ibuprofen', G, ''),                                         # сид-вопрос: действие необязательно
        ('can you take advil that is expired', T, '-no_object'),
    ]),
    ('how much does it cost to replace a boiler', [
        ('how much does it cost to install a gas boiler', G, ''),
        ('how much does it cost to replace a burnt valve', T, '-no_object'),
        ('how long does it take to replace a boiler', T, '-no_qualifier'),                  # l15_en_0.4: replace и boiler на месте, цены нет
        ('oil boiler replacement prices', G, ''),                                           # prices — синоним cost
        ('gas boiler installation dublin', G, ''),                                          # нет и replace — правило уточнителя не действует
    ]),
]


# ── l15_en_0.2: правило «другое место» (сведения о местах — как отдаёт общая гео-база) ──
GEO2 = l0.GeoNames(dict(NAMES, leeds=781000, kilkenny=26512, athlone=21349, liverpool=508986, bath=101557), codes={'ie', 'uk'})
GEO2.countries = GEO.countries
GEO2.places = {                                            # (страна, жители, широта, долгота, вид, регион)
    'london': [('gb', 8961989, 51.5074, -0.1278, 'P', 'ENG'), ('ca', 422324, 42.98, -81.23, 'P', '08')],
    'croydon': [('gb', 382000, 51.38, -0.10, 'P', 'ENG')],
    'leeds': [('gb', 781000, 53.80, -1.55, 'P', 'ENG')],
    'liverpool': [('gb', 508986, 53.41, -2.98, 'P', 'ENG')],
    'bath': [('gb', 101557, 51.38, -2.36, 'P', 'ENG')],
    'dublin': [('ie', 1024027, 53.35, -6.26, 'P', 'L'), ('us', 49000, 40.10, -83.11, 'P', 'OH')],
    'kilkenny': [('ie', 26512, 52.65, -7.25, 'P', 'L')],
    'athlone': [('ie', 21349, 53.42, -7.94, 'P', 'L')],
    'waterford': [('ie', 53504, 52.26, -7.11, 'P', 'M')],
    'whitehall': [('us', 18694, 39.97, -82.89, 'P', 'OH')],
    'kennedy': [('us', 8701, 34.0, -87.0, 'P', 'AL')],
    'moore': [('us', 62793, 35.34, -97.49, 'P', 'OK')],
    'uk': [('gb', 69487000, 54.0, -2.0, 'C', '')],
    'england': [('gb', 57106000, 52.0, -1.0, 'R', 'ENG')],
    'scotland': [('gb', 5439000, 56.0, -4.0, 'R', 'SCT')],
    'ireland': [('ie', 5484000, 53.0, -8.0, 'C', '')],
    'centre': [('bf', 3030000, 12.3, -1.5, 'R', '03')],
    'victoria': [('au', 7012000, -37.0, 144.0, 'R', '07'), ('gb', 20000, 51.4965, -0.1447, 'w', 'ENG')],
    'noonan': [('ca', 1500, 45.0, -75.0, 'P', '08')],
    'me': [('me', 620000, 42.7, 19.3, 'C', '')],
    'tallinn': [('ee', 395000, 59.44, 24.75, 'P', '01')],
}
GEO2.district_of = {'whitehall': {'london'}, 'brixton': {'london'}}
PLACE_CASES = [                                            # сид «solicitors london»
    ('solicitors in kilkenny', T, '-other_place'),         # после предлога — хватает малого города
    ('solicitor kilkenny', T, '-other_place'),             # в сборе это название стоит после предлога
    ('athlone solicitors', T, '-other_place'),             # редкое слово, место в «стране сбора» (Ирландия)
    ('noonan solicitors', G, ''),                          # редкая фамилия: посёлок в Канаде, Канады в сборе нет
    ('tallinn solicitors', T, '-other_place'),             # редкое слово, крупный город — страна сбора не нужна
    ('roe solicitors dublin', T, '-foreign_geo'),
    ('solicitors dublin 7', T, '-foreign_geo'),
    ('solicitors waterford ireland', T, '-foreign_geo'),
    ('solicitors leeds', T, '-other_place'),               # другой город той же страны, в конце ключа
    ('solicitors leeds 7', T, '-other_place'),             # дальше только число
    ('leeds solicitors', G, ''),                           # в начале ключа слово средней частоты — чаще фамилия
    ('solicitors in bath', T, '-other_place'),             # частое слово — только после предлога
    ('bath solicitors', G, ''),
    ('solicitors near me', G, ''),                         # me — служебное слово, а не Черногория
    ('well known solicitors in scotland', T, '-other_place'),
    ('solicitors croydon', G, ''),                         # в пределах радиуса от Лондона
    ('solicitors whitehall', G, ''),                       # район Лондона по таблице районов
    ('solicitors near victoria', G, ''),                   # рядом с Лондоном есть место с этим названием
    ('solicitors uk', G, ''),                              # страна, где находится Лондон
    ('solicitors england', G, ''),                         # его регион
    ('solicitors near liverpool street station', G, ''),   # дальше обычное слово — это улица, а не город
    ('kennedy solicitors', G, ''),                         # фамилия
    ('pc moore solicitors', G, ''),
    ('solicitor john moore', G, ''),                       # фамилия в конце ключа: перед ней обычное слово
    ('citizens advice centre solicitors', G, ''),          # регион с названием-обычным словом
    ('solicitor dawson street', G, ''),                    # места нет
]


def main() -> int:
    bad = []
    n = 0
    # l15_en_0.2: правило «другое место»
    keys2 = [k for k, _, _ in PLACE_CASES]
    flt2 = l15.L15FilterEN(l0.L0FilterEN('solicitors london', geo=GEO2, keys_for_forms=keys2, qualifiers=QUAL), sim)
    flt2.prepare(keys2)                                    # по сбору: названия после предлога места и «страны сбора»
    for k, lab, sig in PLACE_CASES:
        r = flt2.classify(k)
        n += 1
        if r['label'] != lab or (sig and sig not in r['signals']):
            bad.append(f"  другое место: «{k}» → {r['label']} {r['signals']} ({r['reason']}); ждали {lab} {sig}")
    # l15_en_0.2: якорь без информации — к нему «близко» больше 10% слов сбора
    seed3 = 'mobile tyre fitting near me'
    word3 = lambda pre, i: pre + chr(97 + i // 10) + chr(97 + i % 10)          # выдуманные слова из букв: zqaa … zqfj
    num3 = lambda w: (ord(w[2]) - 97) * 10 + (ord(w[3]) - 97)
    keysA = [f"mobile tyres {word3('zq', i)}" for i in range(60)]
    keysO = [f"{word3('zx', i)} fitting near me" for i in range(60)]
    def sim3(a, b):
        if b == 'fitting' and a.startswith('zq') and len(a) == 4:
            return 0.70 if num3(a) < 30 else 0.20          # 30 слов из 120 «близки» к действию — 25%
        if b == 'tyre' and a.startswith('zx') and len(a) == 4:
            return 0.90 if num3(a) < 30 else 0.20          # 30 из 120 «близки» к предмету — 25%
        return 0.10
    f3 = l0.L0FilterEN(seed3, geo=GEO, keys_for_forms=keysA + keysO, qualifiers=QUAL)
    plain3 = l15.L15FilterEN(f3, sim3)                     # без проверки якорей: близкое слово проходит
    noisy3 = l15.L15FilterEN(f3, sim3)
    noisy3.prepare(keysA + keysO)
    n += 1
    # got = (plain3.classify('mobile tyres zqab')['label'], noisy3.classify('mobile tyres zqab')['signals'],   # до l15_en_0.2
    # l15_en_0.3: ключ с «mobile tyres» теперь не режется (остальной сид на месте) — шумный якорь проверяем на ключе без «mobile»
    got = (plain3.classify('tyres zqab')['label'], noisy3.classify('tyres zqab')['signals'],
           plain3.classify('zxaf fitting near me')['label'], noisy3.classify('zxaf fitting near me')['signals'],
           sorted(noisy3.noisy), noisy3.classify('mobile tyre fitters zqea')['label'])
    if got != ('GREY', ['-no_action'], 'GREY', ['-no_object'], ['action', 'object'], 'GREY'):
        bad.append(f"  якорь без информации: {got} {noisy3.anchor_share}")
    for seed, act, obj, mod, req, q in STRUCT:
        f = l0.L0FilterEN(seed, geo=GEO, qualifiers=QUAL)
        st = l15.seed_structure(f)
        w = lambda i: None if i is None else f.SW[i]
        got = (w(st['action']), w(st['object']), [f.SW[i] for i in st['obj_mod']], st['obj_mod_required'], st['question'])
        n += 1
        if got != (act, obj, mod, req, q):
            bad.append(f"  разбор сида «{seed}»: {got}; ждали {(act, obj, mod, req, q)}")
    for seed, rows in CASES:
        keys = [k for k, _, _ in rows]
        flt = l15.L15FilterEN(l0.L0FilterEN(seed, geo=GEO, keys_for_forms=keys, qualifiers=QUAL), sim)
        for k, lab, sig in rows:
            r = flt.classify(k)
            n += 1
            if r['label'] != lab or (sig and sig not in r['signals']):
                bad.append(f"  сид «{seed}»: «{k}» → {r['label']} {r['signals']} ({r['reason']}); ждали {lab} {sig}")
    # l15_en_0.6: уточнение сида из справки
    defer0 = l15.COND_DEFER_FAR                         # l15_en_0.8: по умолчанию выключено; ожидания ниже — для включённой пометки far (0.7)
    l15.COND_DEFER_FAR = True
    for seed, quals, rows in COND_CASES:
        keys = [k for k, _, _, _ in rows]
        f6 = l0.L0FilterEN(seed, geo=GEO, keys_for_forms=keys, qualifiers=QUAL)
        new6 = l15.L15FilterEN(f6, sim, seed_qualifiers=quals)
        old6 = l15.L15FilterEN(f6, sim)                    # без уточнений — как 0.5
        for k, lab, sig, zone in rows:
            r = new6.classify(k)
            n += 1
            if r['label'] != lab or (sig and sig not in r['signals']) or (not sig and '-no_condition' in r['signals']) \
                    or r['diag'].get('condition_zone') != zone:
                bad.append(f"  уточнение сида «{seed}» {quals}: «{k}» → {r['label']} {r['signals']} зона {r['diag'].get('condition_zone')} "
                           f"{r['diag'].get('condition')} ({r['reason']}); ждали {lab} {sig} {zone}")
            n += 1
            ro = old6.classify(k)
            if '-no_condition' in ro['signals'] or 'condition' in ro['diag']:
                bad.append(f"  без уточнений правило 0.6 сработало: «{k}» → {ro['signals']} {ro['diag']}")
            if zone == 'far':                              # откат к 0.6 (COND_DEFER_FAR = False): такой ключ L1.5 режет сам
                n += 1
                l15.COND_DEFER_FAR = False
                try:
                    r6 = new6.classify(k)
                finally:
                    l15.COND_DEFER_FAR = True
                if r6['label'] != T or r6['signals'] != ['-no_condition'] or r6['diag'].get('condition_zone') is not None:
                    bad.append(f"  откат к 0.6: «{k}» → {r6['label']} {r6['signals']} зона {r6['diag'].get('condition_zone')}; ждали мусор -no_condition")
    n += 3
    if l15.qualifier_surface("best women's running shoes", 'women s') != "women's" or l15.qualifier_surface('car hire no deposit', 'no deposit') != 'no deposit':
        bad.append("  уточнение не восстановлено в том виде, как оно написано в сиде")
    if l15.qualifier_missing('car hire without deposits', 'no deposit') or not l15.qualifier_missing('car hire no credit card', 'no deposit') \
            or l15.qualifier_missing('best womens running shoes', 'women s'):
        bad.append("  наличие уточнения в ключе определено неверно")
    # L1.5 и L2.5 должны одинаково решать, есть ли уточнение в ключе (L2.5 сети не требует: только загрузка файла)
    n += 1
    try:
        l25 = _load('l2_5_filter_en_for_l15_test', os.path.join('filters', 'l2_5_filter_en.py'))
        pairs = [('car hire without deposits', 'no deposit'), ('car hire no credit card', 'no deposit'), ('best womens running shoes', 'women s'),
                 ('best ladies runners', 'women s'), ('tyre fitting dublin', 'mobile'), ('mobiles tyre fitters', 'mobile'), ('rtx 3060 pricing', 'price'),
                 ('best women s running shoe', 'running'), ('best women s runners', 'running'), ('deposit free car hire', 'no deposit')]
        if not (all(l15.qualifier_missing(k, q) == bool(l25.missing_qualifier(k, [q])) for k, q in pairs)
                and all(l15._cond_stem(w) == l25._stem(w) for w in 'deposits pricing women running runners fitting cheapest hire price ladies'.split())):
            bad.append("  L1.5 и L2.5 по-разному решают, есть ли уточнение в ключе")
    except Exception as e:
        bad.append(f"  L2.5 не загрузился для сверки: {type(e).__name__}: {e}")
    res6 = {'keywords': ['car hire no deposit dublin'], 'keywords_grey': ['car hire no credit card dublin', '7 seater car hire kildare', 'cheap car hire kildare']}
    out6 = l15.apply_l1_5_filter_en(res6, 'car hire no deposit', geo=GEO, qualifiers=QUAL, sim=sim, seed_qualifiers=['no deposit'])
    zones6 = {d['keyword']: d['diag'].get('condition_zone') for d in out6['_l1_5_diag']}
    # if out6['keywords_grey'] != ['car hire no credit card dublin', 'cheap car hire kildare'] or [t['signals'] for t in out6['_l1_5_trace']] != [['-no_condition']] \
    #         or zones6 != {'car hire no credit card dublin': 'same', '7 seater car hire kildare': None, 'cheap car hire kildare': 'near'} \
    #         or out6['_l1_5_en_stats']['seed_qualifiers'] != ['no deposit']:                      (l15_en_0.6)
    if out6['keywords_grey'] != ['car hire no credit card dublin', '7 seater car hire kildare', 'cheap car hire kildare'] or out6['_l1_5_trace'] \
            or zones6 != {'car hire no credit card dublin': 'same', '7 seater car hire kildare': 'far', 'cheap car hire kildare': 'near'} \
            or out6['_l1_5_en_stats']['seed_qualifiers'] != ['no deposit'] or out6['_l1_5_en_stats']['condition_far'] != 1:
        bad.append(f"  основная функция с уточнениями: {out6['keywords_grey']} {out6['_l1_5_trace']} {zones6} {out6['_l1_5_en_stats']}")
    l15.COND_DEFER_FAR = defer0
    # ── l15_en_0.9: пометку «то же условие» подтверждают данные парсинга (что Google ставит на место уточнения) ──
    seedc = 'car hire no deposit'
    f9 = l0.L0FilterEN(seedc, geo=GEO, qualifiers=QUAL)
    flt9 = l15.L15FilterEN(f9, sim, seed_qualifiers=['no deposit'])
    with9 = ['car hire no deposit dublin', 'car hire no deposit 7 seater', 'car hire no deposit 7 seater cork',
             'car hire no deposit 7 seater kerry', 'car hire no deposit no credit card']
    without9 = ['car hire no credit card dublin', 'car hire without a credit card', '7 seater car hire dublin', 'car hire dublin']
    good_log = lambda: iter([
        ('car hire no credit card dublin', [f'car hire no deposit q{i}' for i in range(30)] + ['car hire no deposit c', 'car hir e no deposit']),
        ('car hire dublin', [f'car hire no deposit p{i}' for i in range(5)]),
        ('7 seater car hire dublin', ['car hire no deposit 7', 'car hire no deposit z']),
        ('bike hire no credit card', ['car hire no deposit b'])])                       # нет ядра сида — в счёт не идёт
    weak_log = lambda: iter([
        ('car hire no credit card dublin', ['car hire no deposit c', 'car hire no deposit n', 'car hir e no deposit', 'car h1re no deposit x']),
        ('car hire dublin', [f'car hire no deposit p{i}' for i in range(40)])])
    ev9 = flt9.condition_evidence({'no deposit': {('no', 'credit', 'card'), ('no', 'credit'), ('7', 'seat')}}, with9, without9, good_log)
    n += 1
    e1, e2 = ev9[('no deposit', ('no', 'credit', 'card'))], ev9[('no deposit', ('7', 'seat'))]
    if (e1['queries'], e1['drop_queries'], e1['kw'], e1['kn'], e1['addition'], e1['confirmed']) != (30, 38, 1, 2, False, True) \
            or (e2['kw'], e2['kn'], e2['addition'], e2['confirmed']) != (3, 1, True, False) or e2['queries'] != 1:
        bad.append(f"  данные парсинга по условиям: {e1} | {e2}")
    n += 1
    if l15.cond_norm('without a credit cards'.split()) != ('no', 'credit', 'card') or l15.cond_norm(['ladies']) != ('lady',) \
            or l15._cond_find(l15._cond_segments('car hire no deposit no credit card'.split(), ['car', 'hir', 'no', 'deposit']), ('no', 'credit', 'card')) != ['no', 'credit', 'card']:
        bad.append("  фраза-условие приводится к общему виду неверно")

    def run9(log, confirm=True):
        res = {'keywords': list(with9), 'keywords_grey': ['car hire no credit card dublin', 'cheap car hire kildare', '7 seater car hire kildare']}
        l15.COND_CONFIRM = confirm
        try:
            out = l15.apply_l1_5_filter_en(res, seedc, geo=GEO, qualifiers=QUAL, sim=sim, seed_qualifiers=['no deposit'], query_log=log)
        finally:
            l15.COND_CONFIRM = True
        z = {d['keyword']: d['diag'].get('condition_zone') for d in out['_l1_5_diag']}
        return z, out.get('seed_qualifier_replacements'), out['_l1_5_en_stats'], out['keywords_grey']
    n += 4
    z, rp, st9, g9 = run9(good_log)                        # Google подтверждает — пометка остаётся, замена названа целиком
    if z['car hire no credit card dublin'] != 'same' or rp != {'no deposit': ['no credit card']} or st9['condition_same'] != 1 \
            or st9['condition_same_unconfirmed'] != 0 or z['cheap car hire kildare'] != 'near' or g9 != ['car hire no credit card dublin', 'cheap car hire kildare']:
        bad.append(f"  условие подтверждено данными парсинга: {z} {rp} {st9}")
    z, rp, st9, g9 = run9(weak_log)                        # только подсказанные и сломанные запросы — пометка снимается (спорный)
    if z['car hire no credit card dublin'] != 'near' or rp != {} or st9['condition_same'] != 0 or st9['condition_same_unconfirmed'] != 1 \
            or g9 != ['car hire no credit card dublin', 'cheap car hire kildare']:
        bad.append(f"  условие не подтверждено данными парсинга: {z} {rp} {st9}")
    z, rp, st9, g9 = run9(None)                            # журнала запросов нет — как 0.8: решает одна близость
    if z['car hire no credit card dublin'] != 'same' or rp is not None or 'condition_same' in st9:
        bad.append(f"  без журнала запросов поведение изменилось: {z} {rp} {st9}")
    z, rp, st9, g9 = run9(weak_log, confirm=False)         # откат к 0.8 (COND_CONFIRM = False)
    if z['car hire no credit card dublin'] != 'same' or rp is not None:
        bad.append(f"  откат к 0.8: {z} {rp}")
    # противоположное условие: «men's» близко к «women's» по векторам (0,669), но Google его на это место почти не ставит
    seedw = "best women's running shoes"
    resw = {'keywords': ["best women's running shoes ireland"], 'keywords_grey': ['best ladies running shoes', "best men's running shoes"]}
    logw = lambda: iter([('best ladies running shoes', [f"best women's running shoes q{i}" for i in range(40)]),
                         ("best men's running shoes", ["best women's running shoes q1"]),
                         ('best running shoes ireland', [f"best women's running shoes p{i}" for i in range(20)])])
    outw = l15.apply_l1_5_filter_en(resw, seedw, geo=GEO, qualifiers=QUAL, sim=sim, seed_qualifiers=['women s', 'running'], query_log=logw)
    zw = {d['keyword']: d['diag'].get('condition_zone') for d in outw['_l1_5_diag']}
    n += 1
    if zw != {'best ladies running shoes': 'same', "best men's running shoes": 'near'} or outw.get('seed_qualifier_replacements') != {'women s': ['ladies']}:
        bad.append(f"  противоположное условие: {zw} {outw.get('seed_qualifier_replacements')} {outw['_l1_5_en_stats'].get('condition_evidence')}")
    # l15_en_0.8: как фильтр работает по умолчанию — пометка far выключена, ключ без условия L1.5 режет сам (решения 0.6)
    n += 1
    res8 = {'keywords': ['car hire no deposit dublin'], 'keywords_grey': ['car hire no credit card dublin', '7 seater car hire kildare', 'cheap car hire kildare']}
    out8 = l15.apply_l1_5_filter_en(res8, 'car hire no deposit', geo=GEO, qualifiers=QUAL, sim=sim, seed_qualifiers=['no deposit'])
    zones8 = {d['keyword']: d['diag'].get('condition_zone') for d in out8['_l1_5_diag']}
    if l15.COND_DEFER_FAR is not False or out8['keywords_grey'] != ['car hire no credit card dublin', 'cheap car hire kildare'] \
            or [t['signals'] for t in out8['_l1_5_trace']] != [['-no_condition']] or out8['_l1_5_en_stats']['condition_far'] != 0 \
            or zones8 != {'car hire no credit card dublin': 'same', '7 seater car hire kildare': None, 'cheap car hire kildare': 'near'}:
        bad.append(f"  по умолчанию (0.8, как 0.6): {l15.COND_DEFER_FAR} {out8['keywords_grey']} {out8['_l1_5_trace']} {zones8} {out8['_l1_5_en_stats']}")

    # основная функция: вид результата, как у русского apply_l1_5_filter_v2
    res = {'keywords': ['iphone repair dublin'], 'keywords_grey': ['fix iphone port', 'ps5 repair waterford', 'iphone repair q']}
    out = l15.apply_l1_5_filter_en(res, 'iphone repair', geo=GEO, qualifiers=QUAL, sim=sim)
    n += 1
    if out['keywords_grey'] != ['fix iphone port', 'iphone repair q'] or out['keywords'] != ['iphone repair dublin'] \
            or [t['keyword'] for t in out['_l1_5_trace']] != ['ps5 repair waterford'] or out['_l1_5_trace'][0]['decided_by'] != 'l1_5_en' \
            or out['_l1_5_en_stats']['checked'] != 2 or out['_l1_5_en_stats']['trash'] != 1:
        bad.append(f"  основная функция: {out['keywords_grey']} {out['_l1_5_trace']} {out['_l1_5_en_stats']}")
    # без модели векторов фильтр ничего не режет
    class NoModel(l15.MiniLMSimilarity):
        def _get_model(self):
            return None
    saved = l15.MiniLMSimilarity
    l15.MiniLMSimilarity = NoModel
    try:
        out2 = l15.apply_l1_5_filter_en({'keywords': [], 'keywords_grey': ['ps5 repair waterford']}, 'iphone repair', geo=GEO, qualifiers=QUAL)
    finally:
        l15.MiniLMSimilarity = saved
    n += 1
    if out2['keywords_grey'] != ['ps5 repair waterford'] or out2['_l1_5_en_stats']['skipped'] != 'no_similarity_model':
        bad.append(f"  без модели: {out2['keywords_grey']} {out2['_l1_5_en_stats']}")
    print(f"L1.5 EN {l15.L15_EN_BUILD}: случаев {n}, не сошлось {len(bad)}")
    for b in bad:
        print(b)
    return 1 if bad else 0


if __name__ == '__main__':
    raise SystemExit(main())
