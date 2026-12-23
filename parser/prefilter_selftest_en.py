"""
prefilter_selftest_en.py — самопроверка английского пре-фильтра на известных случаях (разбор 13–14.12.2026).

Каждая строка — ключ, запросы-источники (запрос, курсор) и ожидаемый вердикт правил. Случаи — те самые ошибки
исследовательской версии (буква, которую поставил Google; форма слова сида; региональное написание; цифра в адресе;
сид с одиночной буквой) и то, что должно по-прежнему срезаться (эхо буквы, эхо запроса, опечатка).

Запуск из корня проекта:  python -m parser.prefilter_selftest_en        (код возврата 0 — всё совпало)
"""
import sys

from parser.prefilter_run_en import PreFilterEN            # модуль пре-фильтра (без пакета filters)
from parser.prefilter_input_en import breakage_info


def rec(queries, parsers=('suffix',), types=('QUERY',), subtypes=(7, 8, 30)):
    return {'runs': set(parsers), 'parsers': set(parsers), 'types': set(types), 'subtypes': set(subtypes), 'queries': list(queries)}


CASES = [
 ('can you take ibuprofen', [
   ('can you take ibuprofen e', [('can you take ibuprofen e', 24)], 'брак R1', 'эхо буквы в конце'),
   ('can you take ibuprofen with vitamin d', [('can you take ibuprofen d', 24)], '', 'vitamin d: букву поставил Google'),
   ('can you take ibuprofen with plan b', [('can you take ibuprofen with p', 29), ('can you take ibuprofen b', 24)], '', 'plan b'),
   ('can u take ibuprofen and paracetamol together', [('can yo u take ibuprofen', 23)], '', 'can u take: Google переписал наш ввод'),
   ("why can t you take ibuprofen while pregnant", [('can you t ake ibuprofen w', 25)], '', 'can t you'),
   ('c you take ibuprofen on an empty stomach', [('c you take ibuprofen', 20)], 'брак R2', 'наш обрыв can → c'),
   ('hoe lang werkt ibuprofen 400', [('can you take ibuprofen h', 24)], 'брак R4', 'фраза на нидерландском'),
 ]),
 ('t shirt printing', [
   ('t shirt printing near me', [('t shirt printing n', 18)], '', 'буква самого сида'),
   ('custom t shirt printing dublin', [('c t shirt printing', 1)], '', 'буква самого сида, ключ с другим началом'),
   ('t shirt printing t', [('t shirt printing t', 18)], 'брак R1', 'эхо буквы после сида'),
 ]),
 ('vitamin d supplements', [
   ('best vitamin d supplements uk', [('vitamin d supplements u', 23)], '', 'буква самого сида в середине'),
   ('vitamin d', [('vitamin d supplements', 9)], '', 'буква самого сида в конце ключа'),
 ]),
 ('solicitors london', [
   ('solicitor london bridge', [('solicitor london b', 18)], '', 'единственное число — форма слова сида'),
   ('how to become a solicitor in london', [('solicitor london h', 18), ('solicitors london h', 19)], '', 'форма + чистый запрос'),
   ('solicitos london', [('solicitos london', 16), ('solicitos london *', 18)], 'R12', 'настоящая опечатка, набрана во всех источниках'),
   ('solicitos london fees', [('solicitos london f', 18), ('solicitors london f', 19)], '', 'опечатка есть и у Google: подтверждена чистым запросом'),
   ('buket yilmaz london solicitors', [('solicitors london b', 19)], '', 'имя на другом языке при полном сиде'),
   ('russell cooke solicitors 2 putney hill london', [('solicitors london 2', 19)], '', 'цифра в адресе'),
   ('solicitors london 2', [('solicitors london 2', 19)], 'брак R13', 'эхо цифры: ключ равен нашему запросу'),
 ]),
 ('what is a heat pump', [
   ('what is a pump', [('what is a heat pum', 18)], '', 'what — слово сида, не опечатка heat'),
   ('what is a ground source heat pump', [('what is a heat pump g', 21)], '', 'обычный ключ'),
 ]),
 ('colour match paint', [
   ('color match paint home depot', [('color match paint h', 19)], '', 'американское написание — вариант слова сида'),
   ('colour match paint b&q', [('colour match paint b', 20)], '', 'обычный ключ'),
   ('colur match paint', [('colur match paint', 17)], 'R12', 'настоящая опечатка'),
 ]),
 ('mobile tyre fitting near me', [
   ('quality tires tullamore', [('mobile tyre fitting near me q', 29)], '', 'tires — другое написание слова сида (R10)'),
   ('t mobile tyre fitting near me', [('t mobile tyre fitting near me', 1)], 'брак R2', 'эхо буквы перед сидом'),
   ('3 mobile tullamore', [('mobile tyre fitting near me 3', 29)], '', '3 mobile: цифру поставил Google'),
 ]),
 ('iphone repair', [
   ('iphone x repair cost', [('iphone x repair', 8), ('iphone repair x', 15)], '', 'iphone x без особого исключения'),
   ('iphone repair k', [('iphone repair k', 15), ('iphon repair k', 14)], 'брак R1', 'эхо буквы, второй источник со сломанным сидом'),
   ('k iphone repair', [('k iphon repair', 1)], 'брак R2', 'эхо буквы, Google исправил сломанный сид'),
   ('iphone repair buy', [('iphone repair buy', 17)], 'брак R13', 'эхо запроса'),
   ('iphone repair price', [('iphone repair price', 19), ('iphone repair p', 15)], '', 'равен запросу, но пришёл и дополнением'),
   ('phone repair near me', [('phone repair n', 14)], 'R12', 'phone вместо iphone, набрано во всех источниках'),
   ('iphone repairs dublin', [('iphone repairs d', 16)], '', 'форма repairs'),
   ('iphone battery replacement', [('iphone repair b', 15), ('iphone repair ba', 16)], '', 'ключ без буквы'),
   ('iphone battery replacement m', [('iphone repair m', 15), ('iphone repa m', 13)], 'дубль R1', 'Google заменил repair, букву оставил; ключ без буквы есть'),
   ('iphone repair gili t', [('iphone repair t ', 16)], '', 'буква наша, но слово перед ней вставил Google и сид цел — остаётся с пометкой'),
   ('iphone repair iphone', [('iphone repair i', 15)], 'дубль R14', 'хвост только из слов сида'),
   ('repair iphone repair', [('r iphone repair', 1)], 'дубль R14', 'хвост только из слов сида, слово перед сидом'),
   ('iphone repair repair nyc', [('iphone repair n', 15)], 'брак R15', 'слово сида два раза подряд'),
   ('iphone repair woy woy', [('iphone repair w', 15)], '', 'повтор другого слова — название места, остаётся'),
   ('iphone repair 4 less visalia formerly the iphone repair guy visalia', [('iphone repair v', 15)], '', 'сид два раза, но это название — остаётся'),
 ]),
 ('what is a heat pump', [
   ('what is a heat heat pump', [('what is a heat h pump', 16)], 'дубль R15', 'слово сида два раза подряд, ключ без повтора — сам сид'),
   ('what is a heat pump heat pump', [('what is a heat pump h', 21)], 'дубль R14', 'хвост только из слов сида'),
 ]),
 ('can you take ibuprofen', [
   ('can you take ibuprofen with mucinex', [('can you take ibuprofen with m', 29)], '', 'ключ без буквы'),
   ('can you take ibuprofen with mucinex d', [('can you take ibuprofen d', 24)], '', 'сид целый — не сворачивается, остаётся с пометкой'),
 ]),
]


# pre_en_0.4: правило R16 (место подставил Google) работает в run(), после расчёта оценок: ключ, типы, подтипы, ожидание
GLUE_CASES = [
    ('mobile tractor tyre fitting hauptwache', (), (402,), 'место R16', 'город прокси дописал Google'),
    ('mobile 202 tyre fitting near me zeil', ('TAIL',), (402,), 'место R16', 'город прокси дописал Google, тип TAIL'),
    ('mobile tyre fitting ohio', (), (160, 402), 'место R16', '160 рядом с 402 настоящим запросом ключ не делает'),
    ('mobile tyre fitting cambridge', ('QUERY',), (402, 512, 650), '', 'пришёл и как настоящий запрос'),
    ('mobile tyre fitting near rhyl', (), (751,), '', 'британское место без подтипа 402'),
    # ('mobile tyre fitting near me mullingar', (), (671,), '', 'подтип 671 — не наше правило'),        (до pre_en_0.5)
    ('mobile tyre fitting near me mullingar', (), (671,), 'хвост R17', 'хвост дописал Google (подтип 671)'),
    ('mobile yre fitting near me tyres bray', ('TAIL',), (160, 671), 'хвост R17', 'хвост дописан к нашему сломанному сиду'),
    ('mobile tyre fitting in ireland', ('QUERY',), (7, 8, 13, 22, 30, 671, 751), '', '671, но пришёл и как настоящий запрос'),
]


def glue_check(verbose: bool = False):
    seed = 'mobile tyre fitting near me'
    toks, bmap = breakage_info(seed)
    bad = 0
    out = {}
    for mode in ('v1', 'baseline'):
        F = PreFilterEN(seed, toks, mode=mode, breakage_map=bmap)
        R = {k: rec([('mobile tyre fitting ' + k.split()[-1][:2], 22)], types=t, subtypes=s) for k, t, s, _e, _n in GLUE_CASES}
        R[seed] = rec([(seed + ' a', len(seed) + 2)], parsers=('suffix', 'prefix'))
        out[mode] = F.run(R)
    for k, _t, _s, exp, note in GLUE_CASES:
        x = out['v1'][k]
        got = (x['action'] + ' ' + x['rule']).strip()
        ok = got == exp and out['baseline'][k]['action'] not in ('место', 'хвост') and (exp == '') == (x['band'] != '')
        bad += not ok
        if verbose or not ok:
            print(f"{'ok ' if ok else 'НЕТ'} [место] «{k}» → {got or 'в работе'} (ожидалось: {exp or 'в работе'}; {note})")
    return bad, len(GLUE_CASES)


# pre_en_0.6: правило R18 (осколок слова сида) работает в run(), по всей выдаче сразу: сид → [(ключ, наши запросы, ожидание, пояснение)]
SHARD_CASES = [
    ('can you take ibuprofen', [
        ('can you take i ibuprofen with sudafed', [('can you take i buprofen', None), ('can you take ibuprofen : i', None)], 'брак R18', 'Google починил слово, оторванную букву оставил'),
        ('can you take i ibuprofen and tylenol', [('can you take i buprofen', None), ('i * can you take ibuprofen', None)], 'брак R18', 'то же'),
        ('how often can you take i ibuprofen', [('i * can you take ibuprofen', None)], 'брак R18', 'пара доказана соседями, буква наша'),
        ('c you take ibuprofen on empty stomach', [('c can you take ibuprofen', None), ('c - you take ibuprofen', None)], 'брак R18', 'от слова can осталась буква на его месте'),
        ('can u take ibuprofen on empty stomach', [('can you take ibuprofen o', None), ('can you take ibuprofen e', None)], '', 'букву поставил Google'),
        ('can you take ibuprofen on empty stomach', [('can you take ibuprofen o', None), ('can you take i buprofen', None)], '', 'обычный ключ'),
    ]),
    ('import car from uk', [
        ('can i import cars from china to uk', [('i * import car from uk', None)], '', 'пару «i import» Google пишет и сам'),
        ('can i import car from uk to india', [('import car from uk i', None), ('import car from uk india', None)], '', 'подтверждён запросом без этой буквы'),
    ]),
    ("best women's running shoes", [
        ("big w women's running shoes", [("w * best women's running shoes", None)], '', 'разломанного слова в запросах нет — это название'),
    ]),
    ('solicitors london', [
        ('m and s solicitors london', [('m * solicitors london', None), ('s * solicitors london', None)], '', 'букву ставит и Google'),
        ('l and s solicitors', [('s * solicitors london', None)], '', 'разломанного слова в запросах нет'),
    ]),
]


def shard_check(verbose: bool = False):
    bad = total = 0
    for seed, cases in SHARD_CASES:
        toks, bmap = breakage_info(seed)
        F = PreFilterEN(seed, toks, mode='v1', breakage_map=bmap)
        R = {k: rec(q, types=('QUERY',), subtypes=(512,)) for k, q, _e, _n in cases}
        R.setdefault(seed, rec([(seed + ' a', len(seed) + 2)], parsers=('suffix', 'prefix')))
        F.run(R)
        for k, _q, exp, note in cases:
            got = (R[k]['action'] + ' ' + R[k]['rule']).strip()
            total += 1
            bad += got != exp
            if verbose or got != exp:
                print(f"{'ok ' if got == exp else 'НЕТ'} [осколок] «{k}» → {got or 'в работе'} (ожидалось: {exp or 'в работе'}; {note})")
    return bad, total


# pre_en_0.7 (п. 13): настоящий запрос среди склеенных продолжений синтетикой не становится, склейка остаётся синтетикой
FLOOR_CASES = [
    ('import car from uk', [
        ('importing car from uk', ('QUERY',), (7, 13, 22, 30, 512), ('infix', 'suffix'), 'спорный', 'QUERY, 281 источник'),
        ('importing a vehicle from uk to ireland', (), (546, 649), ('suffix',), 'спорный', 'нашёл один парсер, достройки нет'),
        ('importing car from uk to jaxx', ('TAIL',), (160, 579), ('suffix',), 'синтетика', 'хвост дописал Google'),
        ('importing car from uk to jayy', (), (160,), ('suffix',), 'синтетика', 'хвост дописал Google'),
        ('importing car from uk zzz', ('TAIL',), (10,), ('missed',), 'синтетика', 'обрывок'),
    ]),
    ('mobile tyre fitting near me', [
        ('mobile tyre fittings near me', ('QUERY',), (7, 13, 22, 30, 457, 726), ('infix', 'suffix'), 'спорный', 'QUERY, 140 источников'),
        ('mobile tyre fittings near me xqz', (), (160,), ('suffix',), 'синтетика', 'хвост дописал Google'),
    ]),
]


def floor_check(verbose: bool = False):
    bad = total = 0
    for seed, cases in FLOOR_CASES:
        toks, bmap = breakage_info(seed)
        F = PreFilterEN(seed, toks, mode='v1', breakage_map=bmap)
        R = {}
        for k, ty, st, ps, _e, _n in cases:
            R[k] = rec([(' '.join(k.split()[:-1]) + ' ' + k.split()[-1][:1], None)], types=ty, subtypes=st, parsers=ps)
        head = cases[0][0]
        for i in range(60):                                   # склеенные продолжения тянут оценку головы вниз
            w = 'q' + chr(97 + i % 26) + chr(97 + i // 26) + 'v'
            R[f'{head} {w}'] = rec([(f'{head} {w[:2]}', None)], types=('TAIL',), subtypes=(160, 579), parsers=('suffix',))
        R.setdefault(seed, rec([(seed + ' a', len(seed) + 2)], parsers=('suffix', 'prefix')))
        F.run(R)
        for k, _ty, _st, _ps, exp, note in cases:
            x = R[k]
            got = x['band'] or (x['action'] + ' ' + x['rule']).strip()
            ok = got == exp or (exp == 'спорный' and got == 'живой')
            total += 1
            bad += not ok
            if verbose or not ok:
                print(f"{'ok ' if ok else 'НЕТ'} [не синтетика] «{k}» → {got} f {x['f']} (ожидалось: {exp}; {note})")
    return bad, total


# pre_en_0.8 (п. 14): цифру набрали мы, но остальное дописал Google и пометил как запрос людей — это не эхо
def digit_check(verbose: bool = False):
    seed = 'can you take ibuprofen'
    toks, bmap = breakage_info(seed)
    F = PreFilterEN(seed, toks, mode='v1', breakage_map=bmap)
    q4 = [('can you take ibuprofen 4', 24), ('can you take ibuprofen * 4', None)]
    R = {'can you take ibuprofen 4 hours after tylenol': rec(q4, types=('QUERY',), subtypes=(22, 30)),
         'can you take ibuprofen 4 weeks pregnant': rec(q4[:1], types=('QUERY',), subtypes=(8, 30)),
         'can you take ibuprofen 4': rec(q4, types=('QUERY',), subtypes=(22, 30)),
         'can you take ibuprofen 4 rivers': rec(q4, types=('TAIL',), subtypes=(160, 579)),
         'ibuprofen 4': rec([('4 * can you take ibuprofen', None)], types=('QUERY',), subtypes=(22, 30))}
    for i in range(40):                                       # цифра рядом со словом сида почти всегда приходит склейкой
        R[f'can you take ibuprofen 4 z{chr(97 + i % 26)}{chr(97 + i // 26)}'] = rec(q4[:1], types=('TAIL',), subtypes=(160,))
    R.setdefault(seed, rec([(seed + ' a', len(seed) + 2)], parsers=('suffix', 'prefix')))
    F.run(R)
    bad = total = 0
    for k, exp, note in (('can you take ibuprofen 4 hours after tylenol', '', 'слова после цифры дописал Google, метка QUERY'),
                         ('can you take ibuprofen 4 weeks pregnant', '', 'то же'),
                         ('can you take ibuprofen 4', 'брак R11', 'Google ничего не добавил — эхо'),
                         ('can you take ibuprofen 4 rivers', 'брак R11', 'склейка, метки запроса нет'),
                         ('ibuprofen 4', 'брак R11', 'Google ничего не добавил — эхо')):
        got = (R[k]['action'] + ' ' + R[k]['rule']).strip()
        total += 1
        bad += got != exp
        if verbose or got != exp:
            print(f"{'ok ' if got == exp else 'НЕТ'} [цифра] «{k}» → {got or 'в работе'} (ожидалось: {exp or 'в работе'}; {note})")
    return bad, total


# pre_en_0.9 (п. 15): запросы людей, по которым раньше били R12 и R1–R3; рядом — похожие ключи, которые сниматься обязаны
def names_check(verbose: bool = False):
    Q = lambda *t: [(q, None) for q in t]
    A = dict(types=('QUERY',), subtypes=(7, 8, 13, 22, 30))
    sets = [('can you take ibuprofen', [
        ('how many ibuprofens can you take in an hour', Q('can you take ibuprofens : s ', 'can you take ibuprofens * i'), A, '', 'форма слова сида, которой нет в словаре'),
        ('how many ibuprofens can you take at once', Q('can you take ibuprofens * a'), A, '', 'то же'),
        ('can you take three ibuprofens at once', Q('can you take ibuprofens * a'), A, '', 'то же'),
        ('can you take ibuprofenq at once', Q('can you take ibuprofenq * a'), A, 'R12', 'не окончание — поломка'),
        ('can you take d mannose with ibuprofen', Q('can you take d * ibuprofen'), A, '', 'take d — не разорванное «taked»'),
        ('can you take ibuprofen with vitamin d', Q('can you take ibuprofen * d', 'can you take ibuprofen d *', 'can you take ibuprofen d'), A, '', 'vitamin написал Google'),
        ('can you take ibuprofen with vitamin c', Q('can you take ibuprofen * c', 'can you take ibuprofen c *'), A, '', 'то же'),
        ('can you take ibuprofen with vitamin e', Q('can you take ibuprofen e * '), A, '', 'то же'),
        ('can you take ibuprofen with vitamin k', Q('can you take ibuprofen * k '), A, '', 'то же'),
        ('can you take ibuprofen after taking vitamin b', Q('can you take ibuprofen b *'), A, '', 'то же'),
        ('can you take ibuprofen with f', Q('can you take ibuprofen f ', 'can you take ibuprofen * f'), A, 'R1', 'перед буквой служебное слово'),
        ('can you take ibuprofen with g', Q('can you take ibuprofen g *'), A, 'R1', 'то же'),
        ('can you take ibuprofen with r', Q('can you take ibuprofen * r '), A, 'R1', 'то же'),
        ('can you take ibuprofen with n', Q('can you take ibuprofen * n'), A, 'R1', 'то же'),
        ('can you take ibuprofen s', Q('can you take ibuprofen s *'), A, 'R1', 'буква после слова сида'),
        ('how often can you take ibuprofen.l', Q('can you take ibuprofen * l '), A, 'R1', 'буква после слова сида'),
        ('can you take ibuprofen with vitamin z', Q('can you take ibuprofen * z'), dict(types=('TAIL',), subtypes=(160, 579)), 'R1', 'не запрос людей'),
        ('can u take ibuprofen with z pack', Q('cans you take ibuprofen z * '), A, '', 'буква z — не та, на которую указало правило'),
        ('can u take ibuprofen after c section', Q('can uou take ibuprofen * c '), A, '', 'то же'),
        ('can u take ibuprofen and vitamin c together', Q('can uou take ibuprofen * c '), A, '', 'то же'),
        ('can h take ibuprofen and tylenol', Q('can you 7 h take ibuprofen'), A, 'R3', 'опечатка от нашей пробы'),
        ('can l take ibuprofen with statins', Q('can you l take ibuprofen'), A, 'R3', 'опечатка от нашей пробы'),
        ('can j take ibuprofen with naproxen', Q('j * without can you take ibuprofen'), A, 'R3', 'опечатка от нашей пробы'),
        ('can k take ibuprofen', Q('can you k take ibuprofen'), A, 'R3', 'опечатка от нашей пробы'),
    ]), ('what is a heat pump', [
        ('f&p heat pump', Q('f * what is a heat pump', 'f what is a heat pump *'), A, '', 'буквы через &, знак поставил Google'),
        ('f heat pump', Q('f * what is a heat pump', 'f what is a heat pump *'), A, 'R2', 'наша буква перед словом сида'),
        ('e heat pump', Q('e * what is a heat pump', 'e what is a heat pump *'), A, 'R2', 'то же'),
        ('what is a heatpump dryer', Q('what is a heatpump * d'), A, 'R12', 'слитное написание: есть обычное — дубль'),
        ('what is a heat pump dryer', Q('what is a heat pump d'), A, '', 'обычное написание'),
        ('what is a heatpump compressor', Q('what is a heatpump * c'), A, '', 'слитное написание людей, обычного в сырье нет'),
    ]), ('how much does it cost to replace a boiler', [                                      # pre_en_0.10 (п. 16)
        ('how much does it cost to install a vaillant combi boiler', Q('how much does it cost to replace a boiler va'), A, '', 'одно чужое слово — марка'),
        ('boiler vaillant preis', Q('boiler va'), A, 'R4', 'чужих слов два'),
        ('boiler reparatur heidelberg', Q('boiler re'), A, 'R4', 'своих слов меньше трёх'),
    ]), ('car hire no deposit', [
        ('rent car no deposit otopeni', Q('car hiring no deposit o *'), A, '', 'одно чужое слово — место'),
        ('cara deposit bibit', Q('car deposit b'), A, 'R4', 'индонезийский'),
    ]), ('solicitors london', [
        ('j & s law firm london', Q('solicitors londons  j from'), dict(types=(), subtypes=(751,)), '', 'буквы через &, название'),
        ("solicitor's office london", Q("solicitor's london o"), A, 'R12', 'притяжательная форма: есть обычная — дубль'),
        ('solicitors office london', Q('solicitors london o'), A, '', 'обычная форма'),
    ]), ('iphone repair', [
        ('iphone repair c scheme', Q('iphone repair * c ', 'iphone repair c'), A, '', 'слово после буквы написал Google, сид целиком'),
        ('iphone repair w warren', Q('iphone repair w *'), A, '', 'то же'),
        ('iphone repair c', Q('iphone repair c'), A, 'R1', 'после буквы ничего нет'),
        ('iphone repair k', Q('iphone repair k *'), A, 'R1', 'то же'),
        ('iphone repair m', Q('iphone repair m *'), A, 'R1', 'то же'),
        ('iphone repair z', Q('iphone repair z *'), A, 'R1', 'то же'),
    ])]
    bad = total = 0
    for seed, cases in sets:
        toks, bmap = breakage_info(seed)
        F = PreFilterEN(seed, toks, mode='v1', breakage_map=bmap)
        R = {k: rec(q, **kw) for k, q, kw, _e, _n in cases}
        R.setdefault(seed, rec([(seed + ' a', len(seed) + 2)], parsers=('suffix', 'prefix')))
        F.apply_rules(R)
        for k, _q, _kw, exp, note in cases:
            got = R[k]['rule']
            total += 1
            bad += got != exp
            if verbose or got != exp:
                print(f"{'ok ' if got == exp else 'НЕТ'} [запрос людей] «{k}» → {got or 'в работе'} (ожидалось: {exp or 'в работе'}; {note})")
    return bad, total


def main(verbose: bool = False) -> int:
    # bad = total = 0                                      (до pre_en_0.4)
    # bad, total = glue_check(verbose)                     (до pre_en_0.6)
    # bad, total = (x + y for x, y in zip(glue_check(verbose), shard_check(verbose)))      (до pre_en_0.7)
    # bad, total = (sum(x) for x in zip(glue_check(verbose), shard_check(verbose), floor_check(verbose)))      (до pre_en_0.8)
    # bad, total = (sum(x) for x in zip(glue_check(verbose), shard_check(verbose), floor_check(verbose), digit_check(verbose)))      (до pre_en_0.9)
    bad, total = (sum(x) for x in zip(glue_check(verbose), shard_check(verbose), floor_check(verbose), digit_check(verbose), names_check(verbose)))
    for seed, cases in CASES:
        toks, bmap = breakage_info(seed)
        F = PreFilterEN(seed, toks, mode='v1', breakage_map=bmap)
        R = {k: rec(q) for k, q, _e, _n in cases}
        R.setdefault(seed, rec([(seed + ' a', len(seed) + 2)], parsers=('suffix', 'prefix')))
        F.apply_rules(R)
        for k, _q, exp, note in cases:
            x = R.get(k) or next((v for v in R.values() if v.get('original') == k), None)
            got = (x['action'] + ' ' + x['rule']).strip()
            ok = (got == exp) or (exp == 'R12' and x['rule'] == 'R12')
            total += 1
            bad += not ok
            if verbose or not ok:
                print(f"{'ok ' if ok else 'НЕТ'} [{seed}] «{k}» → {got or 'в работе'} (ожидалось: {exp or 'в работе'}; {note})")
    print(f'самопроверка: совпало {total - bad} из {total}')
    return 1 if bad else 0


if __name__ == '__main__':
    raise SystemExit(main(verbose='-v' in sys.argv))
