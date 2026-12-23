"""
l25_selftest_en.py — самопроверка слоя 2.5 английской цепочки (filters/l2_5_filter_en.py, версия 0.2).

Сети не касается: вызовы моделей подменены. Проверяет правило трёх корзин, разбор ответа, возврат оценок
на место после перемешивания, раскладку результата и поведение при сбоях.

Запуск:  python -m parser.l25_selftest_en
"""

import os
import re
import sys
import importlib.util

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, os.path.join(ROOT, rel))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def main() -> int:
    L = _load('l2_5_filter_en', os.path.join('filters', 'l2_5_filter_en.py'))
    ok = bad = 0

    def check(name, cond):
        nonlocal ok, bad
        if cond:
            ok += 1
        else:
            bad += 1
            print('НЕ ПРОШЛО:', name)

    # ── 0. версия 0.10 (23.12.2026): «нет» судьи при слабой оценке парсинга — мусор, двойной ключ — в спорные; инструкция судьи v2 (0.8) ───
    # for ms, ps, want in [(100, 0.95, 'VALID'), (90, 0.62, 'VALID'), (100, 0.61, 'GREY'), (50, 0.95, 'GREY'), (0, 0.31, 'GREY'), (0, 0.95, 'GREY'),
    #                      (10, 0.0, 'GREY'), (None, 0.9, 'GREY')]:                              (0.8–0.9: в мусор L2.5 сам не отправлял)
    #     check(f'0.8: decide({ms}, {ps}) = {want}', L.decide(ms, ps)[0] == want)
    for ms, ps, want, wantd in [(100, 0.95, 'VALID', 'VALID'), (90, 0.62, 'VALID', 'VALID'), (100, 0.61, 'GREY', 'GREY'), (50, 0.95, 'GREY', 'GREY'),
                                (0, 0.31, 'TRASH', 'GREY'), (10, 0.0, 'TRASH', 'GREY'), (0, 0.6999, 'TRASH', 'GREY'), (0, 0.70, 'GREY', 'GREY'),
                                (0, 0.95, 'GREY', 'GREY'), (11, 0.31, 'GREY', 'GREY'), (None, 0.31, 'GREY', 'GREY'), (0, None, 'GREY', 'GREY')]:
        check(f'0.10: decide({ms}, {ps}) = {want}', L.decide(ms, ps)[0] == want)
        check(f'0.10: двойной ключ, decide({ms}, {ps}) = {wantd}', L.decide(ms, ps, double='and')[0] == wantd)
    check('0.10: причина называет связку', 'двойной' in L.decide(0, 0.31, double='after')[1] and 'after' in L.decide(0, 0.31, double='after')[1])
    check('0.10: исключение выключается', L.decide(0, 0.31, L.L2_5JudgeConfig(keep_double=False), double='and')[0] == 'TRASH')
    check('0.8: работает инструкция v2', L.L2_5JudgeConfig().judge_prompt == 'v2' and L.JUDGE_PROMPT == 'v2')
    check('0.8: v1 — прежний текст слово в слово', L.JUDGE_PROMPTS['v1'] == L.SYSTEM_PROMPT_JUDGE_RU)
    d1, d2 = L.JUDGE_PROMPTS['v1'].splitlines(), L.JUDGE_PROMPTS['v2'].splitlines()
    check('0.8: v2 отличается от v1 одной строкой', len(d1) == len(d2) and sum(a != b for a, b in zip(d1, d2)) == 1 and 'строкой справки «Другое»' in L.JUDGE_PROMPTS['v2'])
    # дальше — проверки прежних версий (0.2–0.7): им возвращаются прежние настройки
    _Base = L.L2_5JudgeConfig

    def _cfg07(**kw):
        kw.setdefault('judge_prompt', 'v1')
        kw.setdefault('trash_max_score', 0.70)
        return _Base(**kw)
    L.L2_5JudgeConfig = _cfg07

    # ── 1. правило трёх корзин ──────────────────────────────────────────────────────────────────────
    table = [
        (100, 0.95, 'VALID'), (90, 0.62, 'VALID'), (100, 0.69, 'VALID'),
        (100, 0.6199, 'GREY'), (89, 0.95, 'GREY'), (50, 0.95, 'GREY'), (11, 0.30, 'GREY'),
        (0, 0.69, 'TRASH'), (10, 0.6999, 'TRASH'), (0, 0.31, 'TRASH'),
        (0, 0.70, 'GREY'), (0, 1.0, 'GREY'), (10, 0.70, 'GREY'),
        (None, 0.9, 'GREY'), (100, None, 'GREY'), (0, None, 'GREY'), (None, None, 'GREY'),
    ]
    for ms, ps, want in table:
        check(f'decide({ms}, {ps}) = {want}', L.decide(ms, ps)[0] == want)
    check('причина — непустая строка', all(isinstance(L.decide(m, p)[1], str) and L.decide(m, p)[1] for m, p, _ in table))

    # ── 2. разбор ответа ────────────────────────────────────────────────────────────────────────────
    check('числа через запятую', L._parse_scores('85, 100,0, 40', 4) == [85, 100, 0, 40])
    check('не то число значений — вся пачка без оценки', L._parse_scores('85,100', 3) == [None, None, None])
    check('лишнее значение — вся пачка без оценки', L._parse_scores('1,2,3,4', 3) == [None, None, None])
    check('только первая строка', L._parse_scores('100,0,100\nпояснение, ещё, текст', 3) == [100, 0, 100])
    check('больше 100 — это 100; знак % не мешает', L._parse_scores('120, 5%, 0', 3) == [100, 5, 0])
    check('пустое место — нет оценки', L._parse_scores('100, , 0', 3) == [100, None, 0])
    check('точка с запятой', L._parse_scores('100;0;50', 3) == [100, 0, 50])

    # ── 3. порядок отправки ─────────────────────────────────────────────────────────────────────────
    keys = sorted(f'seed words city{i}' for i in range(57))
    o1, o2 = L._shuffled_order(keys, 'seed words'), L._shuffled_order(keys, 'seed words')
    check('порядок — перестановка', sorted(o1) == list(range(len(keys))))
    check('порядок одинаков при повторе', o1 == o2)
    check('порядок не алфавитный', o1 != list(range(len(keys))))
    check('у другого сида другой порядок', L._shuffled_order(keys, 'other seed') != o1)

    # ── подмена сети ────────────────────────────────────────────────────────────────────────────────
    # seen = {'openai': 0, 'gemini': 0, 'users': [], 'systems': set(), 'fail_batch_with': None, 'card_fail': False, 'qual': 'нет'}   (до 0.6)
    # 'gemini' — счётчик справок (имя осталось с тех пор, когда справку писал Gemini); 'card_calls' — кому ушёл запрос справки
    seen = {'openai': 0, 'gemini': 0, 'users': [], 'systems': set(), 'fail_batch_with': None, 'card_fail': False, 'qual': 'нет',
            'card_calls': []}

    def fake_openai(api_key, system_prompt, user_prompt, timeout, effort, model):
        if system_prompt != L.SYSTEM_PROMPT_JUDGE_RU:          # 0.6: справку пишет модель OpenAI — это запрос справки, не судьи
            seen['card_calls'].append(('openai', model, effort, api_key))
            return fake_gemini(api_key, system_prompt, user_prompt, timeout, effort, model=model)
        seen['openai'] += 1
        seen['users'].append(user_prompt)
        seen['systems'].add(system_prompt)
        ks = re.findall(r'^\d+\. (.+)$', user_prompt, flags=re.M)
        if seen['fail_batch_with'] and any(seen['fail_batch_with'] in k for k in ks):
            raise Exception('OpenAI API error 503 server_error')
        out = []
        for k in ks:
            out.append('0' if 'junk' in k else ('50' if 'doubt' in k else '100'))
        return ', '.join(out), {'prompt_tokens': 400, 'output_tokens': 40, 'thinking_tokens': 60}

    def fake_gemini(api_key, system_prompt, user_prompt, timeout, thinking_level, model='x', schema_n=None):
        seen['gemini'] += 1
        if seen['card_fail']:
            raise Exception('Gemini API error 500')
        # return 'Что ищет человек: услугу.\nТо же самое: город, цена.\nДругое: вакансии.', \      (до 0.5: три строки)
        return 'Что ищет человек: услугу.\nТо же самое: город, цена.\nДругое: вакансии.\nУточнения: ' + seen['qual'], \
            {'prompt_tokens': 300, 'output_tokens': 60, 'thinking_tokens': 700}

    def fake_gemini_call(api_key, system_prompt, user_prompt, timeout, thinking_level, model='x', schema_n=None):
        seen['card_calls'].append(('gemini', model, thinking_level, api_key))
        return fake_gemini(api_key, system_prompt, user_prompt, timeout, thinking_level, model=model, schema_n=schema_n)

    # L._call_openai, L._call_gemini = fake_openai, fake_gemini                                 (до 0.6)
    L._call_openai, L._call_gemini = fake_openai, fake_gemini_call
    L.time.sleep = lambda s: None                               # повторы без ожидания
    os.environ['OPENAI_API_KEY'], os.environ['GEMINI_API_KEY'] = 'test-openai', 'test-gemini'
    seed = 'seed words'

    # ── 4. оценки возвращаются на место ─────────────────────────────────────────────────────────────
    ks = sorted([f'seed words ok {i}' for i in range(30)] + [f'seed words junk {i}' for i in range(20)]
                + [f'seed words doubt {i}' for i in range(7)])
    scores, st = L.judge_keys(ks, seed, 'Справка о SEED:\nстрока')
    want = [0 if 'junk' in k else (50 if 'doubt' in k else 100) for k in ks]
    check('оценки стоят у своих ключей', scores == want)
    check('пачек 3, отказов нет', st['batches'] == 3 and st['failed_batches'] == 0)
    check('расход посчитан', abs(st['cost_usd'] - (3 * 400 / 1e6 * 0.10 + 3 * 100 / 1e6 * 0.50)) < 1e-9)
    u = seen['users'][0]
    check('справка стоит сразу после строки SEED', f'SEED: "{seed}"\nСправка о SEED:\nстрока' in u)
    check('в сообщении просьба об оценке 0–100', 'числами от 0 до 100' in u and 'только 1 или 0' not in u)
    check('ключи в сообщении перемешаны', re.findall(r'^\d+\. (.+)$', u, flags=re.M) != ks[:20])
    check('инструкция одна — судейская', seen['systems'] == {L.SYSTEM_PROMPT_JUDGE_RU})

    # ── 5. раскладка результата ─────────────────────────────────────────────────────────────────────
    def fresh():
        kw = [{'keyword': 'seed words ok live', 'f': 0.95}, {'keyword': 'seed words ok border', 'pre': {'f': 0.62}},
              {'keyword': 'seed words ok low', 'f': 0.50}, 'seed words ok string',
              {'keyword': 'seed words junk low', 'f': 0.69}, {'keyword': 'seed words junk live', 'f': 0.90},
              {'keyword': 'seed words doubt', 'f': 0.95}, {'keyword': 'seed words ok nofscore'}]
        return {'keywords': kw, 'keywords_grey': ['old grey'], 'anchors': [{'keyword': 'old trash', 'anchor_reason': 'X'}]}
    card = {'ok': True, 'text': 'Справка о SEED:\nа\nб\nв', 'model': 'm', 'sec': 5.0, 'cost_usd': 0.003}
    seen['gemini'] = 0
    r = L.apply_l2_5_filter_en(fresh(), seed, card=card, parse_scores={'seed words ok string': 0.80})
    val = [L._extract_keyword_string(x) for x in r['keywords']]
    grey = [L._extract_keyword_string(x) for x in r['keywords_grey']]
    trash = [x['keyword'] for x in r['anchors']]
    check('валид: живой, граничный и строка с оценкой из словаря',
          val == ['seed words ok live', 'seed words ok border', 'seed words ok string'])
    check('спорные: прежние + низкая оценка парсинга + «нет» у живого + сомнение + без оценки парсинга',
          grey == ['old grey', 'seed words ok low', 'seed words junk live', 'seed words doubt', 'seed words ok nofscore'])
    check('мусор: прежний + «нет» при низкой оценке парсинга', trash == ['old trash', 'seed words junk low'])
    check('пометка мусора', r['anchors'][-1]['anchor_reason'] == 'L2_5_TRASH' and r['anchors'][-1]['l2_5']['model_score'] == 0)
    check('ключ-словарь переходит в спорные целиком', {'keyword': 'seed words ok low', 'f': 0.50} in r['keywords_grey'])
    check('след на каждый ключ', len(r['_l2_5_trace']) == 8 and all('reason' in t for t in r['_l2_5_trace']))
    s = r['l2_5_stats']
    check('счётчики корзин', (s['l2_5_valid'], s['l2_5_grey'], s['l2_5_trash']) == (3, 4, 1) and s['input_valid'] == 8)
    check('готовая справка: сильная модель не вызывалась', seen['gemini'] == 0 and s['card']['inline'] is False)
    check('общий расход = судья + справка', abs(s['cost_total_usd'] - (s['cost_usd'] + 0.003)) < 1e-9)
    check('версия и границы в статистике', s['build'] == L.L25_EN_BUILD and s['bounds']['valid_min_score'] == L.VALID_MIN_SCORE)

    # справка не передана — делается на месте
    seen['gemini'] = 0
    seen['users'].clear()
    r = L.apply_l2_5_filter_en(fresh(), seed, parse_scores={'seed words ok string': 0.80})
    check('без готовой справки — один вызов сильной модели', seen['gemini'] == 1 and r['l2_5_stats']['card']['inline'] is True)
    check('справка, сделанная на месте, попала в сообщение', 'Справка о SEED:\nЧто ищет человек: услугу.' in seen['users'][0])

    # справка не получилась — фильтр работает без неё
    seen['card_fail'] = True
    seen['users'].clear()
    r = L.apply_l2_5_filter_en(fresh(), seed, parse_scores={'seed words ok string': 0.80})
    seen['card_fail'] = False
    check('сбой справки: фильтр отработал без неё', r['l2_5_stats']['card']['ok'] is False
          and 'Справка о SEED' not in seen['users'][0] and r['l2_5_stats']['l2_5_valid'] == 3)

    # сбой пачки — ключи без оценки идут в спорные, не в валид и не в мусор
    seen['fail_batch_with'] = 'junk low'
    r = L.apply_l2_5_filter_en(fresh(), seed, card=card, parse_scores={'seed words ok string': 0.80})
    seen['fail_batch_with'] = None
    check('сбой пачки: в валиде и в мусоре пусто, всё в спорных',
          r['keywords'] == [] and len(r['anchors']) == 1 and len(r['keywords_grey']) == 9
          and r['l2_5_stats']['l2_5_no_score'] == 8 and r['l2_5_stats']['failed_batches'] == 1)

    # нет ключа OpenAI — результат не меняется
    os.environ['OPENAI_API_KEY'] = ''
    src = fresh()
    r = L.apply_l2_5_filter_en(src, seed, card=card)
    os.environ['OPENAI_API_KEY'] = 'test-openai'
    check('нет ключа OpenAI: фильтр пропущен', r['l2_5_stats'].get('error') == 'no_api_key' and len(r['keywords']) == 8)

    # ни одной оценки парсинга — результат не меняется
    r = L.apply_l2_5_filter_en({'keywords': ['a b', 'c d']}, seed, card=card)
    check('нет оценок парсинга: фильтр пропущен', r['l2_5_stats'].get('error') == 'no_parse_scores' and r['keywords'] == ['a b', 'c d'])

    # выключен и пустой вход
    check('выключен — без изменений', L.apply_l2_5_filter_en({'keywords': ['a']}, seed, enable_l2_5=False) == {'keywords': ['a']})
    r = L.apply_l2_5_filter_en({'keywords': []}, seed, card=card)
    check('пустой вход', r['l2_5_stats']['input_valid'] == 0 and r['_l2_5_trace'] == [])

    # ── 6. справки на несколько сидов ───────────────────────────────────────────────────────────────
    seen['gemini'] = 0
    cards = L.make_seed_cards(['seed a', 'seed b', 'seed a', 'seed c'])
    check('справки сразу на все поиски, без повторов', list(cards) == ['seed a', 'seed b', 'seed c'] and seen['gemini'] == 3
          and all(c['ok'] and c['text'].startswith('Справка о SEED:\n') and c['text'].count('\n') == 3 for c in cards.values()))
    # check('расход справки посчитан', abs(cards['seed a']['cost_usd'] - (300 / 1e6 * 0.75 + 760 / 1e6 * 3.75)) < 1e-9)   (до 0.6)
    check('расход справки посчитан по ценам Astra', abs(cards['seed a']['cost_usd'] - (300 / 1e6 * 8.00 + 760 / 1e6 * 40.00)) < 1e-9)
    seen['card_fail'] = True
    c = L.make_seed_card('seed a')
    seen['card_fail'] = False
    check('сбой справки не бросает исключение', c['ok'] is False and c['text'] == '' and c['error'])
    # os.environ['GEMINI_API_KEY'] = ''                                                           (до 0.6)
    # check('нет ключа Gemini: справки нет', L.make_seed_card('seed a')['error'] == 'no_api_key')
    # os.environ['GEMINI_API_KEY'] = 'test-gemini'
    # 0.6: автор справки — GPT-6.3 Astra, ключ OpenAI
    check('автор справки — GPT-6.3 Astra, уровень low', L.CARD_MODEL == 'gpt-6.3-astra' and L.CARD_THINKING == 'low'
          and L.L2_5JudgeConfig().card_model == 'gpt-6.3-astra' and L.L2_5JudgeConfig().card_thinking == 'low')
    seen['card_calls'].clear()
    c = L.make_seed_card('seed a')
    check('запрос справки уходит в OpenAI: модель, уровень и ключ OpenAI',
          c['ok'] and c['model'] == 'gpt-6.3-astra' and seen['card_calls'] == [('openai', 'gpt-6.3-astra', 'low', 'test-openai')])
    os.environ['GEMINI_API_KEY'] = ''
    check('ключ Gemini для справки больше не нужен', L.make_seed_card('seed a')['ok'] is True)
    os.environ['GEMINI_API_KEY'] = 'test-gemini'
    os.environ['OPENAI_API_KEY'] = ''
    check('нет ключа OpenAI: справки нет', L.make_seed_card('seed a')['error'] == 'no_api_key')
    os.environ['OPENAI_API_KEY'] = 'test-openai'
    seen['card_calls'].clear()
    r = L.apply_l2_5_filter_en({'keywords': [{'keyword': 'seed words ok live', 'f': 0.95}]}, seed)
    check('фильтр без готовой справки берёт для неё ключ OpenAI',
          seen['card_calls'] == [('openai', 'gpt-6.3-astra', 'low', 'test-openai')] and len(r['keywords']) == 1)
    # откат: прежний автор Gemini 3.8 Flash по-прежнему доступен
    seen['card_calls'].clear()
    c = L.make_seed_card('seed a', model='gemini-3.8-flash', thinking='medium')
    check('прежний автор (Gemini) доступен: свой вызов, свой ключ, свои цены',
          c['ok'] and seen['card_calls'] == [('gemini', 'gemini-3.8-flash', 'medium', 'test-gemini')]
          and abs(c['cost_usd'] - (300 / 1e6 * 0.75 + 760 / 1e6 * 3.75)) < 1e-9)
    seen['card_calls'].clear()
    r = L.apply_l2_5_filter_en({'keywords': [{'keyword': 'seed words ok live', 'f': 0.95}]}, seed,
                               config=L.L2_5JudgeConfig(card_model='gemini-3.8-flash', card_thinking='medium'))
    check('фильтр с автором Gemini берёт ключ Gemini', seen['card_calls'] == [('gemini', 'gemini-3.8-flash', 'medium', 'test-gemini')])
    os.environ['GEMINI_API_KEY'] = ''
    check('автор Gemini без ключа Gemini: справки нет',
          L.make_seed_card('seed a', model='gemini-3.8-flash', thinking='medium')['error'] == 'no_api_key')
    os.environ['GEMINI_API_KEY'] = 'test-gemini'
    check('пустой список сидов', L.make_seed_cards([]) == {})

    # ── 7. тексты совпадают со стендом ──────────────────────────────────────────────────────────────
    try:
        H = _load('l25_cmp_en_for_test', os.path.join('parser', 'l25_cmp_en.py'))
        check('инструкция судьи = текст стенда', L.SYSTEM_PROMPT_JUDGE_RU == H.score_prompt(H.candidates(L)['obj+sep']))
        # check('запрос справки = текст стенда', L.CARD_SYSTEM_RU == H.CARD_SYSTEM_V2)                (до 0.3)
        check('прежний запрос справки = текст стенда', L.CARD_SYSTEM_RU_V2 == H.CARD_SYSTEM_V2)
        kk = sorted(f'k {i}' for i in range(40))
        check('порядок отправки = порядок стенда', L._shuffled_order(kk, seed) == H.shuffled_order(kk, seed, 1))
    except FileNotFoundError:
        pass
    # до 0.5 здесь сверялись строки, добавленные в запрос справки в 0.3 и 0.4; тексты 0.3 и 0.4 сохранены для отката
    check('текст 0.3 сохранён', L.CARD_SYSTEM_RU_V3.replace(L.CARD_NO_NARROW_LINE + '\n', '') == L.CARD_SYSTEM_RU_V2)
    check('текст 0.4 сохранён', L.CARD_SYSTEM_RU_V4.replace(L.CARD_QUALIFIER_LINE + '\n', '') == L.CARD_SYSTEM_RU_V3)
    c5 = L.CARD_SYSTEM_RU
    check('запрос справки 0.5: строка «Не сужай SEED» есть, строки 0.4 нет', L.CARD_NO_NARROW_LINE in c5 and L.CARD_QUALIFIER_LINE not in c5)
    check('запрос справки 0.5: четыре строки, четвёртая — уточнения', 'ровно четыре строки' in c5 and 'ровно три строки' not in c5
          and c5.count(L.CARD_QUAL_SPEC) == 1 and c5.index('Другое: <') < c5.index(L.CARD_QUAL_SPEC))
    d5 = [x for x in c5.splitlines() if x not in L.CARD_SYSTEM_RU_V3.splitlines()]
    check('запрос справки 0.5 отличается от 0.3 тремя строками', len(d5) == 3 and L.CARD_QUAL_SPEC in d5)

    # ── 8. уточнения сида (0.5) ─────────────────────────────────────────────────────────────────────
    for a, b in (('deposit', 'deposits'), ('deposit', 'deposited'), ('mobile', 'mobiles'), ('price', 'prices'), ('price', 'pricing'),
                 ('women', 'womens'), ('delivery', 'deliveries'), ('cheap', 'cheapest'), ('hour', 'hours')):
        check(f'одна основа: {a} / {b}', L._stem(a) == L._stem(b))
    check('разные слова — разные основы', len({L._stem(x) for x in ('deposit', 'mobile', 'price', 'credit', 'card', 'hire', 'rental')}) == 7)
    Q = ['no deposit']
    for k, want in (('car hire no deposit dublin', None), ('car hire without deposit', None), ('car rental zero deposits', None),
                    ('deposit free car hire', None), ('car hire dublin', 'no deposit'), ('car hire no credit card', 'no deposit')):
        check(f'уточнение в ключе: {k}', L.missing_qualifier(k, Q) == want)
    check('нет уточнений — ничего не проверяется', L.missing_qualifier('car hire dublin', []) is None)
    check('два уточнения: нет второго', L.missing_qualifier('cheap car hire', ['cheap', 'no deposit']) == 'no deposit')
    check("women's: апостроф и слитное написание", L.missing_qualifier("best women's running shoes", ['women s']) is None
          and L.missing_qualifier('best womens running shoes', ['women s']) is None
          and L.missing_qualifier('best running shoes', ['women s']) == 'women s')
    check('короткое уточнение проверяется целиком', L.missing_qualifier('new cars dublin', ['new']) is None
          and L.missing_qualifier('cars dublin', ['new']) == 'new')
    # 0.9: «how much …» — уточнение о цене
    check('«how much» заменяет price и cost', L.missing_qualifier('how much is rtx 3060', ['price']) is None
          and L.missing_qualifier('how much to replace a boiler', ['cost']) is None and L.missing_qualifier('rtx 3060 how much', ['price']) is None)
    check('«how much» не заменяет другое уточнение и не читается по частям', L.missing_qualifier('how much is car hire', ['no deposit']) == 'no deposit'
          and L.missing_qualifier('how to get much from rtx 3060', ['price']) == 'price' and L.missing_qualifier('is rtx 3060 worth it', ['price']) == 'price')
    check('разбор строки уточнений', L._parse_qualifiers('Уточнения: no deposit, cheap, «car»', 'car hire no deposit') == (['no deposit', 'car'], ['cheap']))
    check('«нет» — пустой список', L._parse_qualifiers('Уточнения: нет.', 'iphone repair') == ([], [])
          and L._parse_qualifiers(None, 'iphone repair') == ([], []) and L._parse_qualifiers('Уточнения:', 'x') == ([], []))
    check('слово не из сида отбрасывается', L._parse_qualifiers('Уточнения: emergency', 'mobile tyre fitting near me') == ([], ['emergency']))
    check('решение: уточнения нет — в спорные, не в валид', L.decide(100, 0.95, None, 'no deposit')[0] == 'GREY'
          and 'no deposit' in L.decide(100, 0.95, None, 'no deposit')[1])
    check('решение: уточнение на мусор и спорные не влияет', L.decide(0, 0.30, None, 'no deposit')[0] == 'TRASH'
          and L.decide(100, 0.50, None, 'no deposit')[0] == 'GREY' and L.decide(0, 0.95, None, 'no deposit')[0] == 'GREY'
          and L.decide(100, 0.95, None, None)[0] == 'VALID')
    seen['qual'] = 'no deposit, emergency'
    cq = L.make_seed_card('car hire no deposit')
    check('справка: уточнения разобраны, судье идут только три строки', cq['ok'] and cq['qualifiers'] == ['no deposit']
          and cq['qualifiers_dropped'] == ['emergency'] and 'Уточнения' not in cq['text'] and cq['text'].count('\n') == 3)
    src = {'keywords': [{'keyword': 'car hire no deposit ok', 'f': 0.9}, {'keyword': 'car hire ok dublin', 'f': 0.9},
                        {'keyword': 'car hire junk dublin', 'f': 0.3}, {'keyword': 'car hire without deposits ok', 'f': 0.9}]}
    r = L.apply_l2_5_filter_en(src, 'car hire no deposit', card=cq)
    check('раскладка с уточнением: без него — в спорные, мусор — в мусор',
          [L._extract_keyword_string(x) for x in r['keywords']] == ['car hire no deposit ok', 'car hire without deposits ok']
          and [L._extract_keyword_string(x) for x in r['keywords_grey']] == ['car hire ok dublin']
          and [x['keyword'] for x in r['anchors']] == ['car hire junk dublin'])
    st = r['l2_5_stats']
    check('счётчики уточнений', st['qualifiers'] == ['no deposit'] and st['l2_5_no_qualifier'] == 2 and st['l2_5_held_by_qualifier'] == 1)
    check('след: какое уточнение не найдено', [t.get('qualifier_missing') for t in r['_l2_5_trace']] == [None, 'no deposit', 'no deposit', None])
    cfg_off = L.L2_5JudgeConfig(check_qualifiers=False)
    src = {'keywords': [{'keyword': 'car hire ok dublin', 'f': 0.9}]}
    r = L.apply_l2_5_filter_en(src, 'car hire no deposit', card=cq, config=cfg_off)
    check('проверку уточнений можно выключить', len(r['keywords']) == 1 and r['l2_5_stats']['qualifiers'] == [])
    r = L.apply_l2_5_filter_en({'keywords': [{'keyword': 'car hire ok dublin', 'f': 0.9}]}, 'car hire no deposit',
                               card={'ok': True, 'text': 'Справка о SEED:\nа\nб\nв', 'cost_usd': 0.0})
    check('справка без списка уточнений (старая) — проверки нет', len(r['keywords']) == 1)
    # ── 0.7: то же условие другими словами (пометка L1.5) ────────────────────────────────────────────
    def src7():
        return {'keywords': [{'keyword': 'car hire no credit card ok', 'f': 0.9}, {'keyword': 'car hire ok kildare', 'f': 0.9},
                             {'keyword': 'car hire no credit card junk', 'f': 0.3}, {'keyword': 'car hire no deposit ok', 'f': 0.9}],
                '_l1_5_diag': [{'keyword': 'car hire no credit card ok', 'diag': {'condition_zone': 'same'}},
                               {'keyword': 'car hire no credit card junk', 'diag': {'condition_zone': 'same'}},
                               {'keyword': 'car hire ok kildare', 'diag': {'condition_zone': 'near'}}]}
    r = L.apply_l2_5_filter_en(src7(), 'car hire no deposit', card=cq)
    # check('0.7: то же условие — судья «да» → валид; середина — в спорные; судья «нет» → мусор',      (первая редакция 0.7)
    #       ... and [x['keyword'] for x in r['anchors']] == ['car hire no credit card junk'])
    check('0.7: то же условие — судья «да» → валид; судья «нет» → спорные, не мусор; середина — в спорные',
          [L._extract_keyword_string(x) for x in r['keywords']] == ['car hire no credit card ok', 'car hire no deposit ok']
          and sorted(L._extract_keyword_string(x) for x in r['keywords_grey']) == ['car hire no credit card junk', 'car hire ok kildare']
          and [x['keyword'] for x in r['anchors']] == [])
    check('0.7: правило раскладки с пометкой', L.decide(0, 0.30, None, None, same_condition=True)[0] == 'GREY'
          and L.decide(0, 0.30, None, None)[0] == 'TRASH' and L.decide(100, 0.95, None, None, same_condition=True)[0] == 'VALID'
          and L.decide(100, 0.50, None, None, same_condition=True)[0] == 'GREY' and L.decide(50, 0.95, None, None, same_condition=True)[0] == 'GREY')
    check('0.7: счётчик и след', r['l2_5_stats']['l2_5_same_condition'] == 2 and r['l2_5_stats']['l2_5_no_qualifier'] == 1
          and [t.get('qualifier_same_condition') for t in r['_l2_5_trace']] == [True, None, True, None]
          and [t.get('qualifier_missing') for t in r['_l2_5_trace']] == [None, 'no deposit', None, None])
    r = L.apply_l2_5_filter_en(src7(), 'car hire no deposit', card=cq, condition_same=['Car hire  no credit card OK'])
    check('0.7: пометки можно передать списком — тогда записи L1.5 не читаются',
          [L._extract_keyword_string(x) for x in r['keywords']] == ['car hire no credit card ok', 'car hire no deposit ok']
          and r['l2_5_stats']['l2_5_same_condition'] == 1 and r['l2_5_stats']['l2_5_no_qualifier'] == 2
          and [x['keyword'] for x in r['anchors']] == ['car hire no credit card junk'])     # судья «нет» и низкая оценка парсинга — мусор и без пометки
    r = L.apply_l2_5_filter_en(src7(), 'car hire no deposit', card=cq, config=L.L2_5JudgeConfig(accept_same_condition=False))
    check('0.7: пометку можно выключить — как в 0.6', [L._extract_keyword_string(x) for x in r['keywords']] == ['car hire no deposit ok']
          and r['l2_5_stats']['l2_5_same_condition'] == 0)
    r = L.apply_l2_5_filter_en({'keywords': [{'keyword': 'car hire no deposit ok', 'f': 0.9}],
                                '_l1_5_diag': [{'keyword': 'car hire no deposit ok', 'diag': {'condition_zone': 'same'}}]},
                               'car hire no deposit', card=cq)
    check('0.7: ключу со словом-уточнением пометка ничего не меняет', len(r['keywords']) == 1 and r['l2_5_stats']['l2_5_same_condition'] == 0)
    # L1.5 и L2.5 считают наличие уточнения одинаково
    try:
        L15 = _load('l1_5_filter_en_for_l25_test', os.path.join('filters', 'l1_5_filter_en.py'))
        pairs = [('car hire without deposits', 'no deposit'), ('car hire no credit card', 'no deposit'), ('best womens running shoes', 'women s'),
                 ('best ladies runners', 'women s'), ('tyre fitting dublin', 'mobile'), ('mobiles tyre fitters', 'mobile'), ('rtx 3060 pricing', 'price'),
                 ('best women s running shoe', 'running'), ('best women s runners', 'running'), ('deposit free car hire', 'no deposit')]
        check('L1.5 и L2.5 одинаково решают, есть ли уточнение в ключе',
              all(L15.qualifier_missing(k, q) == bool(L.missing_qualifier(k, [q])) for k, q in pairs)
              and all(L15._cond_stem(w) == L._stem(w) for w in 'deposits pricing women running runners fitting cheapest hire price ladies'.split()))
    # except Exception as e:
    #     check(f'L1.5 загружается для сверки ({type(e).__name__}: {e})', False)
    except ImportError as e:
        # L1.5 тянет за собой L0 и его библиотеки (wordfreq); в окружении сервиса их нет — там сверка не делается,
        # она же стоит в самопроверке L1.5 (parser/l15_selftest_en.py), которая идёт в своём окружении
        print(f"сверка с L1.5 пропущена: {type(e).__name__}: {e}")

    seen['qual'] = 'нет'
    got = {}
    # L._call_gemini = lambda api_key, system_prompt, *a, **k: (got.update(sys=system_prompt) or fake_gemini(api_key, system_prompt, *a, **k))   (до 0.6)
    L._call_openai = lambda api_key, system_prompt, *a, **k: (got.update(sys=system_prompt) or fake_openai(api_key, system_prompt, *a, **k))
    L.make_seed_card('seed a')
    check('справка пишется по текущему запросу', got.get('sys') == L.CARD_SYSTEM_RU)
    L.make_seed_card('seed a', system_prompt=L.CARD_SYSTEM_RU_V2)
    check('запрос справки можно подменить (для сверок)', got.get('sys') == L.CARD_SYSTEM_RU_V2)
    check('прежняя функция 0.1 на месте', callable(getattr(L, 'apply_l2_5_filter_en_v01', None)))
    check('русская инструкция V3.2 не тронута', L.SYSTEM_PROMPT_RU.startswith('Проверь список ключевых слов. Дан SEED.')
          and 'вынеси вердикт: 1 (валид) или 0 (невалид)' in L.SYSTEM_PROMPT_RU)

    # 0.8–0.9 целиком: «нет» судьи при низкой оценке парсинга — в спорные, запрос уходит с инструкцией v2
    # 0.10 целиком: то же «нет» — в мусор; двойной ключ — в спорные; пометка берётся из аргумента или из записей L0
    L.L2_5JudgeConfig = _Base
    sys_seen = set()

    def fake8(api_key, system_prompt, user_prompt, timeout, effort, model):
        sys_seen.add(system_prompt)
        return ', '.join('0' if 'junk' in k else '100' for k in re.findall(r'^\d+\. (.+)$', user_prompt, flags=re.M)), \
            {'prompt_tokens': 1, 'output_tokens': 1, 'thinking_tokens': 0}
    L._call_openai = fake8
    r = L.apply_l2_5_filter_en({'keywords': [{'keyword': 'seed words junk low', 'f': 0.31}, {'keyword': 'seed words ok', 'f': 0.9}]}, seed, card=card)
    # check('0.8: низкая оценка и «нет» судьи — спорный, не мусор', [x['keyword'] for x in r['keywords_grey']] == ['seed words junk low'] and r['anchors'] == []
    #       and [x['keyword'] for x in r['keywords']] == ['seed words ok'] and sys_seen == {L.JUDGE_PROMPTS['v2']})          (до 0.10)
    check('0.10: низкая оценка и «нет» судьи — мусор', r['keywords_grey'] == [] and [x['keyword'] for x in r['anchors']] == ['seed words junk low']
          and [x['keyword'] for x in r['keywords']] == ['seed words ok'] and sys_seen == {L.JUDGE_PROMPTS['v2']} and r['l2_5_stats']['l2_5_double_saved'] == 0)
    three = lambda: {'keywords': [{'keyword': 'seed and junk words', 'f': 0.31}, {'keyword': 'seed words junk low', 'f': 0.31}, {'keyword': 'junk and seed words', 'f': 0.9}]}
    r = L.apply_l2_5_filter_en(three(), seed, card=card, double_keys={'seed and junk words': 'and', 'junk and seed words': 'and'})
    tr = {t['keyword']: t for t in r['_l2_5_trace']}
    check('0.10: двойной ключ — в спорных, обычный — в мусоре', [x['keyword'] for x in r['keywords_grey']] == ['seed and junk words', 'junk and seed words']
          and [x['keyword'] for x in r['anchors']] == ['seed words junk low'])
    check('0.10: спасённым считается только тот, что ушёл бы в мусор', r['l2_5_stats']['l2_5_double_saved'] == 1 and tr['seed and junk words'].get('double_saved') is True
          and 'double_saved' not in tr['junk and seed words'] and tr['junk and seed words'].get('double') == 'and' and 'double' not in tr['seed words junk low'])
    r = L.apply_l2_5_filter_en({**three(), '_l0_trace': [{'keyword': 'seed and junk words', 'double': 'and'}, {'keyword': 'seed words junk low', 'double': None}]}, seed, card=card)
    check('0.10: пометка читается из записей L0', [x['keyword'] for x in r['keywords_grey']] == ['seed and junk words', 'junk and seed words'] and r['l2_5_stats']['l2_5_double_saved'] == 1)

    print(f"самопроверка L2.5 EN ({L.L25_EN_BUILD}): пройдено {ok} из {ok + bad}")
    return 0 if bad == 0 else 1


if __name__ == '__main__':
    sys.exit(main())
