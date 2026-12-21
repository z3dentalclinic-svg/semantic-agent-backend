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
    seen = {'openai': 0, 'gemini': 0, 'users': [], 'systems': set(), 'fail_batch_with': None, 'card_fail': False}

    def fake_openai(api_key, system_prompt, user_prompt, timeout, effort, model):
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
        return 'Что ищет человек: услугу.\nТо же самое: город, цена.\nДругое: вакансии.', \
            {'prompt_tokens': 300, 'output_tokens': 60, 'thinking_tokens': 700}

    L._call_openai, L._call_gemini = fake_openai, fake_gemini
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
    check('расход справки посчитан', abs(cards['seed a']['cost_usd'] - (300 / 1e6 * 0.75 + 760 / 1e6 * 3.75)) < 1e-9)
    seen['card_fail'] = True
    c = L.make_seed_card('seed a')
    seen['card_fail'] = False
    check('сбой справки не бросает исключение', c['ok'] is False and c['text'] == '' and c['error'])
    os.environ['GEMINI_API_KEY'] = ''
    check('нет ключа Gemini: справки нет', L.make_seed_card('seed a')['error'] == 'no_api_key')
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
    # до 0.4 проверялась одна добавленная строка («Не сужай SEED…»); с 0.4 строк две
    new_lines = [x for x in L.CARD_SYSTEM_RU.splitlines() if x not in L.CARD_SYSTEM_RU_V2.splitlines()]
    check('запрос справки 0.4 = прежний + две строки', new_lines == [L.CARD_NO_NARROW_LINE, L.CARD_QUALIFIER_LINE]
          and len(L.CARD_SYSTEM_RU.splitlines()) == len(L.CARD_SYSTEM_RU_V2.splitlines()) + 2
          and L.CARD_SYSTEM_RU.replace(L.CARD_NO_NARROW_LINE + '\n', '').replace(L.CARD_QUALIFIER_LINE + '\n', '') == L.CARD_SYSTEM_RU_V2)
    check('текст 0.3 сохранён для отката', L.CARD_SYSTEM_RU.replace(L.CARD_QUALIFIER_LINE + '\n', '') == L.CARD_SYSTEM_RU_V3)
    got = {}
    L._call_gemini = lambda api_key, system_prompt, *a, **k: (got.update(sys=system_prompt) or fake_gemini(api_key, system_prompt, *a, **k))
    L.make_seed_card('seed a')
    check('справка пишется по текущему запросу', got.get('sys') == L.CARD_SYSTEM_RU)
    L.make_seed_card('seed a', system_prompt=L.CARD_SYSTEM_RU_V2)
    check('запрос справки можно подменить (для сверок)', got.get('sys') == L.CARD_SYSTEM_RU_V2)
    check('прежняя функция 0.1 на месте', callable(getattr(L, 'apply_l2_5_filter_en_v01', None)))
    check('русская инструкция V3.2 не тронута', L.SYSTEM_PROMPT_RU.startswith('Проверь список ключевых слов. Дан SEED.')
          and 'вынеси вердикт: 1 (валид) или 0 (невалид)' in L.SYSTEM_PROMPT_RU)

    print(f"самопроверка L2.5 EN ({L.L25_EN_BUILD}): пройдено {ok} из {ok + bad}")
    return 0 if bad == 0 else 1


if __name__ == '__main__':
    sys.exit(main())
