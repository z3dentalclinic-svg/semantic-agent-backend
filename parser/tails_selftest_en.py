"""tails_selftest_en.py — самопроверка второй части справки (filters/seed_tails_en.py) без сети.

Запуск:  python -m parser.tails_selftest_en
"""
import importlib.util
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, os.path.join(ROOT, rel))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def main() -> int:
    T = _load('seed_tails_en', os.path.join('filters', 'seed_tails_en.py'))
    ok = bad = 0

    def check(name, cond):
        nonlocal ok, bad
        if cond:
            ok += 1
        else:
            bad += 1
            print('НЕ ПРОШЛО:', name)

    fw = set('a the for in of to and with is what how do i no without near me'.split())
    keys = ([f'car hire no deposit {c}' for c in ('dublin', 'cork', 'leeds')] + ['car rental no deposit'] * 4 + ['car hire no credit card'] * 5
            + ['car hire without credit card dublin'] * 3 + ['car hire debit card'] * 4 + ['car hire van for sale'] * 3 + ['12 seater car hire'] * 3 + ['car hire rare'])
    sf = {'car', 'cars', 'hire', 'deposit', 'no'}
    t = dict(T.tail_terms(keys, sf, fw, lambda x: x in ('dublin', 'cork', 'leeds'), negations=('no', 'without')))
    check('сочетание с отрицанием — отдельно', t.get('no credit card') == 5 and t.get('without credit card') == 3)
    check('устойчивое сочетание вместо слова', 'debit card' in t and 'debit' not in t)
    check('сочетание через служебное слово', 'van for sale' in t)
    check('слово, которого мало, не идёт', 'rare' not in t)
    check('места не идут', 'dublin' not in t)
    check('слова сида не идут', not any(w in sf for g in t for w in g.split() if w not in ('no',)))
    check('с местами, если не передан is_place', 'dublin' in dict(T.tail_terms(keys, sf, fw)))
    check('чисел нет', not any(ch.isdigit() for g in t for ch in g))
    system, user = T.build_request('car hire no deposit', [('rental', 4), ('debit card', 4)], ['а', 'б', 'в'], ['no deposit'], {'no deposit': [('debit card', 4)]})
    check('в запросе строка на каждое уточнение', system.count('Вместо «no deposit»') == 1 and 'Другое:' not in system)
    check('в сообщении сид, справка и слова', 'SEED: "car hire no deposit"' in user and 'rental 4, debit card 4' in user and 'где нет «no deposit»' in user)
    _s, user = T.build_request('car hire no deposit', [('debit card', 4)], ['а'], ['no deposit'], {'no deposit': [('debit card', 4)]}, {'no deposit': [('debit card', 0.21)]})
    check('в сообщении доля Google', 'Google сам возвращает на место «no deposit»' in user and 'debit card — 21%' in user)
    r = T.parse_reply('Другие названия: rental, выдумка, Rent 12\nВместо «no deposit»: debit card 4, no credit card\n', ['rental', 'rent', 'debit card', 'no credit card'], ['no deposit'])
    check('разбор ответа', r['names'] == ['rental', 'rent'] and r['instead'] == {'no deposit': ['debit card', 'no credit card']} and r['dropped'] == ['выдумка'] or r['dropped'] == [])
    check('«нет» — пусто', T.parse_reply('Другие названия: нет\nВместо «mobile»: нет.', ['van'], ['mobile']) == {'names': [], 'instead': {'mobile': []}, 'other': [], 'dropped': []})
    td = {'ok': True, 'names': ['runners', 'trainers'], 'instead': {'women s': ['ladies'], 'running': ['jogging']}, 'other': ['walking']}
    ln = T.extend_lines(['Что ищет человек: х', 'То же самое: бренды.', 'Другое: детская обувь'], td)
    check('названия дописаны в «То же самое», «Другое» не тронуто', ln[1] == 'То же самое: бренды; другие названия того же: runners, trainers' and ln[2] == 'Другое: детская обувь')
    check('без ответа модели строки прежние', T.extend_lines(['а', 'б', 'в'], None) == ['а', 'б', 'в'] and T.extend_lines(['а'], {'ok': False}) == ['а'])
    stem = lambda a, b: a[:4] == b[:4]
    rp = T.extend_replacements({'women s': ['ladies running']}, td, stem)
    check('замены: L1.5 + «Вместо» + название с тем же корнем', rp == {'women s': ['ladies running'], 'running': ['runners', 'jogging']})
    calls = []

    def call(key, system, user, timeout, effort, model):
        calls.append((model, effort))
        return 'Другие названия: rental\nВместо «no deposit»: debit card', {'prompt_tokens': 1000, 'output_tokens': 20, 'thinking_tokens': 80}
    d = T.make_tail_card('car hire no deposit', [('rental', 4), ('debit card', 4)], ['а'], ['no deposit'], call, (8.0, 40.0), 'm', api_key='k')
    check('вызов и расход', d['ok'] and d['names'] == ['rental'] and d['instead'] == {'no deposit': ['debit card']} and abs(d['cost_usd'] - (0.008 + 0.004)) < 1e-9 and calls == [('m', 'low')])
    check('нет слов — вызова нет', T.make_tail_card('x', [], [], [], call, (1, 1), 'm', api_key='k')['ok'] and len(calls) == 1)
    print(f"самопроверка слов из сбора ({T.TAILS_EN_BUILD}): пройдено {ok} из {ok + bad}")
    return 1 if bad else 0


if __name__ == '__main__':
    raise SystemExit(main())
