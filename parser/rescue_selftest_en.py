"""Самопроверка возврата по другим названиям (filters/rescue_names_en.py) — без сети.  python -m parser.rescue_selftest_en"""
import importlib.util
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
spec = importlib.util.spec_from_file_location('rescue_names_en', os.path.join(ROOT, 'filters', 'rescue_names_en.py'))
R = importlib.util.module_from_spec(spec)
sys.modules['rescue_names_en'] = R
spec.loader.exec_module(R)

FW = set('can you take i with and to the of a in is on my for it how do near me'.split())


def main() -> int:
    res = []

    def check(name, ok):
        res.append(bool(ok))
        if not ok:
            print('НЕТ:', name)

    ko = ['can you take nurofen with lemsip', 'can you take nurofen plus', 'can i take nurofen', 'can you take nurofen and paracetamol',
          'can you take paracetamol', 'can you take paracetamol with lemsip', 'can you take paracetamol and lemsip', 'can you take a selfie']
    terms = R.lost_terms(ko, {'can', 'you', 'take', 'ibuprofen'}, FW)
    check('слова собраны с частотами', dict(terms) == {'nurofen': 4, 'paracetamol': 4, 'lemsip': 3})
    s, u = R.build_request('can you take ibuprofen', ['Что ищет человек: …'], 'ibuprofen', 'take', terms, [])
    check('в запросе только нужные строки', 'Предмет: <' in s and 'Действие: <' not in s and '«ibuprofen»' in u and 'nurofen 4' in u and '{' not in s)
    r = R.parse_reply('Предмет: nurofen 4, advil\nДействие: нет.', ['nurofen', 'paracetamol'], [])
    check('слово не из списка отброшено', r == {'object': ['nurofen'], 'action': [], 'dropped': ['advil']})
    check('«нет» и чужие строки', R.parse_reply('Предмет: нет\nКомментарий: nurofen', ['nurofen'], ['x']) == {'object': [], 'action': [], 'dropped': []})
    b = R.rescue(ko, [], {'object': ['nurofen']}, {'ibuprofen'})
    check('возвращены только ключи с названием предмета', set(b) == {k for k in ko if 'nurofen' in k})
    b = R.rescue(['i phone repair cork', 'phone repair cork', 'mobile puncture repair near me'], ['iphone service center dublin', 'iphone price'],
                 {'object': ['puncture repair'], 'action': ['service center']}, {'iphone', 'iphones'})
    check('сочетание, действие и раздельное написание', b == {'mobile puncture repair near me': 'puncture repair', 'iphone service center dublin': 'service center',
                                                              'i phone repair cork': 'iphone (раздельно)'})
    check('название предмета не возвращает ключ без действия', R.rescue([], ['nurofen price'], {'object': ['nurofen'], 'action': []}, set()) == {})
    check('короткое слово раздельно не ищется', R.split_object('car s for sale', {'cars'}) is None and R.split_object('i phones cork', {'iphones'}) == 'iphones')

    def call(key, system, user, timeout, effort, model):
        return 'Предмет: nurofen', {'prompt_tokens': 1000, 'output_tokens': 10, 'thinking_tokens': 0}
    d = R.make_names('can you take ibuprofen', [], 'ibuprofen', '', terms, [], call, (8.0, 40.0), 'm', api_key='x')
    check('один вызов, расход посчитан', d['ok'] and d['object'] == ['nurofen'] and abs(d['cost_usd'] - 0.0084) < 1e-9)
    check('нет слов — модель не спрашивается', R.make_names('x', [], '', '', [], [], None, (8.0, 40.0), 'm')['ok'])
    R.time.sleep = lambda s: None

    def bad(*a, **k):
        raise Exception('сбой')
    check('сбой — без исключения, ok = False', not R.make_names('x', [], 'a', '', terms, [], bad, (8.0, 40.0), 'm', api_key='x')['ok'])
    print(f'самопроверка возврата ({R.RESCUE_EN_BUILD}): пройдено {sum(res)} из {len(res)}')
    return 0 if all(res) else 1


if __name__ == '__main__':
    raise SystemExit(main())
