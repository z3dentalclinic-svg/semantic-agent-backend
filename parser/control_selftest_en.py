"""Самопроверка контроля после L3 (filters/l3_control_en.py) — без сети.  python -m parser.control_selftest_en"""
import importlib.util
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
spec = importlib.util.spec_from_file_location('l3_control_en', os.path.join(ROOT, 'filters', 'l3_control_en.py'))
L = importlib.util.module_from_spec(spec)
sys.modules['l3_control_en'] = L
spec.loader.exec_module(L)

T, (H, A) = L.SECOND_SPEC, L.ARBITERS


def run(valid, trash, first, answers):
    """answers: {модель: {ключ: ответ}}"""
    asked = {}

    def ask(keys, sp):
        asked.setdefault(sp, []).extend(keys)
        return [answers.get(sp, {}).get(k) for k in keys], {'cost_usd': 0.01, 'errors': []}
    res = {'keywords': list(valid), 'keywords_grey': [], 'anchors': [{'keyword': k, 'anchor_reason': 'L3_TRASH'} for k in trash] + [{'keyword': 'свой', 'anchor_reason': 'L2_TRASH'}]}
    return L.apply_control_en(res, ask, first, None), asked


def main() -> int:
    res = []

    def check(name, ok):
        res.append(bool(ok))
        if not ok:
            print('НЕТ:', name)

    J = L.JUDGE
    # check('счёт голосов', [L.count_votes(x) for x in ([1, 1, 0], [0, 0, 1], [1, 0], [1], [1, None], [])] == ['VALID', 'TRASH', 'GREY', 'VALID', 'VALID', 'GREY'])   (до 0.2)
    check('принятый ключ: 2:1 за — валид, 1:2 и 2:2 — спорный, 1:3 — мусор', [L.count_votes(x, 'VALID') for x in ([1, 1, 0], [1, 0, 0], [1, 1, 0, 0], [1, 0, 0, 0])] == ['VALID', 'GREY', 'GREY', 'TRASH'])
    check('удалённый ключ: 2:1 за удаление — мусор, 1:2 и 2:2 — спорный, 1:3 — возвращён', [L.count_votes(x, 'TRASH') for x in ([0, 0, 1], [0, 1, 1], [0, 0, 1, 1], [0, 1, 1, 1])] == ['TRASH', 'GREY', 'GREY', 'VALID'])
    check('MARGIN = 1 — простое большинство, как в 0.1', L.count_votes([1, 0, 0], 'VALID', 1) == 'TRASH' and L.count_votes([1, 0], 'VALID', 1) == 'GREY')
    # согласие второй модели — арбитры не нужны
    r, asked = run(['a'], ['b'], {'a': {J: 1}, 'b': {H: 0}}, {T: {'a': 1, 'b': 0}})
    check('мнения совпали: решение то же, арбитров не спрашивали', r['keywords'] == ['a'] and not r['keywords_grey'] and H not in asked and A not in asked
          and any(x['keyword'] == 'b' for x in r['anchors']))
    # принятый судьёй: против Terra, Hydrogen, Astra
    F = {k: {J: 1} for k in 'abcd'}
    r, asked = run(list('abcd'), [], F, {T: dict.fromkeys('abcd', 0), H: {'a': 0, 'b': 1, 'c': 0, 'd': 1}, A: {'a': 0, 'b': 0, 'c': 1, 'd': 1}})
    check('судья «да», остальные против — мусор; поровну — спорные; большинство «да» — валид',
          r['keywords'] == ['d'] and sorted(r['keywords_grey']) == ['b', 'c'] and [x['keyword'] for x in r['anchors'] if x['anchor_reason'] == 'CONTROL_TRASH'] == ['a'])
    # оставленный L3: Hydrogen уже голосовал — второй раз не спрашивается
    r, asked = run(['a', 'b'], [], {'a': {H: 1}, 'b': {J: 0, H: 1}}, {T: {'a': 0, 'b': 0}, A: {'a': 0, 'b': 1}})
    check('Hydrogen не спрашивается повторно', H not in asked and asked[A] == ['a', 'b'])
    # check('2:1 против — мусор; 2:2 — спорный', not r['keywords'] and r['keywords_grey'] == ['b'])   (до 0.2)
    check('перевес в один голос и 2:2 — спорные', not r['keywords'] and r['keywords_grey'] == ['a', 'b'])
    # удалённый L3 возвращается, если за него большинство
    r, _ = run([], ['a', 'b', 'c'], {'a': {J: 1, H: 0}, 'b': {H: 0}, 'c': {H: 0}}, {T: {'a': 1, 'b': 1, 'c': 1}, A: {'a': 1, 'b': 0, 'c': 1}})
    check('удалённый возвращён при 3:1, при 2:1 — спорный', r['keywords'] == ['a'] and r['keywords_grey'] == ['c']
          and sorted(x['keyword'] for x in r['anchors']) == ['b', 'свой'])
    # нет ответа второй модели — решение прежнее
    r, asked = run(['a'], ['b'], {'a': {J: 1}, 'b': {H: 0}}, {})
    check('нет ответа — решение прежнее', r['keywords'] == ['a'] and H not in asked)
    check('ключ без голосов не трогается', run(['a'], [], {}, {T: {'a': 0}})[0]['keywords'] == ['a'])
    v = L.first_votes([{'keyword': 'a', 'model_score': 95}, {'keyword': 'b', 'model_score': 5}, {'keyword': 'c', 'model_score': 50}, {'keyword': 'd', 'model_score': 99}],
                      [{'keyword': 'b', 'binary': 1, 'source': H}, {'keyword': 'c', 'binary': None, 'source': H}], missing=lambda k: k == 'd')
    check('голоса до контроля: сомнение судьи и ключ без уточнения сида голоса не дают', v == {'a': {J: 1}, 'b': {J: 0, H: 1}})
    st = run(['a'], [], {'a': {J: 1}}, {T: {'a': 0}, H: {'a': 0}, A: {'a': 0}})[0]['control_stats']
    check('учёт', st['split'] == 1 and st['moved'] == {'VALID→TRASH': 1} and st['cost_usd'] == 0.03 and st['asked'] == {T: 1, H: 1, A: 1})
    print(f'самопроверка контроля ({L.CONTROL_EN_BUILD}): пройдено {sum(res)} из {len(res)}')
    return 0 if all(res) else 1


if __name__ == '__main__':
    raise SystemExit(main())
