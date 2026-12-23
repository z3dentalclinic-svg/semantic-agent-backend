"""Самопроверка filters/twins_en.py (без сети, без моделей): python -m parser.twins_selftest_en"""
import importlib.util
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_s = importlib.util.spec_from_file_location('twins_en', os.path.join(ROOT, 'filters', 'twins_en.py'))
T = importlib.util.module_from_spec(_s)
_s.loader.exec_module(T)

SAME = [
    ('iphone repair price', 'iphone price repair'),
    ('price of iphone repair', 'iphone repair prices'),
    ('is it worth getting a battery for solar panels', 'is it worth getting battery for solar panels'),
    ('solar panels quote ireland', 'solar panel quote ireland'),
    ("best women's trail running shoes", 'best trail running shoes women'),
]
DIFFERENT = [
    ('import car from uk to ireland', 'import car from ireland to uk'),
    ('is it worth getting solar panels without a battery', 'is it worth getting a battery without solar panels'),
    ('iphone repair', 'near iphone repair'),
    ('heat pump', 'of a heat pump'),
    ('iphone repair near me', 'iphone repair me'),
    ('car hire dublin no deposit', 'car hire dublin deposit'),
]


def main() -> int:
    ok = bad = 0

    def check(name, cond):
        nonlocal ok, bad
        ok, bad = ok + bool(cond), bad + (not cond)
        if not cond:
            print('НЕ ПРОШЛО:', name)

    for a, b in SAME:
        check(f'двойники: {a} | {b}', T.signature(a) == T.signature(b))
    for a, b in DIFFERENT:
        check(f'разные: {a} | {b}', T.signature(a) != T.signature(b))

    lab = {'iphone repair price': 'V', 'price of iphone repair': 'V', 'iphone repair prices': 'V', 'iphone price repair': 'G'}
    m = T.check_twins(lab, lab)
    check('спорный при трёх годных двойниках → годный', m == {'iphone price repair': {'to': 'V', 'twin': 'iphone repair price'}})
    check('спорный при двух годных двойниках остаётся', T.check_twins({k: v for k, v in lab.items() if k != 'iphone repair prices'}, lab) == {})
    lab = {'heat pump bt': 'T', 'bt heat pump': 'V'}
    check('удалённый с годным двойником → спорный, не годный', T.check_twins(lab, lab) == {'heat pump bt': {'to': 'G', 'twin': 'bt heat pump'}})
    check('удалённое бесплатными слоями не трогается', T.check_twins(lab, ['bt heat pump']) == {})
    lab = {'nq solicitors london': 'V', 'nq solicitor london': 'T', 'london nq solicitor': 'T', 'solicitor london nq': 'G'}
    check('годный при трёх других двойниках → спорный, удалённые остаются', T.check_twins(lab, lab) == {'nq solicitors london': {'to': 'G', 'twin': 'london nq solicitor'}})
    lab = {'heat pump dryer': 'T', 'dryer heat pump': 'G'}
    check('без годного двойника ничего не меняется', T.check_twins(lab, lab) == {})
    lab = {'iphone repair cork': 'S', 'repair iphone cork': 'V'}
    check('отложенный ключ не участвует', T.check_twins(lab, lab) == {})
    print(f'twins_selftest_en: {ok}/{ok + bad}')
    return 1 if bad else 0


if __name__ == '__main__':
    sys.exit(main())
