"""Самопроверка сверки групп (filters/group_check_en.py) — без сети.  python -m parser.groups_selftest_en"""
import importlib.util
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
spec = importlib.util.spec_from_file_location('group_check_en', os.path.join(ROOT, 'filters', 'group_check_en.py'))
G = importlib.util.module_from_spec(spec)
sys.modules['group_check_en'] = G
spec.loader.exec_module(G)

FW = set('how to put in the a of on my is what for get out can i do you near me'.split())
SF = {'iphone', 'repair'}
V = {}
for k in ('how to put iphone in repair mode', 'iphone repair mode', 'what is repair mode on iphone'):
    V[k] = 1
for k in ('exit iphone repair mode', 'get iphone out of repair mode'):
    V[k] = 0
for k in ('iphone screen repair', 'iphone screen repair cost', 'screen repair iphone near me', 'iphone cracked screen repair'):
    V[k] = 1
V['screen repair my iphone'] = 0
V['iphone screen repair jobs'] = 0
for k in ('iphone repair jobs', 'iphone repair jobs near me', 'jobs in iphone repair'):
    V[k] = 0


def fake(answers_by_call):
    log = []

    def call(key, system, user, timeout, effort, model):
        log.append(user)
        ans = answers_by_call[min(len(log), len(answers_by_call)) - 1]
        rows = [ln for ln in user.split('Группы:')[1].splitlines() if ln.strip()]
        out = []
        for ln in rows:
            n, rest = ln.split('. ', 1)
            out.append(f"{n}: {ans.get(rest.split(' | ')[0], '1')}")
        return '\n'.join(out), {'prompt_tokens': 100, 'output_tokens': 10, 'thinking_tokens': 0}
    return call, log


def main() -> int:
    res = []

    def check(name, ok):
        res.append(bool(ok))
        if not ok:
            print('НЕТ:', name)

    g = {x['term']: x for x in G.groups_of(V, SF, FW, None, (), 4)}
    check('группы собраны по словам не из сида', set(g) == {'mode', 'screen', 'jobs'})
    check('счёт по корзинам', (len(g['mode']['keep']), len(g['mode']['cut'])) == (3, 2) and (len(g['jobs']['keep']), len(g['jobs']['cut'])) == (0, 4))
    check('порог по числу запросов вернулся на место', G._tails.MIN_SHARE > 0 and G._tails.MIN_DF == 3)
    check('разбор ответа', G.parse_reply('1: 0\n2: ?\n3: 1.', 3) == ['0', '?', '1'] and G.parse_reply('1: 0\n3: 1', 3) is None and G.parse_reply('', 1) is None)

    def run(*answers):
        call, log = fake(list(answers))
        return G.check_groups(V, 'iphone repair', ['Что ищет человек: ремонт'], SF, FW, call, (8.0, 40.0), api_key='x'), log

    r, log = run({'mode': '0', 'jobs': '0', 'screen': '1'}, {'mode': '0', 'screen': '1'})
    check('0 дважды — оставленные ключи группы в мусор', set(r['cut']) == {'how to put iphone in repair mode', 'iphone repair mode', 'what is repair mode on iphone'})
    check('1 дважды — убранный ключ можно вернуть', set(r['back']) == {'screen repair my iphone'})
    check('…но не ключ, в котором есть группа с ответом 0', 'iphone screen repair jobs' not in r['back'])
    check('второй раз спрашиваются только группы, где ответ что-то меняет', len(log) == 2 and 'jobs |' not in log[1] and '. mode |' in log[1])
    r, _ = run({'mode': '0', 'jobs': '0', 'screen': '1'}, {'mode': '1', 'screen': '0'})
    check('ответы не совпали — ничего не меняется', not r['cut'] and not r['back'])
    r, _ = run({'mode': '?', 'jobs': '?', 'screen': '?'})
    check('«?» — решения по ключам остаются', not r['cut'] and not r['back'])
    check('расход считается', r['cost_usd'] > 0)

    # 0.3: решения по темам помнятся
    r, log = run({'mode': '0', 'jobs': '0', 'screen': '1'}, {'mode': '0', 'screen': '1'})
    known = {g['term']: g for g in r['groups']}
    call, log = fake([{'mode': '1', 'jobs': '1', 'screen': '0'}])
    r2 = G.check_groups(V, 'iphone repair', [], SF, FW, call, (8.0, 40.0), api_key='x', known=known)
    check('повторный прогон: темы те же — модель не спрашивается, итог тот же', not log and r2['cut'] == r['cut'] and r2['back'] == r['back'] and r2['cost_usd'] == 0)
    known['mode'] = dict(known['mode'], n_keep=40)
    call, log = fake([{'mode': '1'}, {'mode': '1'}])
    r3 = G.check_groups(V, 'iphone repair', [], SF, FW, call, (8.0, 40.0), api_key='x', known=known)
    check('тема заметно изменилась — спрашивается заново, остальные нет', len(log) == 2 and '. mode |' in log[0] and 'screen |' not in log[0] and not r3['cut'])

    def broken(*a, **k):
        raise Exception('сбой')
    G.time.sleep = lambda s: None
    r = G.check_groups(V, 'iphone repair', [], SF, FW, broken, (8.0, 40.0), api_key='x')
    check('сбой модели ничего не меняет', not r['cut'] and not r['back'] and r['errors'])
    r = G.check_groups(V, 'iphone repair', [], SF, FW, broken, (8.0, 40.0), api_key='')
    check('без ключа поставщика — без изменений', r['errors'] and not r['cut'])
    print(f'самопроверка сверки групп ({G.GROUPS_EN_BUILD}): пройдено {sum(res)} из {len(res)}')
    return 0 if all(res) else 1


if __name__ == '__main__':
    raise SystemExit(main())
