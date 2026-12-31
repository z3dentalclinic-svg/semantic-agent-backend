"""Пути сбоев: урезанная карта, остановка по сбоям, отмена, блокировка всего пула, три парсера двух пользователей сразу."""
import asyncio, collections, os, random, sys, tempfile, importlib, time as RT
sys.path[:0] = [os.path.dirname(os.path.abspath(__file__)), os.path.dirname(os.path.dirname(os.path.abspath(__file__)))]; import equiv as E, vt; import parser.send_pool_en as SP
mods = {n: importlib.import_module(f'parser.{n}_parser_en') for n in ('suffix', 'prefix', 'infix')}
def cut(tr, n, seed=1):
    rows = sorted({(t['agent'], t['suffix_type'], t['structure'], t['cp_tag'], t['suffix_label']) for t in tr if t['suffix_type'] != 'IPROBE'}); random.Random(seed).shuffle(rows); return [list(x) for x in rows[:n]]
def st(): return {'n': 0, 'tmo': set(), 'by': collections.Counter()}
KW = dict(include_extra_agents=True, extra_agents=('safari',), include_human=False, include_mobile=False)
maps = {}
def full(nm, seed='iphone repair'):
    box = {}
    async def m(loop): box['r'], _ = await E.go(mods[nm], E.NAMES[nm], seed, 'shared', st(), **KW)
    vt.run(m, SP); return box['r']
for nm in mods: maps[nm] = cut(full(nm).trace, 1100)
print('урезанные карты', {k: len(v) for k, v in maps.items()})
# 1. урезанная карта: этапы = общая очередь
for nm in mods:
    R = {}
    for mode in ('stages', 'shared'):
        box = {}
        async def m(loop):
            a = loop.time(); box['r'], _ = await E.go(mods[nm], E.NAMES[nm], 'iphone repair', mode, st(), only_requests=maps[nm], **KW); box['v'] = loop.time() - a
        vt.run(m, SP); R[mode] = box
    a, b = R['stages']['r'], R['shared']['r']
    print(f"1. {nm}, карта {a.total_queries} запросов: одинаково {collections.Counter(map(E.key, a.trace)) == collections.Counter(map(E.key, b.trace))}; этапами {R['stages']['v']:.0f} с, общей очередью {R['shared']['v']:.1f} с")
# 2. сбоев больше порога — остановка, все запросы записаны
for mode in ('stages', 'shared'):
    box = {}
    async def m(loop): box['r'], box['s'] = await E.go(mods['suffix'], 'SuffixParserEN', 'iphone repair', mode, st(), fail=0.45, only_requests=maps['suffix'], abort_fail_share=0.03, **KW); box['left'] = [len(x.q) for _, s in SP._SENDERS.values() for x in s.runs]
    vt.run(m, SP); r = box['r']; q = r.health['sequential']
    print(f"2. {mode}: остановлен {q['aborted']}, статусы {r.health['by_status']}, записано {r.total_queries}, повторов {q['retried']}, сбоев {q['fails_final']}, в отправителе осталось {box['left']}")
# 3. отмена на ходу
async def m(loop):
    t = asyncio.ensure_future(E.go(mods['suffix'], 'SuffixParserEN', 'iphone repair', 'shared', S, **{**KW, 'include_human': True, 'include_mobile': True})); await asyncio.sleep(40)
    s = SP.get_sender(); print('3. до отмены: прогонов', len(s.runs), 'в очереди', [len(x.q) for x in s.runs], 'адресов отдано блокам', sum(a.leased for a in s.addrs)); t.cancel()
    try: await t
    except asyncio.CancelledError: pass
    await asyncio.sleep(1); n = S['n']; print('   после отмены: прогонов', len(s.runs), 'адресов отдано блокам', sum(a.leased for a in s.addrs), end='; '); await asyncio.sleep(10); print('новых запросов за 10 с', S['n'] - n, end='; '); await asyncio.sleep(60); print('потоков после минуты простоя', sum(a.workers for a in s.addrs), 'клиентов', sum(a.client is not None for a in s.addrs))
S = st(); vt.run(m, SP)
# 4. весь пул заблокирован
async def m(loop):
    P = mods['suffix'].SuffixParserEN
    async def f(self, *a, **k): S4['n'] += 1; await asyncio.sleep(0.1); return [], 'http_403', 403
    P.fetch_suggestions_ex = f; SP._SENDERS.clear(); a = loop.time(); r = await P().parse('iphone repair', country='ie', language='en', only_requests=maps['suffix'], **KW)
    print(f"4. весь пул отвечает 403: прогон закончился за {loop.time() - a:.0f} с, запросов ушло {S4['n']}, статусы {r.health['by_status']}, выведено адресов {len(r.health['sequential']['dead_ips'])}, остановлен {r.health['sequential']['aborted']}")
    a = loop.time(); r = await P().parse('iphone repair', country='ie', language='en', only_requests=maps['suffix'], abort_fail_share=0.03, **KW); print(f"   следующий прогон сразу: {loop.time() - a:.1f} с, статусы {r.health['by_status']}, остановлен {r.health['sequential']['aborted']}")
S4 = st(); os.environ.pop('X', None)
import logging; logging.getLogger('parser.send_pool_en').setLevel(logging.CRITICAL); SP.BUDGET_PATH = tempfile.mktemp(); vt.run(m, SP)
# 5. два пользователя, у каждого три парсера сразу
SP.BUDGET_PATH = tempfile.mktemp()
async def m(loop):
    SP._SENDERS.clear(); T = loop.time()
    for nm in mods: getattr(mods[nm], E.NAMES[nm]).fetch_suggestions_ex = E.fake(mods[nm], S5)
    async def user(u, seed, wait):
        await asyncio.sleep(wait); a = loop.time()
        r = await asyncio.gather(*[getattr(mods[nm], E.NAMES[nm])().parse(seed, country='ie', language='en', only_requests=maps[nm], **KW) for nm in mods]); print(f"   пользователь {u}: {sum(x.total_queries for x in r)} запросов за {loop.time() - a:.1f} с, сбоев {sum(x.error_queries for x in r)}")
    print('5. три парсера сразу:'); await user('один', 'iphone repair', 0); await asyncio.gather(user(1, 'iphone repair', 0), user(2, 'solicitors london', 1), user(3, 'iphone repair', 2)); s = SP.get_sender(); print('   наибольший расход адреса', max(s.budget.state(a.key)['sent'] for a in s.addrs), 'наименьший', min(s.budget.state(a.key)['sent'] for a in s.addrs), 'статус', {k: v for k, v in s.status().items() if k != 'runs'})
S5 = st(); vt.run(m, SP)
