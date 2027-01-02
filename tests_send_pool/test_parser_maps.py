"""Тестовый парсер 0.2 без сети: карты по имени («новая», «новая+слои», «старая») через то же задание, что уходит на сервер. Поддельный Google, виртуальные часы.
Проверяет: каждая карта доходит до своего лимита, ни один запрос не повторяется, сбои 5 % переживаются, ошибка одного сида не останавливает остальные,
«старая» по имени шлёт те же запросы, что и вызов 0.1 без имени, задание сервера (ops/test_parser_en_job.json) читается.
    python3 tests_send_pool/test_parser_maps.py ["сид 1|сид 2"]"""
import asyncio, collections, gzip, json, os, random, sys, tempfile, time as RT
sys.path[:0] = [os.path.dirname(os.path.abspath(__file__)), os.path.dirname(os.path.dirname(os.path.abspath(__file__)))]
os.environ['PROXY_POOL'] = ','.join(f'http://u:p@10.0.{i}.1:80' for i in range(50)); os.environ['EN_SEND_BUDGET_PATH'] = tempfile.mktemp()
import vt, equiv as E
import parser.send_pool_en as SP
import parser.suffix_parser_en as SUF
import parser.test_parser_en as T
SEEDS = (sys.argv[1].split('|') if len(sys.argv) > 1 else ['iphone repair', 'how much does it cost to replace a boiler', 'pizza'])
async def _inline(f, *a, **k): return f(*a, **k)
def check(name, cond):
    print(('  ок: ' if cond else '  ОШИБКА: ') + name, flush=True); return bool(cond)
def fresh(fail=0.0):
    random.seed(0); SP._SENDERS.clear(); SP.BUDGET_PATH = tempfile.mktemp()
    stat = {'n': 0, 'tmo': set(), 'by': collections.Counter()}
    SUF.SuffixParserEN.fetch_suggestions_ex = E.fake(SUF, stat, fail=fail) if fail else E.fake(SUF, stat)
def trace(d, s): return [json.loads(z) for z in gzip.open(os.path.join(d, s['dir'], 'trace.jsonl.gz'), 'rt', encoding='utf-8')]
def asked(tr): return [(r['agent'], r['q'], r['cp'], r['extra']) for r in tr]

async def m(loop):
    T.asyncio.to_thread = _inline; good = True; d = tempfile.mkdtemp()
    try:
        from parser.map_words_en import Layers
        Layers('pizza', table={}); names = ['новая', 'новая+слои', 'старая']
    except Exception as e:                                    # без библиотек фильтров слои не проверить
        print('  слои фильтров здесь не запускаются:', type(e).__name__); names = ['новая', 'старая']
    runs = [{'seed': s, 'map': n, 'country': 'ie', 'city': 'Dublin', 'limit': None} for s in SEEDS for n in names]
    for fail in (0.0, 0.05):
        fresh(fail); res = await T.run_jobs(runs, d, 'en', 60); good &= check(f'сбоев {fail:.0%}: прогонов {len(res)} из {len(runs)}', len(res) == len(runs))
        for s in res:
            a = asked(trace(d, s)); lim = T.MAPS[s['map']]['limit']
            good &= check(f"{s['map']}, {s['seed'][:30]}: лимит {lim}, отдано {s['sent_by_queue']}, сверх карты {sum(s['beyond_map'].values())}, повторов {len(a) - len(set(a))}, потеряно {s['lost']}, {s['seconds']} с",
                          s['limit'] == lim and (s['sent_by_queue'] == lim or s['sent_by_queue'] < lim and s['map'] == 'старая') and len(a) == len(set(a)) and s['lost'] < .01 * lim and s['aborted'] is None)
    fresh(); keep = T.queue_of
    def broken(name, seed, *a): return 1 / 0 if seed == 'broken seed' else keep(name, seed, *a)
    T.queue_of = broken
    try: res = await T.run_jobs([{**runs[0], 'seed': 'broken seed'}, runs[0]], d, 'en', 0)
    finally: T.queue_of = keep
    good &= check('ошибка одного сида остальные не останавливает', [s['seed'] for s in res] == [runs[0]['seed']])
    got = {}
    async def rec(runs, out_dir, language, pause): got.update(runs=runs, pause=pause, language=language); return []
    keep, T.run_jobs, arun = T.run_jobs, rec, T.asyncio.run
    try:
        def go(c):
            try: c.send(None)
            except StopIteration as e: return e.value
        T.asyncio.run = go; T.main(['--out-base', d, '--job', os.path.join(T.ROOT, 'ops', 'test_parser_en_job.json')]); job = dict(got)
        T.main(['--out-base', d, '--seeds', 'a b|c', '--country', 'ie', '--city', 'Dublin']); cli = dict(got)
    finally: T.run_jobs, T.asyncio.run = keep, arun
    good &= check(f"задание сервера: прогонов {len(job['runs'])}, пауза {job['pause']}", job['runs'] and all(x['map'] in T.MAPS and x['seed'] and x['country'] and x['city'] for x in job['runs']))
    good &= check('сиды строкой: карта «новая», свой лимит', [(x['seed'], x['map'], x['limit'], x['country']) for x in cli['runs']] == [('a b', T.MAP, None, 'ie'), ('c', T.MAP, None, 'ie')])
    return good

async def same(nm, lim):                                     # каждый вызов — в своих часах: порядок ответов зависит от начала отсчёта
    T.asyncio.to_thread = _inline; fresh(); d = tempfile.mkdtemp()
    return asked(trace(d, await T.run_seed(SEEDS[0], 'gb', 'en', 'London', lim, 0, d, None, nm)))

if __name__ == '__main__':
    t = RT.time(); ok = vt.run(m, SP, T)
    ok &= check('«старая» по имени = вызов 0.1 без имени: запросы те же и в том же порядке', vt.run(lambda l: same('старая', None), SP, T) == vt.run(lambda l: same(None, 3000), SP, T)); print('ИТОГ: ' + ('всё в порядке' if ok else 'ЕСТЬ ОШИБКИ') + f'; настоящего времени {RT.time() - t:.0f} с'); sys.exit(0 if ok else 1)
