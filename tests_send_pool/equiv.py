"""Одни и те же ответы Google → прежняя отправка этапами и общая очередь должны дать одинаковый набор запросов, ключей и сводок."""
import asyncio, collections, hashlib, os, random, sys, tempfile, time as RT, importlib, json
sys.path[:0] = [os.path.dirname(os.path.abspath(__file__)), os.path.dirname(os.path.dirname(os.path.abspath(__file__)))]; os.environ['PROXY_POOL'] = ','.join(f'http://u:p@10.0.{i}.1:80' for i in range(50)); os.environ['EN_SEND_BUDGET_PATH'] = tempfile.mktemp()
import vt
import parser.send_pool_en as SP
NAMES = {'suffix': 'SuffixParserEN', 'prefix': 'PrefixParserEN', 'infix': 'InfixParserEN', 'missed': 'MissedParserEN'}
def fake(mod, stat, fail=0.0):
    rnd = random.Random(7)
    async def f(self, query, country, language, client, google_client='firefox', cursor_position=None, uule=None, extra_params=None, ua_family=None, extra_headers=None):
        h = int(hashlib.md5(f'{query}|{google_client}|{cursor_position}|{sorted((extra_params or {}).items())}'.encode()).hexdigest(), 16)
        stat['n'] += 1; stat['tmo'].add(getattr(client, '_fgs_timeout', 10.0)); client._cnt = getattr(client, '_cnt', 0) + 1; stat['by'][0] = max(stat['by'][0], client._cnt)
        await asyncio.sleep(0.05 + (h % 97) / 900)
        if fail and rnd.random() < fail: return [], 'error:ReadTimeout', None
        q = ' '.join(query.replace('*', ' ').split()); w = q.split()
        n = 10 if h % 3 else h % 10
        out = mod._Suggestions(); base = [f'{q} t{(h >> (4 * i)) % 60}' for i in range(n)]
        if len(w) >= 2 and h % 2: base = [' '.join(w[:k] + [f'mid{(h >> k) % 9}'] + w[k:]) for k in range(1, len(w))] + base
        for x in dict.fromkeys(base[:10] if n else []): out.append(x); out.meta.append([0, [], None])
        if google_client == 'chrome' and h % 50 == 0: out.trends.append(f'trend{h % 7}')
        return out, ('ok' if out else 'empty'), 200
    return f
def key(t): return (t['agent'], t['query_sent'], t['cp_override'], t['suffix_type'], t['suffix_label'], t['variant'], t['status'], tuple(t['results']))
async def go(mod, cls, seed, mode, stat, fail=0.0, **kw):
    P = getattr(mod, cls); P.fetch_suggestions_ex = fake(mod, stat, fail); random.seed(3); SP._SENDERS.clear()
    pr = {}; p = P(); r = await p.parse(seed, country='ie', language='en', send_mode=mode, progress=pr, **kw); return r, pr['snapshot']()
def main(which, seeds, **kw):
    ok = True
    for nm in which:
        mod = importlib.import_module(f'parser.{nm}_parser_en')
        for seed in seeds:
            R = {}
            for mode in ('stages', 'shared'):
                st = {'n': 0, 'tmo': set(), 'by': collections.Counter()}; t = RT.time(); box = {}
                async def m(loop):
                    a = loop.time(); box['r'], box['s'] = await go(mod, NAMES[nm], seed, mode, st, **kw); box['v'] = loop.time() - a
                vt.run(m, SP); R[mode] = (box['r'], st, box['v'], RT.time() - t, box['s'])
            a, b = R['stages'][0], R['shared'][0]
            A, B = collections.Counter(map(key, a.trace)), collections.Counter(map(key, b.trace)); ka, kb = {k['keyword']: (k['weight'], tuple(k['agents']), k['n_structures']) for k in a.all_keywords}, {k['keyword']: (k['weight'], tuple(k['agents']), k['n_structures']) for k in b.all_keywords}
            same = {'запросы и ответы': A == B, 'ключи': ka == kb, 'пары': a.health.get('bigram') == b.health.get('bigram'), 'статусы': a.health['by_status'] == b.health['by_status'], 'агенты': a.summary_by_agent == b.summary_by_agent,
                    'структуры': a.summary_by_structure == b.summary_by_structure, 'блоки': {k: (v.get('status'), v.get('statuses')) for k, v in a.experiments.items()} == {k: (v.get('status'), v.get('statuses')) for k, v in b.experiments.items()},
                    'всего': (a.total_queries, a.successful_queries, a.empty_queries, a.error_queries) == (b.total_queries, b.successful_queries, b.empty_queries, b.error_queries), 'лог': len(a.request_log) == len(b.request_log)}
            sb = b.health['sequential']; mx = max(R['shared'][1]['by'].values())
            print(f"{nm} «{seed}»: запросов {a.total_queries} / {b.total_queries}, ключей {len(ka)} / {len(kb)}; время этапами {R['stages'][2]:.0f} с, общей очередью {R['shared'][2]:.0f} с; одинаково: {'всё' if all(same.values()) else [k for k, v in same.items() if not v]}; "
                  f"этапы {[(x['stage'], x['requests']) for x in sb['stages']][:14]}; режим {b.health['run_mode']}; таймаут {sorted(R['shared'][1]['tmo'])}; больше всего на клиента {mx}; снимок {R['shared'][4]['stage']}, записано {R['shared'][4]['recorded']}", flush=True)
            if not all(same.values()):
                ok = False
                d = list((A - B).items())[:3] + [('---', 0)] + list((B - A).items())[:3]; print('   отличия', [(str(x)[:200], c) for x, c in d], a.health.get('bigram') if not same['пары'] else '')
    return ok
if __name__ == '__main__':
    w = sys.argv[1].split(','); s = sys.argv[2].split('|'); kw = json.loads(sys.argv[3]) if len(sys.argv) > 3 else {}
    print('ИТОГ:', 'совпало всё' if main(w, s, **kw) else 'ЕСТЬ ОТЛИЧИЯ')
