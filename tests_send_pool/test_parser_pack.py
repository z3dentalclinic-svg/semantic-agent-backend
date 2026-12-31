"""Тестовый парсер (parser/test_parser_en.py) на архиве ответов Google en_map_pack: настоящая очередь карты + настоящий отправитель, вместо Google отвечает
архив, часы виртуальные. Сколько ключей с частотой остаётся при 3 000 запросов — после простоя (в пути 40–50 запросов) и под постоянной нагрузкой (около 20).
Должно быть не меньше 94% (проверка replay_en.py на том же архиве: 94,6% с генераторами и пробой). Запросов к Google нет.
    python3 tests_send_pool/test_parser_pack.py ПУТЬ/en_map_pack [доля_сбоев]"""
import asyncio, collections, os, random, re, sys, tempfile, time as RT
sys.path[:0] = [os.path.dirname(os.path.abspath(__file__)), os.path.dirname(os.path.dirname(os.path.abspath(__file__)))]
os.environ['PROXY_POOL'] = ','.join(f'http://u:p@10.0.{i}.1:80' for i in range(50)); os.environ['EN_SEND_BUDGET_PATH'] = tempfile.mktemp()
PACK = sys.argv[1]; FAIL = float(sys.argv[2]) if len(sys.argv) > 2 else 0.0
sys.path.insert(0, os.path.join(PACK, 'engine'))
from rows import SEEDS, data, evaluate
import vt
import parser.send_pool_en as SP
import parser.suffix_parser_en as SUF
import parser.generators_en as G
import parser.test_parser_en as T
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

def extra_of(raw):
    m = re.search(r'(?:^|:)ds_(sh|it):', raw); return f'ds={m.group(1)}' if m else ''
def answers_of(sd):
    A = {}
    for r in sd.rows:
        k = r.key + (extra_of(r.rs),)
        if r.ok and (k not in A or r.n > A[k].n): A[k] = r
    return A
async def _inline(f, *a, **k): return f(*a, **k)
BASE = {p[0]: p[2] for p in evaluate('b', show=False)['per']}; ALL = sum(map(len, BASE.values()))
CTX = {}

def fake(rnd):
    async def f(self, query, country, language, client, google_client='firefox', cursor_position=None, uule=None, extra_params=None, ua_family=None, extra_headers=None):
        await asyncio.sleep(rnd.lognormvariate(-2.056, .386))                       # ответ: медиана 128 мс, как в замере 31.12
        if FAIL and rnd.random() < FAIL: return [], 'error:ReadTimeout', None
        key = (google_client, query.lower(), G.cursor(query, cursor_position), '&'.join(f'{k}={v}' for k, v in sorted((extra_params or {}).items())))
        x = CTX['A'].get(key); out = SUF._Suggestions()
        if x is None: CTX['miss'] += 1; return out, 'empty', 200
        CTX['found'] |= x.k
        for i in x.r: out.append(CTX['sd'].sug[i][0]); out.meta.append([0, [], None])
        return out, ('ok' if out else 'empty'), 200
    return f

async def one(seed, fresh):
    sd = data(seed); A = answers_of(sd); CTX.update(sd=sd, A=A, found=set(), miss=0)
    if fresh: SP._SENDERS.clear(); SP.BUDGET_PATH = tempfile.mktemp()
    live = G.live_gaps_of(ROOT, sd)
    T.requests_from_generators = lambda repo, s, links: G.requests_for_replay(ROOT, sd, links, A)[0]      # пары после сида — как в архиве, через firefox
    T.live_gaps_of = lambda s, probes, ans: {'live': set(live), 'dead': [], 'rows': []}                   # живые места — как в том прогоне
    s = await T.run_seed(G.seed_text(sd), 'ie', 'en', None, 3000)
    k = len(CTX['found'] & BASE[seed]); s['keys'], s['keys_all'], s['miss'] = k, len(BASE[seed]), CTX['miss']
    return s

async def m(loop):
    T.asyncio.to_thread = _inline; SUF.SuffixParserEN.fetch_suggestions_ex = fake(random.Random(11)); res = {}
    for mode, fresh in (('после простоя', True), ('подряд без пауз', False)):
        SP._SENDERS.clear(); SP.BUDGET_PATH = tempfile.mktemp(); tot = 0; worst = (1.0, ''); secs = []; fl = []
        order = list(SEEDS) if fresh else list(SEEDS)[-3:] + list(SEEDS)          # под нагрузкой первые три прогона — разгон, в счёт не идут
        for i, seed in enumerate(order):
            s = await one(seed, fresh)
            if not fresh and i < 3: continue
            sh = s['keys'] / s['keys_all']; tot += s['keys']; secs.append(s['seconds']); fl.append(s['in_flight']['median'])
            if sh < worst[0]: worst = (sh, seed)
            print(f"{mode}: {seed[:41]:41} {s['keys']:5} из {s['keys_all']:5} = {sh:6.1%} | {s['seconds']:5.1f} с, очередь {s['sent_by_queue']}, повторов {s['retried']}, потеряно {s['lost']}, "
                  f"без ответа в архиве {s['miss']}, в пути обычно {s['in_flight']['median']}, до {s['in_flight']['max']}, с адреса до {s['ip_max']}", flush=True)
        res[mode] = tot / ALL
        print(f"ИТОГ {mode}: {tot} из {ALL} = {tot / ALL:.2%}; худший сид {worst[0]:.1%} ({worst[1]}); время {min(secs):.1f}–{max(secs):.1f} с; в пути обычно {min(fl)}–{max(fl)}; сбоев задано {FAIL:.1%}", flush=True)
    return res

if __name__ == '__main__':
    t = RT.time(); r = vt.run(m, SP, T); print(f'настоящего времени {RT.time() - t:.0f} с'); sys.exit(0 if all(v >= 0.94 for v in r.values()) else 1)
