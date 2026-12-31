"""
Send Live EN v0.1 — живая проверка общей очереди (parser/send_pool_en.py) под нагрузкой без остановок
(требование Andrew 31.12.2026 18:44: пользователи грузят парсер всё время).
Несколько «пользователей» подряд, без пауз, запускают настоящие парсеры — суффикс, префикс и инфикс сразу — по рабочим сидам на урезанной карте
(случайная выборка из полной, около 3 300 запросов на прогон). Ответы не сохраняются, тексты не печатаются.
Останов: 403 заблокировал 3 адреса, сбоев больше 3%, лимит запросов. До и после — проба пула.
На экран — только числа и метки ip01…ip50.
"""
import argparse
import asyncio
import collections
import importlib
import json
import os
import random
import time

import numpy as np

import parser.send_pool_en as SP
from parser.deep_prefix_en import busy
from parser.net_live_en import others_900

SEND_LIVE_EN_BUILD = 'send_live_en_0.1'
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CLS = {'suffix': 'SuffixParserEN', 'prefix': 'PrefixParserEN', 'infix': 'InfixParserEN'}
KW = dict(country='ie', language='en', include_extra_agents=True, extra_agents=('safari',), include_human=False, include_mobile=False)
pct = lambda a, p: float(np.percentile(a, p)) if len(a) else 0.0
SEEDS = list(json.load(open(os.path.join(ROOT, 'ops', 'chain_en_seeds.json'), encoding='utf-8'))['seeds'])
LOG = []                                                                                  # (когда ушёл ответ, адрес, статус)


async def full_map(nm, mod, seed):
    """Ключи всех запросов полной карты: парсер идёт вхолостую, вместо Google — пустой ответ."""
    P = getattr(mod, CLS[nm]); p = P(); keep = P.fetch_suggestions_ex
    pq = {q.query for q in p.generator.probe_queries(seed)} if hasattr(p.generator, 'probe_queries') else set()

    async def stub(self, query, *a, **k):
        return [], ('error:Stub' if query in pq else 'empty'), 200                        # места вставки инфикса остаются живыми
    pool = SP.SendPool(proxies=['http://stub:1'], budget=SP.Budget(None, burst=1e9), client_factory=lambda _p: type('C', (), {'aclose': (lambda s: asyncio.sleep(0))})())
    pause, SP.PAUSE_SEC, w, SP.WORKERS, f, SP.FAILS_IN_ROW = SP.PAUSE_SEC, 0, SP.WORKERS, 20, SP.FAILS_IN_ROW, 10 ** 9
    lp = asyncio.get_running_loop(); SP._SENDERS[id(lp)] = (lp, pool); P.fetch_suggestions_ex = stub
    try:
        r = await p.parse(seed, send_mode='shared', **KW)
    finally:
        P.fetch_suggestions_ex = keep; SP.PAUSE_SEC, SP.WORKERS, SP.FAILS_IN_ROW = pause, w, f; SP._SENDERS.clear()
    return sorted({(t['agent'], t['suffix_type'], t['structure'], t['cp_tag'], t['suffix_label']) for t in r.trace if t['suffix_type'] != 'IPROBE'})


async def amain(a, job) -> int:
    print(f"{SEND_LIVE_EN_BUILD}; {SP.SEND_POOL_EN_BUILD}: не больше {SP.WINDOW_MAX} запросов с адреса за 15 минут, ровный темп {SP.RATE:.2f}/с, запас {SP.BURST}; сейчас {time.strftime('%H:%M:%S', time.gmtime())} UTC", flush=True)
    if busy():
        print('   идёт прогон EN-парсеров — останов', flush=True); return 1
    mods = {n: importlib.import_module(f'parser.{n}_parser_en') for n in CLS}; t0 = time.time()
    maps = {n: await full_map(n, m, SEEDS[0]) for n, m in mods.items()}
    print(f"   полные карты (видов запросов): {({n: len(v) for n, v in maps.items()})}; {time.time() - t0:.0f} с", flush=True)
    n, last, *_ = others_900(time.time()); print(f"   чужие прогоны за 15 минут: наибольший счёт адреса {max(n.values(), default=0)}", flush=True)
    P0 = getattr(mods['suffix'], CLS['suffix'])
    pr = await P0().probe_pool(); print(f"   проба пула до: отвечают {pr['ok']} из {pr['ips']}, заблокированы {pr['blocked'] or 'нет'}, сбои {pr['errors'] or 'нет'}", flush=True)
    if len(pr['blocked']) > 2:
        return 1
    s = SP.get_sender(); keep = s._after; stop = []

    def after(ad, run, jb, st, c, lst):
        LOG.append((time.time(), ad.label, st)); keep(ad, run, jb, st, c, lst)
    s._after = after
    st0 = {x.label: s.budget.state(x.key) for x in s.addrs}; print(f"   счётчики до старта: общий файл {'есть' if s.budget.path else 'нет'}, запас адресов {min(v['tokens'] for v in st0.values()):.0f}–{max(v['tokens'] for v in st0.values()):.0f}", flush=True)
    T0 = time.time(); end = T0 + job['minutes'] * 60; D = []

    async def user(u):
        await asyncio.sleep(u * job.get('shift', 3)); k = 0
        while time.time() < end and not stop:
            rnd = random.Random(1000 * u + k); seed = SEEDS[(k * job['users'] + u) % len(SEEDS)]; k += 1; t = time.time()
            rs = await asyncio.gather(*[getattr(mods[nm], CLS[nm])().parse(seed, send_mode='shared', abort_fail_share=0.10, only_requests=[list(x) for x in rnd.sample(maps[nm], min(job['size'], len(maps[nm])))], **KW) for nm in CLS], return_exceptions=True)
            bad = [type(r).__name__ for r in rs if isinstance(r, BaseException)]; rs = [r for r in rs if not isinstance(r, BaseException)]
            D.append((t - T0, time.time() - t, sum(r.total_queries for r in rs), sum(r.error_queries for r in rs), u)); 
            if bad:
                print(f"   ошибка прогона: {bad}", flush=True)
            if job.get('think'):
                await asyncio.sleep(random.uniform(*job['think']))

    async def watch():
        k = 0
        while time.time() < end and not stop:
            await asyncio.sleep(10); k += 1
            b = sorted({x.label for x in s.addrs if x.rest_until - time.time() > 300}); er = sum(1 for x in LOG if x[2].startswith('error:')); f4 = sum(1 for x in LOG if x[2] in SP.BLOCK_STATUSES)
            oth = await asyncio.to_thread(busy)
            if len(b) >= 3 or er > 0.03 * max(3000, len(LOG)) or len(LOG) > job['max_requests'] or oth:
                stop.append(f"заблокировано {b}, сбоев {er}, запросов {len(LOG)}" + (', начался чужой прогон EN-парсеров' if oth else ''))
                for r in list(s.runs):
                    r.abort({'stage': 'watch', 'reason': 'stop'})
            if k % 12 == 0 or stop:
                now = time.time(); w = collections.Counter(x[1] for x in LOG if x[0] > now - 900); q = [x for x in D if x[0] + x[1] > now - T0 - 120]
                print(f"   {(now - T0) / 60:4.1f} мин: отправлено {len(LOG)}, сейчас {s.rate_now(60):.0f} запр./с; счёт адреса за 15 минут {min(w.values(), default=0)}–{max(w.values(), default=0)}; 403 {f4}, сбоев {er}; отдыхают {b or 'нет'}; прогонов закончено {len(D)}, последние за {', '.join('%.0f' % x[1] for x in q[-6:])} с", flush=True)
    await asyncio.gather(watch(), *[user(u) for u in range(job['users'])])
    if stop:
        print(f"   ОСТАНОВКА: {stop[0]}", flush=True)
    T = np.array(sorted(x[0] for x in LOG)); by = collections.defaultdict(list)
    for t, l, _ in LOG:
        by[l].append(t)
    mx = {l: max(int(np.max(np.arange(len(v)) - np.searchsorted(v, np.array(v) - 900) + 1)), 0) for l, v in ((l, np.sort(v)) for l, v in by.items())}
    d = [x[1] for x in D if x[0] > 180] or [x[1] for x in D]; g = np.diff(T)
    print(f"ИТОГО за {(time.time() - T0) / 60:.1f} мин: запросов {len(LOG)}, {len(LOG) / (T[-1] - T[0]):.0f}/с; ответы {dict(collections.Counter(x[2] for x in LOG))}", flush=True)
    print(f"   прогонов {len(D)}: по {pct([x[2] for x in D], 50):.0f} запросов, первые три за {[round(x[1]) for x in D[:3]]} с, дальше {pct(d, 50):.0f} с (90% {pct(d, 90):.0f}, дольше всего {max(d):.0f}); потеряно запросов {sum(x[3] for x in D)}", flush=True)
    print(f"   наибольший счёт адреса за любые 15 минут: {min(mx.values())}–{int(np.median(list(mx.values())))}–{max(mx.values())}; самая долгая пауза пула {g[g > 0].max():.1f} с, пауз дольше секунды {int(np.sum(g > 1))}", flush=True)
    await asyncio.sleep(3); pr = await P0().probe_pool(); print(f"   проба пула после: отвечают {pr['ok']} из {pr['ips']}, заблокированы {pr['blocked'] or 'нет'}, сбои {pr['errors'] or 'нет'}", flush=True)
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--job', default='send_live_en_job.json'); a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', os.path.basename(a.job)), encoding='utf-8'))
    try:
        return asyncio.run(amain(a, job))
    except Exception as e:                                                                # noqa: BLE001 — текст исключения может содержать адрес прокси
        import traceback
        for tb in traceback.extract_tb(e.__traceback__)[-3:]:
            print(f"ошибка {type(e).__name__} в {os.path.basename(tb.filename)}:{tb.lineno}", flush=True)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
