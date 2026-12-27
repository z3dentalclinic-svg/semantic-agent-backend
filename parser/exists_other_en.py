"""
Exists Other EN v0.1 — ОТДЕЛЬНЫЙ ночной ЗАМЕР (Andrew 27.12.2026, 03:39): знают ли ключ подсказки других поисковиков.
Открытые адреса подсказок Bing (osjson) и Yahoo (gossip), Великобритания; ключ без последней буквы. Адреса — пул сервиса, один запрос
в 0,6 с на адрес, остановка при доле сбоев выше 10%. Плюс все пары букв перед сидом: есть ли там ключи, которых нет у нас.
"""
import argparse
import asyncio
import collections
import json
import os
import random
import time

import httpx

from parser.deep_prefix_en import ROOT, norm
from parser.deep_triple_en import words
from parser.planner_deep_en import export, two, unbox

UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36'
ENGINES = {
    'bing': lambda q: ('https://api.bing.com/osjson.aspx', {'query': q, 'mkt': 'en-GB', 'cc': 'GB'}),
    'yahoo': lambda q: ('https://uk.search.yahoo.com/sugg/gossip/gossip-uk-ura/', {'command': q, 'output': 'fxjson', 'nresults': '20'}),
}


async def ask(engine, qs, proxies, pause):
    out, st, todo = {}, collections.Counter(), list(qs)

    async def worker(p):
        async with httpx.AsyncClient(proxy=p, timeout=12, headers={'User-Agent': UA, 'Accept-Language': 'en-GB,en;q=0.9'}, follow_redirects=True) as c:
            while todo:
                n = sum(st.values())
                if n > 200 and (n - st['ok']) / n > 0.1:
                    return
                q = todo.pop(); u, pr = ENGINES[engine](q)
                try:
                    r = await c.get(u, params=pr)
                    if r.status_code != 200:
                        st[f'http_{r.status_code}'] += 1
                    else:
                        d = r.json(); out[q] = [norm(str(x)) for x in (d[1] if isinstance(d, list) and len(d) > 1 else [])]; st['ok'] += 1
                except Exception as e:                        # noqa: BLE001
                    st[type(e).__name__] += 1
                await asyncio.sleep(pause)
    await asyncio.gather(*(worker(p) for p in proxies))
    return out, dict(st)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'exists_other_en_job.json'), encoding='utf-8'))
    try:
        from utils.proxy_pool import ProxyPool
    except ImportError:
        from proxy_pool import ProxyPool
    proxies = list(dict.fromkeys(ProxyPool.get_all_proxies()))
    print(f"адресов {len(proxies)}", flush=True)
    box = unbox(os.path.join(a.out_base, 'planner_deep', 'inbox.pem'), os.path.join(ROOT, job['inbox']))
    rnd = random.Random(4); wd = [w for ks in box.values() for k in ks for w in norm(k).split() if w not in ('solicitors', 'solicitor', 'london', 'in')]
    box['контроль: случайные слова'] = sorted({f"{rnd.choice(wd)} {rnd.choice(wd)} solicitors london" for _ in range(300)})
    keys = sorted({norm(k) for ks in box.values() for k in ks}); res = {}
    pairs = [f'{t} {s}' for t in [t for d in (1, 2) for t in words(d)] for s in ('solicitors london', 'solicitor london')]
    for e in job['engines']:
        t0 = time.time(); out, st = asyncio.run(ask(e, [k[:-1] for k in keys], proxies, job['pause']))
        know = {k for k in keys if k in out.get(k[:-1], [])}
        print(f"{e}: {st}, {time.time() - t0:.0f} с", flush=True)
        for nm, ks in box.items():
            ks = {norm(k) for k in ks}; seen = {k for k in ks if k[:-1] in out}
            print(f"   {nm}: спросили {len(seen)}, знает {len(seen & know)}, {len(seen & know) / max(len(seen), 1):.0%}", flush=True)
        found = {x for v in out.values() for x in v if two(x)}
        out2, st2 = asyncio.run(ask(e, pairs, proxies, job['pause'])) if st.get('ok') else ({}, {})
        found2 = {x for v in out2.values() for x in v if two(x)}
        print(f"   пары букв: {st2}, ключей с обоими словами {len(found2)}; всего {len(found | found2)}", flush=True)
        res[e] = {'know': sorted(know), 'found': sorted(found | found2)}
    export('exists-other-' + job['tag'], res)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
