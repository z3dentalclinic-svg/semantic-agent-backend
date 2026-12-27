"""
Exists More EN v0.1 — ОТДЕЛЬНЫЙ ночной ЗАМЕР (Andrew 27.12.2026, 03:39): знают ли пропуски подсказки DuckDuckGo, Brave, Yandex, Ecosia, Qwant.
Небольшая случайная выборка каждого списка, ключ без последней буквы, спокойный темп (один запрос в 2 с на адрес).
"""
import argparse
import asyncio
import collections
import json
import os
import random

import httpx

from parser.deep_prefix_en import ROOT, norm
from parser.exists_other_en import UA
from parser.planner_deep_en import export, unbox

second = lambda d: d[1] if isinstance(d, list) and len(d) > 1 and isinstance(d[1], list) else []
ENG = {
    'duckduckgo': ('https://duckduckgo.com/ac/', lambda q: {'q': q, 'kl': 'uk-en'}, lambda d: [x.get('phrase', '') for x in d if isinstance(x, dict)]),
    'brave': ('https://search.brave.com/api/suggest', lambda q: {'q': q, 'country': 'gb'}, second),
    'yandex': ('https://suggest.yandex.com/suggest-ff.cgi', lambda q: {'part': q, 'uil': 'en'}, second),
    'ecosia': ('https://ac.ecosia.org/autocomplete', lambda q: {'q': q, 'type': 'list', 'mkt': 'en-gb'}, second),
    'qwant': ('https://api.qwant.com/v3/suggest', lambda q: {'q': q, 'locale': 'en_GB'}, lambda d: [x.get('value', '') for x in ((d.get('data') or {}).get('items') or [])]),
}


async def ask(e, qs, proxies, pause):
    url, params, parse = ENG[e]; out, st, todo = {}, collections.Counter(), list(qs)

    async def worker(p):
        async with httpx.AsyncClient(proxy=p, timeout=12, headers={'User-Agent': UA, 'Accept-Language': 'en-GB,en;q=0.9'}, follow_redirects=True) as c:
            while todo and not (sum(st.values()) > 80 and st['ok'] < 0.5 * sum(st.values())):
                q = todo.pop()
                try:
                    r = await c.get(url, params=params(q))
                    if r.status_code == 200:
                        out[q] = [norm(str(x)) for x in parse(r.json())]; st['ok'] += 1
                    else:
                        st[f'http_{r.status_code}'] += 1
                except Exception as ex:                       # noqa: BLE001
                    st[type(ex).__name__] += 1
                await asyncio.sleep(pause)
    await asyncio.gather(*(worker(p) for p in proxies))
    return out, dict(st)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'exists_more_en_job.json'), encoding='utf-8'))
    try:
        from utils.proxy_pool import ProxyPool
    except ImportError:
        from proxy_pool import ProxyPool
    proxies, rnd = list(dict.fromkeys(ProxyPool.get_all_proxies())), random.Random(6)
    box = unbox(os.path.join(a.out_base, 'planner_deep', 'inbox.pem'), os.path.join(ROOT, job['inbox']))
    wd = [w for ks in box.values() for k in ks for w in norm(k).split() if w not in ('solicitors', 'solicitor', 'london', 'in')]
    box['контроль: случайные слова'] = [f"{rnd.choice(wd)} {rnd.choice(wd)} solicitors london" for _ in range(300)]
    box = {n: rnd.sample(sorted({norm(k) for k in ks if ' ' in norm(k)}), min(job['sample'], len(set(ks)))) for n, ks in box.items() if n in job['groups']}
    res = {}
    for e in ENG:
        out, st = asyncio.run(ask(e, sorted({k[:-1] for ks in box.values() for k in ks}), proxies, job['pause']))
        print(f"{e}: {st}; " + '; '.join(f"{n} {sum(k in out.get(k[:-1], []) for k in ks)} из {sum(k[:-1] in out for k in ks)}" for n, ks in box.items()), flush=True)
        res[e] = {n: [k for k in ks if k in out.get(k[:-1], [])] for n, ks in box.items()}
    export('exists-more-' + job['tag'], res)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
