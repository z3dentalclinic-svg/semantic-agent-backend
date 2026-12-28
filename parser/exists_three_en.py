"""
Exists Three EN v0.1 — ОТДЕЛЬНЫЙ ЗАМЕР, пробный парсер (Andrew 28.12.2026, 01:08–01:09): видят ли подсказки Yahoo, Bing и Яндекса
135 настоящих пропусков Semrush и с какого начала их можно достать.
  Шаг 1  полная фраза: вернул ли источник её саму или её продолжение (значит, запрос ему известен).
  Шаг 2  начала фразы: «два слова с буквой» (w2), три слова с буквой (w3) … и фраза без последней буквы (letter).
Контроль — те же фразы с выдуманным словом внутри: Yahoo дописывает слова сам, без контроля его «знает» ничего не значит.
Адреса — пул сервиса, один запрос в 0,6 с на адрес, остановка при доле сбоев выше 10%, несделанные запросы повторяются один раз.
Парсеры, карта, фильтры и сервис не меняются. На экран — только числа; подсказки — зашифрованной выгрузкой.
"""
import argparse
import asyncio
import collections
import json
import os
import time

import httpx

from parser.deep_prefix_en import ROOT, norm
from parser.planner_deep_en import export, unbox

UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36'
YAHOO = {'GB': 'https://uk.search.yahoo.com/sugg/gossip/gossip-uk-ura/', 'US': 'https://search.yahoo.com/sugg/gossip/gossip-us-ura/'}
LR = {'GB': '10393', 'US': '84'}                             # регион Яндекса: Лондон, США
ENGINES = {
    'bing': lambda q, cc: ('https://api.bing.com/osjson.aspx', {'query': q, 'mkt': f'en-{cc}', 'cc': cc}),
    'yahoo': lambda q, cc: (YAHOO[cc], {'command': q, 'output': 'fxjson', 'nresults': '20'}),
    'yandex': lambda q, cc: ('https://suggest.yandex.com/suggest-ff.cgi', {'part': q, 'uil': 'en'}),
    'yandex_lr': lambda q, cc: ('https://suggest.yandex.com/suggest-ff.cgi', {'part': q, 'uil': 'en', 'lr': LR[cc]}),
}
loose = lambda s: norm(norm(s).replace('’', "'").replace("'", '').replace('-', ' '))   # women's = womens, no-fault = no fault


def starts(k):
    """Начала ключа → запрос: full — вся фраза, wN — N слов и первая буква следующего, letter — без последней буквы."""
    w = k.split(); out = {'full': k, 'letter': k[:-1]}
    for n in range(2, len(w)):
        out[f'w{n}'] = ' '.join(w[:n]) + ' ' + w[n][:1]
    return out


def seen(k, sug):
    """Полная фраза: 'сама' — источник вернул её саму, 'продолжение' — её же с хвостом, '' — не видит."""
    lk, ls = loose(k), [loose(x) for x in sug]
    return 'сама' if lk in ls else 'продолжение' if any(x.startswith(lk + ' ') for x in ls) else ''


has = lambda k, sug: loose(k) in [loose(x) for x in sug]


async def ask(engine, qs, proxies, pause):
    out, st, todo = {}, collections.Counter(), list(qs)

    async def worker(p):
        async with httpx.AsyncClient(proxy=p, timeout=12, headers={'User-Agent': UA}, follow_redirects=True) as c:
            while todo:
                n = sum(v for k, v in st.items() if k != 'пусто')
                if n > 200 and (n - st['ok']) / n > 0.1:
                    return
                q, cc = todo.pop(); u, pr = ENGINES[engine](q, cc)
                try:
                    r = await c.get(u, params=pr, headers={'Accept-Language': f'en-{cc},en;q=0.9'})
                    if r.status_code == 204:                  # Bing: подсказок нет
                        out[q, cc] = []; st['ok'] += 1; st['пусто'] += 1
                    elif r.status_code != 200:
                        st[f'http_{r.status_code}'] += 1
                    else:
                        d = r.json()
                        out[q, cc] = [norm(str(x)) for x in (d[1] if isinstance(d, list) and len(d) > 1 and isinstance(d[1], list) else [])]
                        st['ok'] += 1
                        if not out[q, cc]:
                            st['пусто'] += 1
                except Exception as e:                        # noqa: BLE001
                    st[type(e).__name__] += 1
                await asyncio.sleep(pause)
    await asyncio.gather(*(worker(p) for p in proxies))
    return out, dict(st)


def report(e, keys, ctrl, out):
    for nm, ks in (('ключи', keys), ('контроль', ctrl)):
        got = [(k, cc) for k, cc in ks if (k, cc) in out]
        s = collections.Counter(seen(k, out[k, cc]) for k, cc in got)
        let = sum(1 for k, cc in ks if (k[:-1], cc) in out and has(k, out[k[:-1], cc]))
        print(f"   {e}, {nm}: ответ есть по {len(got)} из {len(ks)}; полная фраза — вернул саму {s['сама']}, продолжение {s['продолжение']}, "
              f"не видит {s['']}; без последней буквы вернул {let}", flush=True)
    vis = [(k, cc) for k, cc in keys if (k, cc) in out and seen(k, out[k, cc])]
    w2 = sum(1 for k, cc in vis if (starts(k).get('w2'), cc) in out and has(k, out[starts(k)['w2'], cc]))
    print(f"   {e}: видит {len(vis)}; из них достаёт по двум словам с буквой {w2}", flush=True)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'exists_three_en_job.json'), encoding='utf-8'))
    try:
        from utils.proxy_pool import ProxyPool
    except ImportError:
        from proxy_pool import ProxyPool
    proxies = list(dict.fromkeys(ProxyPool.get_all_proxies()))
    print(f"адресов {len(proxies)}", flush=True)
    box = unbox(os.path.join(a.out_base, 'planner_deep', 'inbox.pem'), os.path.join(ROOT, job['inbox']))
    keys = [(norm(x['k']), x['cc']) for x in box['keys']]; ctrl = [(norm(x['k']), x['cc']) for x in box['ctrl']]
    qs = sorted({(q, cc) for k, cc in keys for q in starts(k).values()} | {(q, cc) for k, cc in ctrl for q in (k, k[:-1])})
    print(f"ключей {len(keys)}, контрольных фраз {len(ctrl)}, запросов на источник {len(qs)}", flush=True)
    res = {}
    for e in job['engines']:
        t0 = time.time(); out, st = asyncio.run(ask(e, qs, proxies, job['pause']))
        miss = [x for x in qs if x not in out]
        if miss and len(miss) < len(qs) / 2:                  # один повтор несделанных запросов
            o2, s2 = asyncio.run(ask(e, miss, proxies, job['pause'])); out.update(o2); st['повтор'] = len(o2)
        print(f"{e}: {st}, {time.time() - t0:.0f} с", flush=True)
        report(e, keys, ctrl, out)
        res[e] = [[q, cc, v] for (q, cc), v in sorted(out.items())]
    export('exists-three-' + job['tag'], res)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
