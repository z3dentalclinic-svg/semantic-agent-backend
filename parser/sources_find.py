"""
Sources Find v0.1 — ОТДЕЛЬНЫЙ ЗАМЕР (Andrew 27.12.2026, 21:14): где у досок объявлений, справочников и маркетплейсов лежат подсказки поиска.
Открывает главную страницу сайта и её скрипты, выписывает адреса со словами suggest / autocomplete / typeahead. Сайт отказал — дальше не идёт.
Рабочие парсеры, карта и сервис не меняются, платных вызовов нет.
"""
import argparse
import asyncio
import json
import os
import random
import re
from urllib.parse import urljoin, urlparse

from parser.deep_prefix_en import ROOT
from parser.sources_world import client, pool

WORD = re.compile(r'(?i)suggest|autocomplet|typeahead|auto-complete|autosug|searchhint|/ac[/?]|quicksearch|instantsearch')
STR = re.compile(r'''["'`]([^"'`\\s<>]{4,220})["'`]''')
URLISH = re.compile(r'(?i)^(https?:)?/|\.(php|json|aspx|jsp|do)\b|[a-z0-9_-]+/[a-z0-9_{}$.-]+|\?')


def grab(t):
    t = t.replace('\\u002F', '/').replace('\\/', '/')
    return {s for s in STR.findall(t) if WORD.search(s) and URLISH.search(s) and not re.search(r'\.(css|svg|png|woff2?|scss|tsx?|vue|map|jpg)\b', s, re.I)}


async def site(url, ps, rnd, lock):
    async with lock:
        last = ''
        for p in rnd.sample(ps, 3):
            try:
                async with client(p, 'en') as c:
                    r = await c.get(url)
                    if r.status_code != 200:
                        last = f'код {r.status_code}'; await asyncio.sleep(2); continue
                    h = r.text; found = grab(h); srcs = []
                    for s in re.findall(r'''(?:src|href)=["']([^"']+?\.m?js(?:\?[^"']*)?)["']''', h):
                        u = urljoin(str(r.url), s.replace('&amp;', '&'))
                        if u not in srcs and not re.search(r'(?i)google|facebook|gtm|analytic|consent|onetrust|didomi|hotjar|sentry|recaptcha|doubleclick|criteo|tiktok', u):
                            srcs.append(u)
                    n = 0
                    for u in srcs[:30]:
                        try:
                            x = await c.get(u)
                            if x.status_code == 200:
                                n += 1; found |= grab(x.text)
                        except Exception:                     # noqa: BLE001
                            pass
                        await asyncio.sleep(0.2)
                    host = urlparse(str(r.url)).netloc
                    full = sorted(found, key=lambda s: (not re.search(r'(?i)^(https?:)?//', s), len(s)))[:14]
                    return f"САЙТ {host} страница {len(h)}, скриптов {n} из {len(srcs)}: " + (' | '.join(full) if full else 'адресов не видно')
            except Exception as e:                            # noqa: BLE001
                last = type(e).__name__; await asyncio.sleep(1)
        return f"САЙТ {urlparse(url).netloc} не открылся: {last}"


async def run(job):
    ps, rnd, lock = pool(), random.Random(9), asyncio.Semaphore(8)
    print(f"сайтов {len(job['sites'])}", flush=True)
    for f in asyncio.as_completed([site(u, ps, rnd, lock) for u in job['sites']]):
        print((await f)[:1500], flush=True)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--app', default='')
    ap.parse_args(argv)
    asyncio.run(run(json.load(open(os.path.join(ROOT, 'ops', 'sources_find_job.json'), encoding='utf-8'))))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
