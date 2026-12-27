"""
Sources Try v0.1 — ОТДЕЛЬНЫЙ ЗАМЕР (Andrew 27.12.2026, 21:14): найденные адреса подсказок местных сайтов.
context — кусок скрипта сайта вокруг адреса, чтобы узнать имена параметров; try — один-два запроса по адресу, код ответа и начало ответа.
Рабочие парсеры, карта и сервис не меняются, платных вызовов нет.
"""
import argparse
import asyncio
import json
import os
import random
import re
from urllib.parse import quote, urljoin

from parser.deep_prefix_en import ROOT
from parser.sources_world import client, pool

SKIP = re.compile(r'(?i)google|facebook|gtm|analytic|consent|onetrust|didomi|hotjar|sentry|recaptcha|doubleclick|criteo|tiktok')


async def context(url, pats, ps, rnd, lock):
    async with lock:
        for p in rnd.sample(ps, 3):
            try:
                async with client(p, 'en') as c:
                    r = await c.get(url)
                    if r.status_code != 200:
                        await asyncio.sleep(2); continue
                    out, T = [], [r.text]
                    for s in dict.fromkeys(re.findall(r'''(?:src|href)=["']([^"']+?\.m?js(?:\?[^"']*)?)["']''', r.text)):
                        u = urljoin(str(r.url), s.replace('&amp;', '&'))
                        if not SKIP.search(u) and len(T) < 60:
                            try:
                                x = await c.get(u); T.append(x.text if x.status_code == 200 else '')
                            except Exception:                 # noqa: BLE001
                                pass
                            await asyncio.sleep(0.15)
                    for t in T:
                        t = t.replace('\\u002F', '/').replace('\\/', '/')
                        for pat in pats:
                            for m in list(re.finditer(re.escape(pat), t))[:2]:
                                out.append(re.sub(r'\s+', ' ', t[max(0, m.start() - 220):m.end() + 260]))
                    return f"КОНТЕКСТ {url}: " + (' ### '.join(list(dict.fromkeys(out))[:3]) or 'не найден')
            except Exception:                                 # noqa: BLE001
                await asyncio.sleep(1)
        return f"КОНТЕКСТ {url}: не открылся"


async def attempt(name, url, q, h, ps, rnd, lock):
    async with lock:
        res = ''
        for p in rnd.sample(ps, 2):
            try:
                async with client(p, 'en') as c:
                    r = await c.get(url.replace('{q}', quote(q)), headers=h or {})
                    res = f"код {r.status_code} {r.headers.get('content-type', '?')[:24]} {len(r.content)}: " + re.sub(r'\s+', ' ', r.text)[:520]
                    if r.status_code == 200:
                        break
            except Exception as e:                            # noqa: BLE001
                res = type(e).__name__
            await asyncio.sleep(2)
        return f"ПРОБА {name} [{q}] {res}"


async def run(job):
    ps, rnd, lock = pool(), random.Random(12), asyncio.Semaphore(8)
    J = [context(u, pats, ps, rnd, lock) for u, pats in job.get('context', [])] + [attempt(n, u, q, h, ps, rnd, lock) for n, u, q, h in job.get('try', [])]
    for f in asyncio.as_completed(J):
        print((await f)[:1700], flush=True)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--app', default='')
    ap.parse_args(argv)
    asyncio.run(run(json.load(open(os.path.join(ROOT, 'ops', 'sources_try_job.json'), encoding='utf-8'))))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
