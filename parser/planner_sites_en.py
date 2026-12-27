"""
Planner Sites EN v0.1 — ОТДЕЛЬНЫЙ опыт (Andrew 27.12.2026, 03:17: «а что на счёт других источников гугла»).
Планировщик Google отдаёт идеи не только по слову (keywordSeed), но и по сайту (siteSeed) и по странице вместе со словом
(keywordAndUrlSeed). Сервис этих режимов не использует. Вопрос: сколько ключей со словами сида они дают и что из них нам неизвестно.
Модуль сервиса только читается. Запросы бесплатны. На экран — числа, ключи — зашифрованной выгрузкой.
Сайты — первая страница обычной выдачи по сиду, без отбора (ops/planner_sites_en_job.json).
"""
import argparse
import asyncio
import gzip
import hashlib
import json
import os
import re
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


async def fetch(mod, client, country, extra, pages):
    base = await mod._targeting(client, country, 'en')
    base.update(extra)
    base['pageSize'] = 10000
    out, token, n = {}, None, 0
    while n < pages:
        body = dict(base)
        if token:
            body['pageToken'] = token
        data = await mod._post(client, "customers/%s:generateKeywordIdeas" % mod._customer_id(), body)
        n += 1
        for item in data.get('results') or []:
            t = ' '.join(str(item.get('text') or '').lower().split())
            if t:
                out[t] = mod._metric_row(item.get('keywordIdeaMetrics')).get('volume')
        token = data.get('nextPageToken')
        if not token:
            break
        await asyncio.sleep(1.2)
    return out, n, bool(token)


async def run(job, mod):
    import httpx
    res, words = {}, job['words']
    async with httpx.AsyncClient(timeout=90) as client:
        tasks = [('слово', w, {'keywordSeed': {'keywords': [w]}}) for w in job['seeds']]
        tasks += [('сайт', s, {'siteSeed': {'site': s}}) for s in job['sites']]
        tasks += [('страница+слово', u, {'keywordAndUrlSeed': {'url': u, 'keywords': [job['seeds'][0]]}}) for u in job['pages_url']]
        for kind, name, extra in tasks:
            t0 = time.time()
            try:
                got, n, more = await fetch(mod, client, job['country'], extra, job['pages'])
                err = ''
            except Exception as e:                            # noqa: BLE001
                got, n, more, err = {}, 0, False, re.sub(r'\d[\d-]{5,}', '…', f"{type(e).__name__}: {e}")[:200]
            keep = {k: v for k, v in got.items() if all(w in k for w in words)}
            res[f'{kind}|{name}'] = {'all': len(got), 'pages': n, 'more': more, 'error': err, 'keys': keep, 'one': {k: v for k, v in got.items() if words[0] in k and k not in keep}}
            print(f"{kind} {name}: идей {len(got)}, страниц {n}{', есть ещё' if more else ''}, со словами {'+'.join(words)} {len(keep)}, {time.time() - t0:.0f} с{'; ошибка ' + err if err else ''}", flush=True)
            await asyncio.sleep(1.2)
    return res


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    ap.add_argument('--app', required=True)
    a = ap.parse_args(argv)
    import importlib.util
    sp = importlib.util.spec_from_file_location('kp_service', os.path.join(a.app, 'utils', 'keyword_planner.py'))
    mod = importlib.util.module_from_spec(sp); sys.modules['kp_service'] = mod; sp.loader.exec_module(mod)
    if not mod.is_configured():
        print('планировщик на сервере выключен'); return 1
    from parser.export_en import WIDTH, seal
    job = json.load(open(os.path.join(ROOT, 'ops', 'planner_sites_en_job.json'), encoding='utf-8'))
    res = asyncio.run(run(job, mod))
    print('разных ключей со словами сида:', len({k for r in res.values() for k in r['keys']}))
    data = gzip.compress(json.dumps(res, ensure_ascii=False).encode('utf-8'), 9)
    z, name = seal(data, os.path.join(ROOT, 'ops', 'export_pub_deep_prefix.pem')), f"planner-sites-{job['tag']}"
    print(f"#EK {name} {hashlib.sha256(data).hexdigest()} {len(data)} {z['key']}")
    for i in range(0, len(z['data']), WIDTH):
        print(f"#ED {name} {z['data'][i:i + WIDTH]}")
    print(f"#EE {name}", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
