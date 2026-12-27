"""
Planner Modes EN v0.1 — ОТДЕЛЬНЫЙ ночной опыт (Andrew 27.12.2026, 03:39: «может в планировщике как-то можно искать»).
Какие режимы Google Ads API отдают реальные запросы сверх запроса по одному слову: пачки до 20 ключей, рекурсия, другая география, партнёрская
сеть, сайты каталогов, темы ключей, рекомендации. Модуль сервиса только читается, в аккаунте ничего не создаётся, запросы бесплатны.
Затравки — живые ключи подсказок с обоими словами из опыта deep_triple_en. На экран — числа, ключи — зашифрованной выгрузкой.
"""
import argparse
import asyncio
import gzip
import hashlib
import importlib.util
import json
import os
import random
import re
import sys
import time

from parser.deep_prefix_en import ROOT, norm
from parser.export_en import WIDTH, seal

two = lambda k: 'solicitor' in k and 'london' in k
clip = lambda e: re.sub(r'\d[\d-]{5,}', '…', f"{type(e).__name__}: {e}")[:220]


class Box:
    def __init__(self, mod, client, t0, limit):
        self.mod, self.client, self.t0, self.limit = mod, client, t0, limit
        self.found, self.calls, self.errors = {}, 0, []        # ключ → [режимы, частота]

    def late(self):
        return time.time() - self.t0 > self.limit

    async def ideas(self, mode, extra, geo, net='GOOGLE_SEARCH', lang='en'):
        m, base = self.mod, {'keywordPlanNetwork': net, 'pageSize': 10000}
        if lang:
            base['language'] = await m._lang_constant(self.client, lang)
        if geo:
            base['geoTargetConstants'] = [geo]
        base.update(extra)
        got, token = set(), None
        while True:
            body = {**base, **({'pageToken': token} if token else {})}
            self.calls += 1
            try:
                d = await m._post(self.client, "customers/%s:generateKeywordIdeas" % m._customer_id(), body)
            except Exception as e:                            # noqa: BLE001
                self.errors.append(f"{mode}: {clip(e)}")
                break
            for it in d.get('results') or []:
                t = norm(it.get('text') or '')
                got.add(t)
                if two(t):
                    o = self.found.setdefault(t, [set(), {}])
                    o[0].add(mode)
                    o[1][mode] = m._metric_row(it.get('keywordIdeaMetrics')).get('volume')
            token = d.get('nextPageToken')
            if not token:
                break
        return got


async def run(job, mod, seeds):
    import httpx
    t0 = time.time()
    async with httpx.AsyncClient(timeout=90) as client:
        b = Box(mod, client, t0, job['limit_s'])
        gb = await mod._geo_constant(client, 'gb')
        rows = await mod._search(client, "SELECT geo_target_constant.id, geo_target_constant.canonical_name, geo_target_constant.target_type FROM geo_target_constant "
                                         "WHERE geo_target_constant.country_code = 'GB' AND geo_target_constant.name = 'London'")
        lon = [r['geoTargetConstant'] for r in rows]
        print('London в справочнике:', [(x['id'], x.get('targetType'), x.get('canonicalName')) for x in lon])
        lon = f"geoTargetConstants/{lon[0]['id']}" if lon else None
        base = set()
        for w in job['words']:
            base |= {k for k in await b.ideas('слово', {'keywordSeed': {'keywords': [w]}}, gb) if two(k)}
        print(f"одно слово: ключей {len(base)}", flush=True)
        batches = [seeds[i:i + 20] for i in range(0, len(seeds), 20)]
        modes = [('20, Британия', gb, 'GOOGLE_SEARCH', 'en'), ('20, без географии', None, 'GOOGLE_SEARCH', 'en'), ('20, Лондон', lon, 'GOOGLE_SEARCH', 'en'),
                 ('20, партнёры', gb, 'GOOGLE_SEARCH_AND_PARTNERS', 'en'), ('20, все языки', gb, 'GOOGLE_SEARCH', None)]
        probe = batches[:job['probe']]
        for name, geo, net, lang in modes:
            s = set()
            for x in probe:
                s |= {k for k in await b.ideas(name, {'keywordSeed': {'keywords': x}}, geo, net, lang) if two(k)}
            print(f"{name}: пачек {len(probe)}, ключей {len(s)}, сверх одного слова {len(s - base)}; {time.time() - t0:.0f} с", flush=True)
        for site in job['sites']:
            s = {k for k in await b.ideas('каталоги', {'siteSeed': {'site': site}}, gb) if two(k)}
            print(f"каталог {site}: ключей {len(s)}, сверх одного слова {len(s - base)}", flush=True)
        # по одному ключу: каждая затравка отдельно — другой набор, чем у пачки
        s = set()
        for x in seeds[:job['single']]:
            if b.late():
                break
            s |= {k for k in await b.ideas('по одному', {'keywordSeed': {'keywords': [x]}}, gb) if two(k)}
        print(f"по одному, затравок {job['single']}: ключей {len(s)}, сверх одного слова {len(s - base)}; {time.time() - t0:.0f} с", flush=True)
        done, wave, used = set(), 1, set(seeds)
        todo = batches[job['probe']:]
        while todo and not b.late() and wave <= job['waves']:
            before = len(b.found)
            n = 0
            for x in todo:
                if b.late():
                    break
                n += 1
                await b.ideas(f'волна {wave}', {'keywordSeed': {'keywords': x}}, gb)
            print(f"волна {wave}: пачек {n} из {len(todo)}, всего ключей {len(b.found)}, прирост {len(b.found) - before}; {time.time() - t0:.0f} с", flush=True)
            fresh = sorted(k for k in b.found if k not in used and len(k) <= 80 and len(k.split()) <= 10)
            used |= set(fresh)
            random.Random(wave).shuffle(fresh)
            todo, wave = [fresh[i:i + 20] for i in range(0, len(fresh), 20)], wave + 1
        # темы ключей и рекомендации: только чтение
        themes = {}
        for q in job['words'] + seeds[:job['themes']]:
            try:
                d = await mod._post(client, 'keywordThemeConstants:suggest', {'queryText': q, 'countryCode': 'GB', 'languageCode': 'en'})
                themes[q] = [x.get('displayName') for x in d.get('keywordThemeConstants') or []]
            except Exception as e:                            # noqa: BLE001
                b.errors.append(f"темы: {clip(e)}"); break
        al = {norm(x) for v in themes.values() for x in v if x}
        print(f"темы ключей: запросов {len(themes)}, разных тем {len(al)}, с обоими словами {sum(two(x) for x in al)}", flush=True)
        try:
            d = await mod._post(client, "customers/%s/recommendations:generate" % mod._customer_id(), {
                'recommendationTypes': ['KEYWORD'], 'advertisingChannelType': 'SEARCH', 'seedInfo': {'keywordSeeds': job['words'], 'urlSeed': job['url']},
                'countryCodes': ['GB'], 'languageCodes': ['en']})
            rec = [norm(((r.get('keywordRecommendation') or {}).get('keyword') or {}).get('text') or '') for r in d.get('recommendations') or []]
        except Exception as e:                                # noqa: BLE001
            rec = []; b.errors.append(f"рекомендации: {clip(e)}")
        print(f"рекомендации: ключей {len(rec)}, с обоими словами {sum(two(x) for x in rec)}", flush=True)
        print('обращений к планировщику', b.calls, '| ошибок', len(b.errors), '|', sorted(set(b.errors))[:6])
    return {'keys': {k: [sorted(o[0]), o[1]] for k, o in b.found.items()}, 'themes': themes, 'rec': rec, 'errors': b.errors[:50], 'calls': b.calls}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--app', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'planner_modes_en_job.json'), encoding='utf-8'))
    keys = set()
    with gzip.open(os.path.join(a.out_base, job['trace']), 'rt', encoding='utf-8') as f:
        for line in f:
            keys.update(k for k in map(norm, json.loads(line)['res']) if two(k) and len(k) <= 80 and len(k.split()) <= 10)
    seeds = sorted(keys); random.Random(1).shuffle(seeds)
    print('затравок:', len(seeds))
    sp = importlib.util.spec_from_file_location('kp_service', os.path.join(a.app, 'utils', 'keyword_planner.py'))
    mod = importlib.util.module_from_spec(sp); sys.modules['kp_service'] = mod; sp.loader.exec_module(mod)
    if not mod.is_configured():
        print('планировщик на сервере выключен'); return 1
    res = asyncio.run(run(job, mod, seeds))
    data = gzip.compress(json.dumps(res, ensure_ascii=False).encode('utf-8'), 9)
    z, name = seal(data, os.path.join(ROOT, 'ops', 'export_pub_deep_prefix.pem')), f"planner-modes-{job['tag']}"
    print(f"#EK {name} {hashlib.sha256(data).hexdigest()} {len(data)} {z['key']}")
    for i in range(0, len(z['data']), WIDTH):
        print(f"#ED {name} {z['data'][i:i + WIDTH]}")
    print(f"#EE {name}", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
