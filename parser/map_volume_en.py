"""
Map Volume EN v0.1 — частота планировщика Google для подсказок ночного сбора (parser/map_crawl_en.py) и готовых живых попыток соседнего чата. Нужна для счёта: новая карта
сравнивается со старой только по чистым ключам с частотой (Andrew 01.01.2027, 19:53). Запросы к планировщику бесплатны, модуль сервиса только читается, сервис не трогается.
Подсказки Google здесь не спрашиваются. Берутся подсказки, где есть хотя бы половина слов сида; частота — мир у прежних сидов (у них «с частотой» — хотя бы в одной стране) и
Великобритания у новых. По «iphone repair» планировщик данных не даёт, по «iphone repairs» — даёт: слово заменяется, как в parser/planner_en.py.
Вместе с частотой хранится отпечаток помесячного ряда и близкие варианты: одна строка планировщика — один запрос. Ответы — в out/map-rebuild, наружу — зашифрованными.
На экран — только числа.
"""
import argparse
import asyncio
import glob
import gzip
import hashlib
import importlib.util
import json
import os
import re
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from parser.map_data_en import write                                                     # noqa: E402
from parser.planner_en import clean, fits                                                # noqa: E402
from parser.raw_count_en import slug_of                                                  # noqa: E402

MAP_VOLUME_EN_BUILD = 'map_volume_en_0.1'
YEARS = {'start': {'year': 2023, 'month': 'JANUARY'}, 'end': {'year': 2026, 'month': 'NOVEMBER'}}
norm = lambda s: ' '.join(str(s).lower().split())


def lines(path):
    with gzip.open(path, 'rt', encoding='utf-8') as g:
        for line in g:
            yield json.loads(line)


def gather(out_base, job):
    """сид → подсказки ночного сбора и живых попыток"""
    by = {}
    for pat in job['sources']:
        for f in sorted(glob.glob(os.path.join(out_base, pat))):
            g = lines(f)
            if f.endswith('.trace.jsonl.gz'):                                             # живой разбор (limit-live): сид — в имени файла, подсказки — шестым полем
                seed, col = next((s for s in job['seeds'] if slug_of(s) == os.path.basename(f)[:-len('.trace.jsonl.gz')]), ''), 5
            else:
                seed, col = norm(next(g)['seed']), 7
            if seed in job['seeds']:
                box = by.setdefault(seed, set())
                for r in g:
                    box.update(norm(t) for t in r[col])
    return by


async def work(a):
    import httpx
    job = json.load(open(os.path.join(ROOT, 'ops', 'map_volume_en_job.json'), encoding='utf-8'))
    sp = importlib.util.spec_from_file_location('kp', os.path.join(a.app, 'utils', 'keyword_planner.py'))
    mod = importlib.util.module_from_spec(sp); sys.modules['kp'] = mod; sp.loader.exec_module(mod)
    d = os.path.join(a.out_base, 'map-rebuild'); os.makedirs(d, exist_ok=True)
    print(f"{MAP_VOLUME_EN_BUILD}: модуль планировщика {mod.BUILD}, сидов в задании {len(job['seeds'])}", flush=True)
    t00, calls = time.time(), 0
    async with httpx.AsyncClient(timeout=180) as client:
        lang = await mod._lang_constant(client, 'en')

        async def post(part, geo, depth=0):
            nonlocal calls
            body = {'keywords': part, 'historicalMetricsOptions': {'yearMonthRange': YEARS}, 'keywordPlanNetwork': 'GOOGLE_SEARCH', 'language': lang}
            if geo:
                body['geoTargetConstants'] = [geo]
            for n in range(4):
                try:
                    calls += 1
                    return (await mod._post(client, "customers/%s:generateKeywordHistoricalMetrics" % mod._customer_id(), body)).get('results') or []
                except Exception as e:                        # noqa: BLE001
                    s = str(e)
                    if len(part) > 1 and depth < 13 and re.search(r'INVALID|KEYWORD', s):      # Google отверг пачку из-за ключа: делим пополам
                        return await post(part[:len(part) // 2], geo, depth + 1) + await post(part[len(part) // 2:], geo, depth + 1)
                    if re.search(r'RESOURCE_EXHAUSTED|429|QUOTA|UNAVAILABLE|50\d|Timeout|timeout', s) and n < 3:
                        await asyncio.sleep(20 * (n + 1)); continue
                    print('  ошибка', re.sub(r'\d[\d-]{5,}', '…', f'{type(e).__name__}: {e}')[:120], flush=True)
                    return []
        for seed, box in sorted(gather(a.out_base, job).items()):
            slug, t0, cc = slug_of(seed), time.time(), job['seeds'][seed]
            geo = None if cc == 'world' else await mod._geo_constant(client, cc)
            stems = [w[:6] for w in seed.replace("'", '').split() if len(w) > 2]
            swap = (job.get('swap') or {}).get(seed)
            f = os.path.join(d, f'volume-{slug}.json.gz')
            have = json.load(gzip.open(f, 'rt', encoding='utf-8')) if os.path.isfile(f) else {'seed': seed, 'geo': cc, 'asked': [], 'rows': []}
            asked, q = set(have['asked']), {}
            for k in box:
                if 2 * sum(any(w.startswith(s) for w in k.replace("'", '').split()) for s in stems) < len(stems):
                    continue
                x = clean(k)
                y = ' '.join(swap[1] if w == swap[0] else w for w in x.split()) if swap else x
                if fits(y) and x not in asked:
                    q.setdefault(y, []).append(x)
            qs = sorted(q); n = 0
            for i in range(0, len(qs), 10000):
                for it in await post(qs[i:i + 10000], geo):
                    m = it.get('keywordMetrics') or {}
                    v = mod._metric_row(m).get('volume') or 0
                    n += 1
                    if v:
                        ser = [int(x.get('monthlySearches') or 0) for x in m.get('monthlySearchVolumes') or []]
                        names = [z for z in [it.get('text')] + list(it.get('closeVariants') or []) if z]
                        have['rows'].append([sorted({o for z in names for o in q.get(z, (z,))}), v, hashlib.sha256(json.dumps(ser).encode()).hexdigest()[:10]])
            have['asked'] = sorted(asked | {x for v in q.values() for x in v})
            with gzip.open(f + '.tmp', 'wt', encoding='utf-8') as g:
                json.dump(have, g, ensure_ascii=False)
            os.replace(f + '.tmp', f)
            print(f"{seed} ({cc}): подсказок {len(box)}, спрошено сейчас {len(qs)}, строк ответа {n}, с частотой всего {len(have['rows'])}; {time.time() - t0:.0f} с", flush=True)
            write(d, f'volume-{slug}', {'seed': seed, 'geo': cc, 'asked': len(have['asked']), 'rows': have['rows']}, t0)
    print(f'ИТОГ: обращений к планировщику {calls}, {time.time() - t00:.0f} с', flush=True)
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--app', required=True)
    return asyncio.run(work(ap.parse_args(argv)))


if __name__ == '__main__':
    raise SystemExit(main())
