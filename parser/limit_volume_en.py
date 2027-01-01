"""
Limit Volume EN v0.2 — частота планировщика Google (Великобритания) для подсказок живого разбора (parser/limit_live_en.py) и живого сравнения
(parser/limit_mix_en.py), Andrew 01.01.2027, 05:14. Запросы бесплатны (одно обращение на 10 000 ключей), модуль сервиса только читается. Подсказки
Google не спрашиваются. Берутся подсказки, где есть хотя бы половина слов сида (по первым буквам). Кроме частоты хранится отпечаток помесячного
ряда: одинаковый ряд — одна строка статистики Google (опечатки и перестановки слов не считаются разными ключами дважды).
Ответ сохраняется на сервере и уходит зашифрованной выгрузкой. На экран — только числа.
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

from parser.limit_live_en import ROOT, export, norm, slug_of
from parser.planner_en import clean, fits

# LIMIT_VOLUME_EN_BUILD = 'limit_volume_en_0.1'
# LIMIT_VOLUME_EN_BUILD = 'limit_volume_en_0.2'
LIMIT_VOLUME_EN_BUILD = 'limit_volume_en_0.3'          # 0.3: и все подсказки исследования по этим сидам (для повтора прогонов без сети); 0.2: живое сравнение (limit-mix) тоже, отпечаток помесячного ряда, по 10 000 ключей
YEARS = {'start': {'year': 2023, 'month': 'JANUARY'}, 'end': {'year': 2026, 'month': 'NOVEMBER'}}


def lines(path):
    with gzip.open(path, 'rt', encoding='utf-8') as g:
        for line in g:
            yield json.loads(line)


def gather(out_base):
    """сид → подсказки, которые увидел живой разбор и живое сравнение."""
    by = {}
    job = json.load(open(os.path.join(ROOT, 'ops', 'limit_live_en_job.json'), encoding='utf-8'))
    for it in job['seeds']:
        for f in glob.glob(os.path.join(out_base, 'limit-live', job['tag'], slug_of(norm(it['seed'])) + '.trace.jsonl.gz')):
            box = by.setdefault(norm(it['seed']), set())
            for r in lines(f):
                box.update(norm(t) for t in r[5])
    for f in glob.glob(os.path.join(out_base, 'limit-mix', '*', '*', '*', 'answers.jsonl.gz')):
        g = lines(f); head = next(g); box = by.setdefault(norm(head['seed']), set())
        for r in g:
            box.update(norm(t) for t in r[7])
    f = os.path.join(out_base, 'research-new', 'state.json')
    runs = (json.load(open(f, encoding='utf-8')).get('runs') or {}) if os.path.isfile(f) else {}
    for seed, rs in runs.items():
        if norm(seed) not in by:
            continue
        n0 = len(by[norm(seed)])
        for p, run in rs.items():
            run = run.get('run_id') if isinstance(run, dict) else run
            if p not in ('suffix', 'prefix', 'infix', 'missed') or not run:
                continue
            g = os.path.join(os.environ.get(f'{p.upper()}_EN_RUNS_DIR') or f'/var/data/{p}_en_runs', str(run), 'keywords.jsonl.gz')
            if os.path.isfile(g):
                by[norm(seed)].update(norm(r.get('keyword') or '') for r in lines(g))
        print(f'{seed}: вместе с исследованием {len(by[norm(seed)])} подсказок (было {n0})', flush=True)
    return by


async def work(a):
    sp = importlib.util.spec_from_file_location('kp', os.path.join(a.app, 'utils', 'keyword_planner.py'))
    mod = importlib.util.module_from_spec(sp); sys.modules['kp'] = mod; sp.loader.exec_module(mod)
    import httpx
    d = os.path.join(a.out_base, 'limit-live')
    print(f"{LIMIT_VOLUME_EN_BUILD}: модуль планировщика {mod.BUILD}", flush=True)
    async with httpx.AsyncClient(timeout=180) as client:
        geo, lang = await mod._geo_constant(client, 'gb'), await mod._lang_constant(client, 'en')

        async def post(part, depth=0):
            body = {'keywords': part, 'historicalMetricsOptions': {'yearMonthRange': YEARS}, 'keywordPlanNetwork': 'GOOGLE_SEARCH', 'language': lang, 'geoTargetConstants': [geo]}
            try:
                return (await mod._post(client, "customers/%s:generateKeywordHistoricalMetrics" % mod._customer_id(), body)).get('results') or []
            except Exception as e:                            # noqa: BLE001 — Google отверг пачку из-за ключа: делим пополам
                if len(part) > 1 and depth < 12 and re.search(r'INVALID|KEYWORD', str(e)):
                    return await post(part[:len(part) // 2], depth + 1) + await post(part[len(part) // 2:], depth + 1)
                print('  ошибка', re.sub(r'\d[\d-]{5,}', '…', f"{type(e).__name__}: {e}")[:120], flush=True)
                return []
        for seed, box in sorted(gather(a.out_base).items()):
            slug, t0 = slug_of(seed), time.time()
            stems = [w[:6] for w in seed.replace("'", '').split() if len(w) > 2]
            keys = [k for k in box if 2 * sum(any(w.startswith(s) for w in k.replace("'", '').split()) for s in stems) >= len(stems)]
            f = os.path.join(d, f'volume2-{slug}.json.gz')
            have = json.load(gzip.open(f, 'rt', encoding='utf-8')) if os.path.isfile(f) else {'asked': [], 'rows': []}
            asked, q = set(have['asked']), {}
            for k in keys:
                x = clean(k)
                if fits(x) and x not in asked:
                    q.setdefault(x, 1)
            qs = sorted(q); n = 0
            for i in range(0, len(qs), 10000):
                for it in await post(qs[i:i + 10000]):
                    m = it.get('keywordMetrics') or {}
                    v = mod._metric_row(m).get('volume') or 0
                    n += 1
                    if v:
                        ser = [int(x.get('monthlySearches') or 0) for x in m.get('monthlySearchVolumes') or []]
                        have['rows'].append([[z for z in [it.get('text')] + list(it.get('closeVariants') or []) if z], v, hashlib.sha256(json.dumps(ser).encode()).hexdigest()[:10]])
            have['asked'] = sorted(asked | set(qs))
            with gzip.open(f + '.tmp', 'wt', encoding='utf-8') as g:
                json.dump(have, g, ensure_ascii=False)
            os.replace(f + '.tmp', f)
            print(f"{seed}: подсказок {len(box)}, со словами сида {len(keys)}, спрошено сейчас {len(qs)}, строк {n}; с частотой всего {len(have['rows'])}; {time.time() - t0:.0f} с", flush=True)
            export(f'vol2-{slug}', {'rows': have['rows']})
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--app', required=True)
    return asyncio.run(work(ap.parse_args(argv)))


if __name__ == '__main__':
    raise SystemExit(main())
