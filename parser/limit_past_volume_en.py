"""
Limit Past Volume EN v0.1 — частота планировщика Google (Великобритания) для уже собранных подсказок «solicitors» / «solicitors london»: опыт
deep_triple_en от 27.12.2026 (все тройки букв перед сидом) и пять прогонов сида (Andrew 01.01.2027, 05:14: «предложить точное решение»).
Нужно, чтобы на втором широком сиде мерить правило деления не подсказками, а ключами с частотой. Подсказки Google не спрашиваются, запросы к
планировщику бесплатны (одно обращение на 10 000 ключей), модуль сервиса только читается. На экран — числа, ответы — зашифрованной выгрузкой.
"""
import argparse
import asyncio
import gzip
import hashlib
import importlib.util
import json
import os
import re
import sys
import time

from parser.limit_live_en import ROOT, export, norm
from parser.planner_en import clean, fits

LIMIT_PAST_VOLUME_EN_BUILD = 'limit_past_volume_en_0.1'
RUNS = {'suffix': ('20261206-171026-solicitors-london', '20261206-201155-solicitors-london'), 'prefix': ('20261207-012531-solicitors-london',),
        'infix': ('20261209-004300-solicitors-london',), 'missed': ('20261209-183323-solicitors-london',)}


def jl(path):
    with gzip.open(path, 'rt', encoding='utf-8') as g:
        for line in g:
            try:
                yield json.loads(line)
            except ValueError:
                continue


def gather(out_base):
    """Подсказки, где есть слово сида (и London — для сида с городом)."""
    a, b = set(), set()
    for v, box in (('gb1-without', a), ('gb1-with', b)):
        for r in jl(os.path.join(out_base, f'deep-triple-{v}.trace.jsonl.gz')):
            box.update(norm(t) for t in r.get('res') or ())
    for p, runs in RUNS.items():
        for run in runs:
            f = os.path.join(os.environ.get(f'{p.upper()}_EN_RUNS_DIR') or f'/var/data/{p}_en_runs', run, 'trace.jsonl.gz')
            if not os.path.isfile(f):
                print(f'{p} {run}: трассы нет'); continue
            for t in jl(f):
                if (t.get('agent') or '') in ('chrome', 'firefox', 'safari'):
                    b.update(norm(x) for x in t.get('results') or ())
    has = lambda k, s: any(w.startswith(s) for w in k.split())
    return {k for k in a if has(k, 'solici')} | {k for k in b if has(k, 'solici') and has(k, 'london')}


async def work(a):
    sp = importlib.util.spec_from_file_location('kp', os.path.join(a.app, 'utils', 'keyword_planner.py'))
    mod = importlib.util.module_from_spec(sp); sys.modules['kp'] = mod; sp.loader.exec_module(mod)
    import httpx
    keys = gather(a.out_base)
    q = {}
    for k in keys:
        x = clean(k)
        if fits(x):
            q.setdefault(x, []).append(k)
    qs = sorted(q)
    print(f"{LIMIT_PAST_VOLUME_EN_BUILD}: подсказок со словами сида {len(keys)}, к запросу {len(qs)}, обращений {-(-len(qs) // 10000)}", flush=True)
    rows, n, t0 = [], 0, time.time()
    async with httpx.AsyncClient(timeout=180) as client:
        geo, lang = await mod._geo_constant(client, 'gb'), await mod._lang_constant(client, 'en')

        async def post(part, depth=0):
            body = {'keywords': part, 'historicalMetricsOptions': {'yearMonthRange': {'start': {'year': 2023, 'month': 'JANUARY'}, 'end': {'year': 2026, 'month': 'NOVEMBER'}}},
                    'keywordPlanNetwork': 'GOOGLE_SEARCH', 'language': lang, 'geoTargetConstants': [geo]}
            try:
                return (await mod._post(client, "customers/%s:generateKeywordHistoricalMetrics" % mod._customer_id(), body)).get('results') or []
            except Exception as e:                            # noqa: BLE001 — Google отверг пачку из-за ключа: делим пополам
                if len(part) > 1 and depth < 12 and re.search(r'INVALID|KEYWORD', str(e)):
                    return await post(part[:len(part) // 2], depth + 1) + await post(part[len(part) // 2:], depth + 1)
                print('  ошибка', re.sub(r'\d[\d-]{5,}', '…', f"{type(e).__name__}: {e}")[:120], flush=True)
                return []
        for i in range(0, len(qs), 10000):
            for it in await post(qs[i:i + 10000]):
                m = it.get('keywordMetrics') or {}
                v = mod._metric_row(m).get('volume') or 0
                n += 1
                if v:
                    ser = [int(x.get('monthlySearches') or 0) for x in m.get('monthlySearchVolumes') or []]
                    forms = [f for f in [it.get('text')] + list(it.get('closeVariants') or []) if f]
                    rows.append([forms, v, hashlib.sha256(json.dumps(ser).encode()).hexdigest()[:10]])
            print(f"обращение {i // 10000 + 1}: строк {n}, с частотой {len(rows)}; {time.time() - t0:.0f} с", flush=True)
    export('past-volume', {'sent': {x: ks for x, ks in q.items() if ks != [x]}, 'rows': rows})
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--app', required=True)
    return asyncio.run(work(ap.parse_args(argv)))


if __name__ == '__main__':
    raise SystemExit(main())
