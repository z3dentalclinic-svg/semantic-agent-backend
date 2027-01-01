"""
Limit Groups EN v0.1 — какие ключи «только у внешнего источника» Google считает тем же запросом, что и наши (Andrew 01.01.2027, 05:14:
«мы упускаем даже ключи со средней частотой, проблема не только в лимите — найти точную причину»).
Планировщик отдаёт частоту не на фразу, а на группу близких вариантов. Здесь все годные ключи с частотой (внешние и наши) идут одним
списком в generateKeywordHistoricalMetrics: обратно — группы (closeVariants) и помесячный ряд с января 2023. Одинаковый ряд — одна строка
статистики. Запросы бесплатны (по одному обращению на 10 000 ключей), модуль сервиса только читается. Подсказки Google не спрашиваются.
На экран — числа; ответы — зашифрованной выгрузкой (как parser/limit_pack_en.py).
"""
import argparse
import asyncio
import hashlib
import importlib.util
import json
import lzma
import os
import re
import sys

from parser.export_en import WIDTH, seal
from parser.ext_missing_en import groups
from parser.planner_en import clean, fits

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LIMIT_GROUPS_EN_BUILD = 'limit_groups_en_0.1'


async def run(job, mod, keys):
    import httpx
    out = []
    async with httpx.AsyncClient(timeout=180) as client:
        geo, lang = await mod._geo_constant(client, job['country']), await mod._lang_constant(client, 'en')
        for i in range(0, len(keys), 10000):
            body = {'keywords': keys[i:i + 10000], 'historicalMetricsOptions': {'yearMonthRange': job['years']},
                    'keywordPlanNetwork': 'GOOGLE_SEARCH', 'language': lang, 'geoTargetConstants': [geo]}
            d = await mod._post(client, "customers/%s:generateKeywordHistoricalMetrics" % mod._customer_id(), body)
            for it in d.get('results') or []:
                m = it.get('keywordMetrics') or {}
                out.append([it.get('text'), list(it.get('closeVariants') or []), mod._metric_row(m).get('volume') or 0,
                            [int(x.get('monthlySearches') or 0) for x in m.get('monthlySearchVolumes') or []]])
            print(f"обращение {i // 10000 + 1}: ключей {len(keys[i:i + 10000])}, групп {len(d.get('results') or [])}", flush=True)
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--app', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'limit_groups_en_job.json'), encoding='utf-8'))
    mjob = json.load(open(os.path.join(ROOT, 'ops', 'ext_missing_en_job.json'), encoding='utf-8'))
    only_ext, both, only_us, gv, orig = groups(a, mjob, job['seed'])
    sp = importlib.util.spec_from_file_location('kp_service', os.path.join(a.app, 'utils', 'keyword_planner.py'))
    mod = importlib.util.module_from_spec(sp); sys.modules['kp_service'] = mod; sp.loader.exec_module(mod)
    q = {}
    for h in only_ext | both | only_us:
        x = clean(orig.get(h) or h)
        if fits(x):
            q.setdefault(x, []).append(h)
    keys = sorted(q)
    print(f"{LIMIT_GROUPS_EN_BUILD}: только внешних {len(only_ext)}, общих {len(both)}, только наших {len(only_us)}; к запросу {len(keys)}, обращений {-(-len(keys) // 10000)}", flush=True)
    if job.get('dry'):
        return 0
    try:
        out = asyncio.run(run(job, mod, keys))
    except Exception as e:                                    # noqa: BLE001
        print('планировщик не ответил:', re.sub(r'\d[\d-]{5,}', '…', f"{type(e).__name__}: {e}")[:200]); return 1
    data = lzma.compress(json.dumps({'sent': q, 'rows': out}, ensure_ascii=False, separators=(',', ':')).encode('utf-8'), preset=6)
    s = seal(data, os.path.join(ROOT, 'ops', job['pub']))
    print(f"строк статистики {len(out)}")
    print(f"#EK limit-groups {hashlib.sha256(data).hexdigest()} {len(data)} {s['key']}")
    for i in range(0, len(s['data']), WIDTH):
        print(f"#ED limit-groups {s['data'][i:i + WIDTH]}")
    print("#EE limit-groups", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
