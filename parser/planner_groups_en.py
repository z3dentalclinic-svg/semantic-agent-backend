"""
Planner Groups EN v0.1 — ОТДЕЛЬНЫЙ ночной ЗАМЕР. Google объединяет близкие варианты в одну группу частоты (closeVariants). Все ключи
закрытого списка идут одним запросом (до 10 000), обратно — группы: какие ключи Google считает одним запросом и какая у них частота.
"""
import argparse
import asyncio
import gzip
import importlib.util
import json
import os
import random
import re
import sys

from parser.deep_prefix_en import ROOT, norm
from parser.planner_deep_en import export, unbox


async def run(job, mod, keys, world=False):
    import httpx
    out = []
    async with httpx.AsyncClient(timeout=180) as client:
        geo, lang = await mod._geo_constant(client, job['country']), await mod._lang_constant(client, 'en')
        for i in range(0, len(keys), 10000):
            body = {'keywords': keys[i:i + 10000], 'historicalMetricsOptions': {'yearMonthRange': job['years']}}
            body.update({'keywordPlanNetwork': 'GOOGLE_SEARCH_AND_PARTNERS'} if world else
                        {'keywordPlanNetwork': 'GOOGLE_SEARCH', 'language': lang, 'geoTargetConstants': [geo]})
            d = await mod._post(client, "customers/%s:generateKeywordHistoricalMetrics" % mod._customer_id(), body)
            for it in d.get('results') or []:
                m = it.get('keywordMetrics') or {}
                out.append([it.get('text'), list(it.get('closeVariants') or []), mod._metric_row(m).get('volume') or 0,
                            [int(x.get('monthlySearches') or 0) for x in m.get('monthlySearchVolumes') or []]])
            print(f"ключей {len(keys[i:i + 10000])}, групп {len(d.get('results') or [])}, с вариантами {sum(bool(it.get('closeVariants')) for it in d.get('results') or [])}", flush=True)
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--app', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'planner_groups_en_job.json'), encoding='utf-8'))
    sp = importlib.util.spec_from_file_location('kp_service', os.path.join(a.app, 'utils', 'keyword_planner.py'))
    mod = importlib.util.module_from_spec(sp); sys.modules['kp_service'] = mod; sp.loader.exec_module(mod)
    keys = unbox(os.path.join(a.out_base, 'planner_deep', 'inbox.pem'), os.path.join(ROOT, job['inbox']))['all']
    out = {'gb': asyncio.run(run(job, mod, keys)), 'world': asyncio.run(run(job, mod, keys, True))}
    base = set()                                              # контроль: реальные запросы без города + чужой город
    with gzip.open(os.path.join(a.out_base, 'deep-triple-gb1-without.trace.jsonl.gz'), 'rt', encoding='utf-8') as f:
        for line in f:
            base |= {k for k in map(norm, json.loads(line)['res']) if 'solicitor' in k and 'london' not in k and re.fullmatch(r"[a-z0-9&'/ .-]+", k)}
    rnd = random.Random(11)
    ctrl = sorted({f"{k} {rnd.choice(job['far'])}" for k in rnd.sample(sorted(base), min(job['control'], len(base)))})
    ctrl = [k for k in ctrl if len(k) <= 80 and len(k.split()) <= 10]
    for nm, w in (('gb', False), ('world', True)):
        g = asyncio.run(run(job, mod, ctrl, w)); hit = [x[0] for x in g if x[2] or max(x[3] or [0])]
        print(f"контроль с чужим городом, {nm}: фраз {len(ctrl)}, с поисками {len(hit)}", flush=True)
        out['ctrl_' + nm] = hit
    export(f"planner-groups-{job['tag']}", out)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
