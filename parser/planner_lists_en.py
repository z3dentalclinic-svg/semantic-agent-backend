"""
Planner Lists EN v0.1 — ОТДЕЛЬНЫЙ ночной ЗАМЕР (Andrew 27.12.2026, 03:39).
1) Частота Google за 4 года по закрытым спискам (каждый список — в своей стране).
2) Планировщик по услугам без города: возвращает ли он сам ключи с городом. Ничего не склеивается: считается только то, что вернул Google.
"""
import argparse
import asyncio
import importlib.util
import json
import os
import sys
import time

from parser.deep_prefix_en import ROOT, norm, raw_keys
from parser.planner_deep_en import clip, export, fit, metrics, two, unbox


async def lists(job, mod, box):
    import httpx
    out = {}
    async with httpx.AsyncClient(timeout=120) as client:
        lang = await mod._lang_constant(client, 'en')
        for nm, x in box.items():
            geo, ks = await mod._geo_constant(client, x['country']), [k for k in x['keys'] if fit(k)]
            m = await metrics(mod, client, geo, lang, ks, job['years'])
            out[nm] = {k: m.get(norm(k), [0, 0]) for k in ks}
            live = sum(max(v) > 0 for v in out[nm].values())
            print(f"{nm} ({x['country']}): ключей {len(ks)}, с поисками {live}, {live / max(len(ks), 1):.0%}", flush=True)
    return out


async def crawl(job, mod, seeds, known):
    import httpx
    t0, both, errs, calls, last = time.time(), {}, [], 0, 0
    async with httpx.AsyncClient(timeout=90) as client:
        geo, lang = await mod._geo_constant(client, job['country']), await mod._lang_constant(client, 'en')
        for i in range(0, len(seeds), 20):
            if time.time() - t0 > job['limit_s'] or calls - last >= job['patience']:
                break
            calls += 1
            try:
                r = await mod._post(client, "customers/%s:generateKeywordIdeas" % mod._customer_id(), {'keywordPlanNetwork': 'GOOGLE_SEARCH',
                                    'pageSize': 10000, 'language': lang, 'geoTargetConstants': [geo], 'keywordSeed': {'keywords': seeds[i:i + 20]}})
            except Exception as e:                            # noqa: BLE001
                errs.append(clip(e))
                if len(errs) > 20 or 'EXHAUSTED' in errs[-1]:
                    break
                continue
            for it in r.get('results') or []:
                k = norm(it.get('text') or '')
                if two(k) and k not in both:
                    both[k] = mod._metric_row(it.get('keywordIdeaMetrics')).get('volume') or 0
                    if k not in known:
                        last = calls
            if calls % 50 == 0:
                print(f"{time.time() - t0:.0f} с: обращений {calls}, ключей с обоими словами {len(both)}, нет в сырье {sum(k not in known for k in both)}", flush=True)
    print(f"обход услуг: обращений {calls}, ключей с обоими словами {len(both)}, нет в сырье {sum(k not in known for k in both)}, ошибок {len(errs)} {sorted(set(errs))[:3]}", flush=True)
    return both


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--app', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'planner_lists_en_job.json'), encoding='utf-8'))
    sp = importlib.util.spec_from_file_location('kp_service', os.path.join(a.app, 'utils', 'keyword_planner.py'))
    mod = importlib.util.module_from_spec(sp); sys.modules['kp_service'] = mod; sp.loader.exec_module(mod)
    d = os.path.join(a.out_base, 'planner_deep')
    out = {'lists': asyncio.run(lists(job, mod, unbox(os.path.join(d, 'inbox.pem'), os.path.join(ROOT, job['inbox']))))}
    export(f"planner-lists-{job['tag']}", out)
    seeds = json.load(open(os.path.join(d, 'gb1.state.json'), encoding='utf-8'))['serv']
    known = {k for k in map(norm, raw_keys(job['runs'])) if two(k)}
    export(f"planner-services-{job['tag']}", asyncio.run(crawl(job, mod, seeds, known)))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
