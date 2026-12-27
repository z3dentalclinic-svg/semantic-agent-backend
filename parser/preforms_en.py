"""
Preforms EN v0.1 — ОТДЕЛЬНЫЙ ночной ЗАМЕР (Andrew 27.12.2026, 03:39). В ключи сервиса ничего не попадает.
Откуда взять живые запросы, которых Google не отдаёт рядом с сидом: реальные запросы без города из двух источников и проверка каждой
фразы с городом частотой самого Google (4 года). Без частоты фраза отбрасывается.
  four     четвёртая буква для троек, где список подсказок был полный, и буквы после «solicitors in»
  planner  планировщик по самим запросам без города, пачками по 20, от частых к редким
"""
import argparse
import asyncio
import gzip
import importlib.util
import json
import os
import re
import sys
import time

from parser.deep_prefix_en import ABC, FULL, ROOT, busy, norm, raw_keys, rows_of
from parser.deep_triple_en import words
from parser.planner_deep_en import clip, export, fit, metrics, two
from parser.suggest_modes_en import q_, send

ok = lambda k: 'solicitor' in k and not two(k) and re.fullmatch(r"[a-z0-9&'/ .-]+", k)


def four(job, a, tempo, t0):
    out, both, full = set(), set(), {}
    with gzip.open(os.path.join(a.out_base, f"deep-triple-{job['src']}-without.trace.jsonl.gz"), 'rt', encoding='utf-8') as f:
        for line in f:
            r = json.loads(line)
            if len(r['typed']) == 3 and len(r['res']) >= FULL:
                full.setdefault(r['seed'], set()).add(r['typed'])
    lim = job.get('limit')
    plan = [(s, [q_(f'{t}{c} {s}', t + c, 'four', 4) for t in sorted(v)[:lim] for c in ABC]) for s, v in full.items()]
    plan += [(f, [q_(f'{f} {t}', t, 'after', len(f) + 1 + len(t)) for d in (1, 2, 3) for t in words(d)[:lim]]) for f in job['after']]
    for s, qs in plan:
        n0 = len(out)
        for i in range(0, len(qs), 18000):
            pr = asyncio.run(send(s, qs[i:i + 18000], job['country'], 'en', tempo)); rows = rows_of(pr)
            stop = ((pr.health or {}).get('sequential') or {}).get('aborted')
            for r in rows:
                for k in map(norm, r['res']):
                    if two(k):
                        both.add(k)
                    elif ok(k):
                        out.add(k)
            del pr, rows
            if stop:
                print('остановка', stop); return out, both
        print(f"«{s}»: запросов {len(qs)}, запросов людей без города прибавилось {len(out) - n0}; {time.time() - t0:.0f} с", flush=True)
    return out, both


async def planner(job, mod, seeds, t0):
    import httpx
    out, both, log = {}, {}, []
    async with httpx.AsyncClient(timeout=90) as client:
        geo, lang = await mod._geo_constant(client, job['country']), await mod._lang_constant(client, 'en')
        for i in range(0, len(seeds), 20):
            if time.time() - t0 > job['limit_s']:
                break
            n0 = len(out)
            try:
                r = await mod._post(client, "customers/%s:generateKeywordIdeas" % mod._customer_id(), {'keywordPlanNetwork': 'GOOGLE_SEARCH',
                                    'pageSize': 10000, 'language': lang, 'geoTargetConstants': [geo], 'keywordSeed': {'keywords': seeds[i:i + 20]}})
            except Exception as e:                            # noqa: BLE001
                print('ошибка', clip(e)); log.append(0)
                if 'EXHAUSTED' in str(e):
                    break
                continue
            for it in r.get('results') or []:
                k, v = norm(it.get('text') or ''), mod._metric_row(it.get('keywordIdeaMetrics')).get('volume') or 0
                if two(k):
                    both[k] = v
                elif ok(k):
                    out.setdefault(k, v)
            log.append(len(set(list(out)[n0:]) - set(seeds)))
            if len(log) % 40 == 0:
                print(f"{time.time() - t0:.0f} с: обращений {len(log)}, запросов без города {len(out)}, за последние 40 новых {sum(log[-40:])}", flush=True)
                if sum(log[-40:]) < job['min_new']:
                    break
    return set(out), set(both)


async def verify(job, mod, cand):
    import httpx
    async with httpx.AsyncClient(timeout=120) as client:
        geo, lang = await mod._geo_constant(client, job['country']), await mod._lang_constant(client, 'en')
        m = await metrics(mod, client, geo, lang, cand, job['years'])
    return {k: m[k] for k in cand if max(m.get(k, [0, 0])) > 0}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--app', required=True); ap.add_argument('--mode', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'preforms_en_job.json'), encoding='utf-8'))
    sp = importlib.util.spec_from_file_location('kp_service', os.path.join(a.app, 'utils', 'keyword_planner.py'))
    mod = importlib.util.module_from_spec(sp); sys.modules['kp_service'] = mod; sp.loader.exec_module(mod)
    t0 = time.time()
    seen = set()
    with gzip.open(os.path.join(a.out_base, f"deep-triple-{job['src']}-without.trace.jsonl.gz"), 'rt', encoding='utf-8') as f:
        for line in f:
            seen |= {norm(x) for x in json.loads(line)['res']}
    if a.mode == 'four':
        if busy():
            print('идёт прогон EN-парсеров — останов'); return 1
        from parser.missed_endpoint_en import _proven_tempo
        pre, both = four(job, a, _proven_tempo(), t0)
    else:
        seeds = json.load(open(os.path.join(a.out_base, 'planner_deep', 'gb1.state.json'), encoding='utf-8'))['serv'][:job.get('limit')]
        pre, both = asyncio.run(planner(job, mod, seeds, t0))
    new = pre - seen
    known = {k for k in map(norm, raw_keys(job['runs'])) if two(k)}
    print(f"{a.mode}: запросов без города {len(pre)}, новых {len(new)}; с городом {len(both)}, из них нет в сырье {len(both - known)}", flush=True)
    cand = sorted({f'{k} london' for k in new if fit(f'{k} london')} - known - both)
    hit = asyncio.run(verify(job, mod, cand))
    print(f"{a.mode}: проверено фраз с городом {len(cand)}, с поисками у Google {len(hit)}; {time.time() - t0:.0f} с", flush=True)
    export(f"preforms-{a.mode}", {'hit': hit, 'both': sorted(both), 'new_n': len(new), 'pre': sorted(new)})
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
