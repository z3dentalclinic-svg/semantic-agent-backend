"""
Vocab Brute EN v0.1 — ОТДЕЛЬНЫЙ ЗАМЕР (Andrew 27.12.2026, 21:37: «где он их хранит и как попасть в это хранилище»).
Третье хранилище Google — статистика запросов планировщика: списка не отдаёт, отвечает только на точное название. Проверка: стучимся в него
фразами из слов, которые Google сам показал в подсказках без города. Фраза засчитана, только если Google назвал по ней частоту.
  одно слово  «слово solicitor(s) london», «solicitor(s) in слово london»
  два слова   «слово слово solicitors london»: первое и второе — из тех, что стоят на этих местах в подсказках
  контроль    те же пары с чужим городом и набор случайных букв
Google склеивает близкие варианты: наши известные ключи с частотой идут в каждой пачке, и группа, где есть наш ключ, новой не считается.
Сервис и карта не меняются, модуль планировщика только читается, запросы бесплатны. На экран — числа, ключи — зашифрованной выгрузкой.
"""
import argparse
import asyncio
import collections
import gzip
import importlib.util
import json
import os
import random
import re
import sys
import time

from parser.deep_prefix_en import ROOT, norm, raw_keys
from parser.planner_deep_en import clip, export, fit, two


async def ask(mod, client, geo, lang, keys):
    body = {'keywords': keys, 'keywordPlanNetwork': 'GOOGLE_SEARCH', 'language': lang, 'geoTargetConstants': [geo]}
    d = await mod._post(client, "customers/%s:generateKeywordHistoricalMetrics" % mod._customer_id(), body)
    out = []
    for it in d.get('results') or []:
        m = it.get('keywordMetrics') or {}
        v = mod._metric_row(m).get('volume') or 0
        pk = max([int(x.get('monthlySearches') or 0) for x in m.get('monthlySearchVolumes') or []] or [0])
        if v or pk:
            out.append([[norm(t) for t in [it.get('text') or ''] + list(it.get('closeVariants') or [])], v, pk])
    return out


async def run(job, mod, known, sets):
    import httpx
    t0, res, st = time.time(), {}, collections.defaultdict(collections.Counter)
    async with httpx.AsyncClient(timeout=180) as client:
        lang, geo = await mod._lang_constant(client, 'en'), await mod._geo_constant(client, 'gb')
        base = []
        ks = sorted(k for k in known if fit(k))
        for i in range(0, len(ks), 10000):
            base += [t for g in await ask(mod, client, geo, lang, ks[i:i + 10000]) for t in g[0] if t in known]
            await asyncio.sleep(1)
        base = sorted(set(base)); print(f"наших ключей {len(ks)}, с частотой за год {len(base)}; {time.time() - t0:.0f} с", flush=True)
        step, calls, errs = 10000 - len(base), 0, 0
        for nm, qs in sets.items():
            t1, seen = time.time(), 0
            for i in range(0, len(qs), step):
                if time.time() - t0 > job['limit_s'] or errs >= 5:
                    break
                part = qs[i:i + step]
                try:
                    G = await ask(mod, client, geo, lang, base + part); calls += 1
                except Exception as e:                        # noqa: BLE001
                    errs += 1; print('ошибка', clip(e), flush=True); await asyncio.sleep(20); continue
                seen += len(part); ps = set(part)
                for g, v, pk in G:
                    mine = [t for t in g if t in ps]
                    if not mine:
                        continue
                    kind = 'вариант нашего' if any(t in known for t in g) else 'новая группа'
                    st[nm][kind] += 1; st[nm]['фраз ' + kind] += len(mine)
                    res.setdefault(nm, []).append([mine, v, pk, kind])
                await asyncio.sleep(job['pause'])
            print(f"{nm}: фраз {seen} из {len(qs)}; {dict(st[nm])}; {time.time() - t1:.0f} с", flush=True)
        print(f"обращений {calls}, ошибок {errs}", flush=True)
    export('vocab-' + job['tag'], {'res': res, 'base': len(base)})


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--app', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'vocab_brute_en_job.json'), encoding='utf-8'))
    sp = importlib.util.spec_from_file_location('kp_service', os.path.join(a.app, 'utils', 'keyword_planner.py'))
    mod = importlib.util.module_from_spec(sp); sys.modules['kp_service'] = mod; sp.loader.exec_module(mod)
    if not mod.is_configured():
        print('планировщик на сервере выключен'); return 1
    known, free = {k for k in map(norm, raw_keys(job['runs'])) if two(k)}, set()
    for v in ('with', 'without'):
        with gzip.open(os.path.join(a.out_base, f"deep-triple-{job['src']}-{v}.trace.jsonl.gz"), 'rt', encoding='utf-8') as f:
            for line in f:
                for k in map(norm, json.loads(line)['res']):
                    if two(k):
                        known.add(k)
                    elif v == 'without' and 'solicitor' in k:
                        free.add(k)
    A, B, V = collections.Counter(), collections.Counter(), collections.Counter()
    for k in free:
        V.update(set(re.findall(r"[a-z0-9'&]+", k)))
        x = re.match(r"^(.+?) solicitors?\b", k)
        if x:
            w = x[1].split(); B[w[-1]] += 1
            if len(w) > 1:
                A[w[-2]] += 1
    ok = lambda w: re.fullmatch(r"[a-z0-9'&]+", w) and w not in ('solicitor', 'solicitors', 'london')
    rnd = random.Random(8)
    one = sorted({q for w in V if ok(w) for q in (f'{w} solicitors london', f'{w} solicitor london', f'solicitors in {w} london', f'solicitor in {w} london')} - known)
    a_, b_ = [w for w in A if ok(w) and A[w] >= job['a']], [w for w in B if ok(w) and B[w] >= job['b']]
    pairs = [f'{x} {y} solicitors london' for x in a_ for y in b_ if x != y]
    pairs = [q for q in pairs if q not in known and fit(q)]; rnd.shuffle(pairs)
    far = [q[:-len('london')] + rnd.choice(job['far']) for q in rnd.sample(pairs, 8000)]
    junk = sorted({''.join(rnd.choice('abcdefghijklmnopqrstuvwxyz') for _ in range(rnd.randint(4, 8))) + ' solicitors london' for _ in range(8000)})
    print(f"подсказок без города {len(free)}, слов {len(V)}; одно слово {len(one)} фраз; пары {len(a_)} × {len(b_)} = {len(pairs)}", flush=True)
    asyncio.run(run(job, mod, known, {'одно слово': [q for q in one if fit(q)], 'контроль: чужой город': far, 'контроль: случайные буквы': junk, 'два слова': pairs}))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
