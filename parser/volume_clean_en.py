"""
Volume Clean EN v0.1 — частота планировщика Google для чистых ключей, у которых её ещё не запрашивали
(Andrew 28.12.2026, 22:59: «да, иначе этот просчёт неверный» — на вопрос, запросить ли частоту для 2 864 ключей).
Какие ключи: чистые ключи парсеров, которых не было в файле 23.12.2026 (частота бралась тогда), и чистые ключи ночного добора 28.12.
В задании (ops/volume_clean_en_job.json) — только отпечатки ключей (первые 12 знаков sha256 от «vol|сид|ключ»); сами ключи берутся на
сервере из чистого набора (parser/clean_links_en.clean_keys — тот же отбор, что в отданном файле).
Частоту даёт модуль сервиса utils/keyword_planner.py (planner_metrics) — он только читается, сервис не трогается и не перезапускается.
Запрос, пределы Google на ключ и замена слова для сида «iphone repair» — как в parser/planner_en.py (режим «volume»): четыре страны
(мир, Ирландия, Великобритания, США), до 5 000 ключей в одном обращении. Запросы к Google бесплатны, расходуют квоту планировщика.
Ничего не пишет на сервере. На экран — числа; ключи с частотой — зашифрованной выгрузкой.
"""
import argparse
import asyncio
import hashlib
import importlib.util
import json
import os
import sys
import time

from parser.planner_deep_en import export                                                 # выгрузка ключом опытов
from parser.planner_en import COUNTRIES, ask, clean, fits
from parser.clean_links_en import clean_keys
from parser.raw_count_en import slug_of

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
VOLUME_CLEAN_EN_BUILD = 'volume_clean_en_0.1'
hh = lambda s, k: hashlib.sha256(f'vol|{s}|{k}'.encode('utf-8')).hexdigest()[:12]


async def run(a, job, mod):
    rows, orig, t0 = {}, {}, time.time()
    for seed in job['seeds']:
        want = set((job.get('want') or {}).get(seed) or ())
        kp, kd, _n, tag = clean_keys(a.out_base, seed)
        got = [k for k in kp if hh(seed, k) in want]
        gd = [k for k in kd if hh(seed, k) in want]
        rows[seed] = {k: {} for k in got + gd}
        skip = 0
        for k in rows[seed]:
            q = clean(k)
            if seed in (job.get('swap') or {}):               # по «iphone repair» Google данных не даёт, по «iphone repairs» — даёт (planner_en 0.4)
                a_, b_ = job['swap'][seed]
                q = ' '.join(b_ if w == a_ else w for w in q.split())
            if fits(q):
                orig.setdefault(q, []).append((seed, k))
            else:
                skip += 1
        print(f"== {slug_of(seed)} ({tag}): отпечатков {len(want)}; найдено ключей парсеров {len(got)}, добора {len(gd)}; "
              f"не подходят под пределы Google (длиннее 10 слов или 80 знаков) {skip}; {'все отпечатки найдены' if len(rows[seed]) == len(want) else '!!! найдены не все'}", flush=True)
    keys = sorted(orig)
    print(f"сидов {len(rows)}, ключей {sum(map(len, rows.values()))}, к запросу разных {len(keys)}; обращений к планировщику будет {len(COUNTRIES) * max(1, -(-len(keys) // 5000))}", flush=True)
    if not keys or job.get('dry'):
        return 0
    for name, code in COUNTRIES:
        t1 = time.time()
        m, st, bad = await ask(mod, keys, code)
        for q, x in m.items():
            for s, k in orig.get(q, ()):
                rows[s][k][name] = x.get('volume') or 0
        print(f"{name}: ответ по {len(m)} из {len(keys)}, с частотой {sum(1 for x in m.values() if x.get('volume'))}; ошибки {bad or 'нет'}; {time.time() - t1:.0f} с", flush=True)
    order = [n for n, _ in COUNTRIES]
    pack = {s: {k: [v.get(n) for n in order] for k, v in d.items()} for s, d in rows.items()}
    withv = sum(1 for d in pack.values() for v in d.values() if any(x for x in v))
    print(f"ИТОГ: ключей {sum(map(len, pack.values()))}; с частотой больше нуля хотя бы в одной стране {withv}; без ответа Google {sum(1 for d in pack.values() for v in d.values() if all(x is None for x in v))}; {time.time() - t0:.0f} с", flush=True)
    export('volume-clean', {'countries': order, 'volume': pack})
    return 0


async def work(a):
    job = json.load(open(os.path.join(ROOT, 'ops', 'volume_clean_en_job.json'), encoding='utf-8'))
    sp = importlib.util.spec_from_file_location('kp', os.path.join(a.app, 'utils', 'keyword_planner.py'))
    mod = importlib.util.module_from_spec(sp)
    sys.modules['kp'] = mod
    sp.loader.exec_module(mod)
    print(f"{VOLUME_CLEAN_EN_BUILD}: модуль планировщика {mod.BUILD}, настроен: {'да' if mod.is_configured() else 'нет'}", flush=True)
    return await run(a, job, mod)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--app', required=True)
    return asyncio.run(work(ap.parse_args(argv)))


if __name__ == '__main__':
    raise SystemExit(main())
