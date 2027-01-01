"""
Limit Volume EN v0.1 — частота планировщика Google (Великобритания) для подсказок живого разбора (parser/limit_live_en.py), которых не было в
прежних замерах (Andrew 01.01.2027, 05:14). Запросы бесплатны, модуль сервиса только читается. Подсказки Google не спрашиваются.
Берутся подсказки, где есть слова сида (по первым буквам слов, как parser/ext_missing_en.shape). Ответ сохраняется на сервере и уходит
зашифрованной выгрузкой. На экран — только числа.
"""
import argparse
import asyncio
import glob
import gzip
import importlib.util
import json
import os
import re
import sys
import time

from parser.limit_live_en import ROOT, export, norm, slug_of
from parser.planner_en import ask, clean, fits

LIMIT_VOLUME_EN_BUILD = 'limit_volume_en_0.1'


def canon_fn():
    from parser.merge_en import canon
    return canon


async def work(a):
    canon = canon_fn()
    job = json.load(open(os.path.join(ROOT, 'ops', 'limit_live_en_job.json'), encoding='utf-8'))
    sp = importlib.util.spec_from_file_location('kp', os.path.join(a.app, 'utils', 'keyword_planner.py'))
    mod = importlib.util.module_from_spec(sp); sys.modules['kp'] = mod; sp.loader.exec_module(mod)
    d = os.path.join(a.out_base, 'limit-live')
    print(f"{LIMIT_VOLUME_EN_BUILD}: модуль планировщика {mod.BUILD}", flush=True)
    for it in job['seeds']:
        seed = norm(it['seed']); slug = slug_of(seed); stems = [w[:6] for w in seed.split() if len(w) > 2]
        keys = {}
        for f in sorted(glob.glob(os.path.join(d, '*', slug + '.trace.jsonl.gz'))):
            with gzip.open(f, 'rt', encoding='utf-8') as g:
                for line in g:
                    for t in json.loads(line)[5]:
                        k = norm(t)
                        if all(any(w.startswith(s) for w in k.split()) for s in stems):
                            keys.setdefault(canon(k), k)
        known = {}
        f = os.path.join(a.out_base, 'research-new', f'volume-{slug}.json.gz')
        if os.path.isfile(f):
            known = json.load(gzip.open(f, 'rt', encoding='utf-8')).get('volume') or {}
        mine_f = os.path.join(d, f'volume-{slug}.json.gz')
        mine = json.load(gzip.open(mine_f, 'rt', encoding='utf-8')) if os.path.isfile(mine_f) else {}
        q = {}
        for c, k in keys.items():
            x = clean(k)
            if c not in known and c not in mine and fits(x):
                q.setdefault(x, []).append(c)
        qs = sorted(q)
        print(f"{seed}: подсказок со словами сида {len(keys)}, частота уже есть у {sum(1 for c in keys if c in known or c in mine)}, к запросу {len(qs)}", flush=True)
        t0 = time.time()
        for i in range(0, len(qs), 5000):
            m, _st, bad = await ask(mod, qs[i:i + 5000], 'gb')
            for x, v in m.items():
                for c in q.get(x, ()):
                    mine[c] = v.get('volume') or 0
            if bad:
                print('  ошибки', [re.sub(r'\d[\d-]{5,}', '…', str(b))[:100] for b in bad], flush=True)
        with gzip.open(mine_f + '.tmp', 'wt', encoding='utf-8') as g:
            json.dump(mine, g, ensure_ascii=False)
        os.replace(mine_f + '.tmp', mine_f)
        print(f"{seed}: новых замеров {len(mine)}, с частотой {sum(1 for v in mine.values() if v)}; {time.time() - t0:.0f} с", flush=True)
        export(f'vol-{slug}', mine)
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--app', required=True)
    return asyncio.run(work(ap.parse_args(argv)))


if __name__ == '__main__':
    raise SystemExit(main())
