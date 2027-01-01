"""
Volume New EN v0.1 — частота планировщика Google для годных ключей новых сидов (Andrew 01.01.2027, 04:05: «а если у нас ключи
с частотой годные, которых нет у ахрефс» — без частоты по нашим ключам на это не ответить).
Какие ключи: годные из итогов цепочки (метки из ops/volume_new_en_job.json: n0 — ключи парсеров, x1 — внешние ключи и планировщик).
Частоту даёт модуль сервиса utils/keyword_planner.py (planner_metrics) — он только читается, сервис не трогается. Запросы к Google
бесплатны, расходуют квоту планировщика: по одному обращению на 5 000 ключей и страну. Пределы Google на ключ — как в parser/planner_en.py.
Ответ сохраняется на сервере (out/research-new/volume-<сид>.json.gz) — вход для сверок. На экран — только числа.
"""
import argparse
import asyncio
import gzip
import importlib.util
import json
import os
import sys
import time

from parser.merge_en import canon
from parser.planner_deep_en import unbox
from parser.planner_en import ask, clean, fits
from parser.test_compare_en import slug_of

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# VOLUME_NEW_EN_BUILD = 'volume_new_en_0.1'
# VOLUME_NEW_EN_BUILD = 'volume_new_en_0.2'
VOLUME_NEW_EN_BUILD = 'volume_new_en_0.3'           # 01.01, 19:35: --seeds «a|b» — сиды из строки запуска (скрипт исследования зовёт после фильтров сида), без внешней выгрузки
# 0.2:                                                     # Andrew 01.01.2027, 04:18: частота Google и на всю внешнюю выгрузку — чтобы сравнивать по одной линейке;
                                                    # выгрузка приходит закрытым списком (job['inbox'], зашифрован ключом сервера)


async def run(a, job, mod):
    box = unbox(os.path.join(a.out_base, 'planner_deep', 'inbox.pem'), os.path.join(ROOT, job['inbox'])) if job.get('inbox') else {}
    for seed in job['seeds']:
        slug, keys, t0 = slug_of(seed), {}, time.time()
        for tag in job['tags']:
            f = os.path.join(a.out_base, f'{tag}-{slug}', 'result.jsonl.gz')
            n = 0
            if os.path.isfile(f):
                with gzip.open(f, 'rt', encoding='utf-8') as g:
                    for line in g:
                        o = json.loads(line)
                        if o.get('label') == 'VALID':
                            n += 1
                            keys.setdefault(canon(o['keyword']), o['keyword'])
            print(f"{slug}, метка {tag}: годных {n}", flush=True)
        n0 = len(keys)
        for k in (box.get(seed) or {}):                       # 0.2: все ключи внешней выгрузки
            keys.setdefault(canon(k), k)
        if box:
            print(f"{slug}, выгрузка: ключей {len(box.get(seed) or {})}, из них новых к запросу {len(keys) - n0}", flush=True)
        orig, skip = {}, 0
        for c, k in keys.items():
            q = clean(k)
            if fits(q):
                orig.setdefault(q, []).append(c)
            else:
                skip += 1
        qs = sorted(orig)
        print(f"{slug}: разных годных ключей {len(keys)}, к запросу {len(qs)}, не подходят под пределы Google (длиннее 10 слов или 80 знаков) {skip}; "
              f"обращений к планировщику будет {len(job['countries']) * max(1, -(-len(qs) // 5000))}", flush=True)
        if not qs or job.get('dry'):
            continue
        names, vol = [n for n, _ in job['countries']], {}
        for i, (name, code) in enumerate(job['countries']):
            t1 = time.time()
            m, _st, bad = await ask(mod, qs, code)
            for q, x in m.items():
                for c in orig.get(q, ()):
                    vol.setdefault(c, [None] * len(names))[i] = x.get('volume') or 0
            print(f"{name}: ответ по {len(m)} из {len(qs)}, с частотой {sum(1 for x in m.values() if x.get('volume'))}; ошибки {bad or 'нет'}; {time.time() - t1:.0f} с", flush=True)
        d = os.path.join(a.out_base, 'research-new')
        f = os.path.join(d, f'volume-{slug}.json.gz')
        with gzip.open(f + '.tmp', 'wt', encoding='utf-8') as g:
            json.dump({'seed': seed, 'when': time.strftime('%Y-%m-%d %H:%M'), 'build': VOLUME_NEW_EN_BUILD, 'tags': job['tags'], 'countries': names, 'asked': len(qs), 'volume': vol}, g, ensure_ascii=False)
        os.replace(f + '.tmp', f)
        print(f"ИТОГ {slug}: ключей {len(keys)}; ответ Google есть по {len(vol)}; с частотой больше нуля {sum(1 for v in vol.values() if any(v))}; "
              f"без ответа {len(keys) - len(vol)}; сохранено на сервере; {time.time() - t0:.0f} с", flush=True)
    return 0


async def work(a):
    job = json.load(open(os.path.join(ROOT, 'ops', 'volume_new_en_job.json'), encoding='utf-8'))
    if a.seeds:                                               # 0.3
        job['seeds'], job['tags'] = [x.strip() for x in a.seeds.split('|') if x.strip()], ['n0']
        job.pop('inbox', None)
    sp = importlib.util.spec_from_file_location('kp', os.path.join(a.app, 'utils', 'keyword_planner.py'))
    mod = importlib.util.module_from_spec(sp)
    sys.modules['kp'] = mod
    sp.loader.exec_module(mod)
    print(f"{VOLUME_NEW_EN_BUILD}: модуль планировщика {mod.BUILD}, настроен: {'да' if mod.is_configured() else 'нет'}", flush=True)
    return await run(a, job, mod)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--app', required=True)
    ap.add_argument('--seeds', default='')
    return asyncio.run(work(ap.parse_args(argv)))


if __name__ == '__main__':
    raise SystemExit(main())
