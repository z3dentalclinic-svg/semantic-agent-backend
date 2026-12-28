"""
Dobor Links EN v0.1 — какие запросы добора вернули ЧИСТЫЕ ключи добора (Andrew 28.12.2026, 23:08: «да сделай пожалуйста» — отбор карты
добора по частоте, как для карт парсеров).
Чистые ключи добора — тот же отбор, что в parser/clean_links_en.py (clean_keys): годные ключи цепочки добора после строгой перепроверки 28.12.2026.
Для каждого такого ключа из сырья ночного добора (out/dobor/<сид>.json.gz) берутся запросы, которые его вернули, и виды этих запросов.
Размер набора сверяется с числами из задания (ops/dobor_links_en_job.json, поле expect) — они посчитаны по отданному файлу; самих ключей в задании нет.
Только читает. Ничего не парсит, не пишет на сервере и не меняет. Платных запросов нет. На экран — числа; таблица — зашифрованной выгрузкой.
"""
import argparse
import gzip
import json
import os
import time

from parser.clean_links_en import clean_keys
from parser.merge_en import canon
from parser.planner_deep_en import export                                                 # выгрузка ключом опытов
from parser.raw_count_en import slug_of

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOBOR_LINKS_EN_BUILD = 'dobor_links_en_0.1'


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job, t0 = json.load(open(os.path.join(ROOT, 'ops', 'dobor_links_en_job.json'), encoding='utf-8')), time.time()
    print(DOBOR_LINKS_EN_BUILD, flush=True)
    out, bad, tot = {}, 0, [0, 0, 0]
    for seed in job['seeds']:
        slug = slug_of(seed)
        kp, kd, _n, tag = clean_keys(a.out_base, seed)
        exp = (job.get('expect') or {}).get(seed)
        same = exp is None or [len(kp), len({canon(k) for k in kp}), len(kd)] == list(exp)
        f = os.path.join(a.out_base, 'dobor', slug + '.json.gz')
        if not same or not os.path.isfile(f):
            bad += 1
            print(f"== {slug} ({tag}): {'!!! набор НЕ СОВПАЛ с отданным файлом' if not same else 'нет сырья добора'} — сид пропущен", flush=True)
            continue
        with gzip.open(f, 'rt', encoding='utf-8') as g:
            D = json.load(g)
        cd, rows = {}, {}
        for k in kd:
            cd.setdefault(canon(k), k)
        for k0, x in D['keys'].items():
            k = cd.get(canon(' '.join(k0.lower().split())))
            if k is None:
                continue
            r = rows.setdefault(k, {'q': [], 'b': []})
            for q in x.get('q') or ():
                if list(q) not in r['q']:
                    r['q'].append(list(q))
            for b in x.get('b') or ():
                if list(b) not in r['b']:
                    r['b'].append(list(b))
        nq = len({tuple(q) for r in rows.values() for q in r['q']})
        tot[0] += len(kd); tot[1] += len(rows); tot[2] += nq
        print(f"== {slug} ({tag}): чистых ключей добора {len(kd)}, найдено в сырье добора {len(rows)}; запросов в сырье сида {D.get('queries')}, "
              f"из них вернули чистый ключ добора {nq}", flush=True)
        out[seed] = {'queries': D.get('queries'), 'keys': rows}
    export('dobor-links', {'seeds': out})
    print(f"ИТОГ: сидов {len(out)}, пропущено {bad}; чистых ключей добора {tot[0]}, найдено в сырье {tot[1]}; запросов, вернувших чистый ключ добора, {tot[2]}; {time.time() - t0:.0f} с", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
