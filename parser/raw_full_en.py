"""
raw_full_en.py — сколько ключей добавят прогоны парсеров, которых нет в ops/chain_en_seeds.json.

Для каждого сида из ops/chain_en_seeds_full.json пре-фильтр считается на полном наборе прогонов (все четыре парсера) и сравнивается
с тем, что уже прошло цепочку. Ничего не парсит, моделей не вызывает; итог пре-фильтра сохраняется в out/chain-cache и пригодится
цепочке. На экран — только числа (ключи не печатаются).

  python -m parser.raw_full_en --out-base /opt/fgs/prefilter_en/out        (сиды — в ops/raw_full_en_job.json)
"""
import argparse
import collections
import gc
import json
import os
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from parser import chain_run_en as C                                                     # noqa: E402


def runs_of(args):
    out = []
    for r in args:
        parser, _, value = r.partition('=')
        out.append((f'{parser}:{value}', parser, C.run_file(parser, value)))
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    load = lambda n: json.load(open(os.path.join(ROOT, 'ops', n), encoding='utf-8'))
    old_t, full_t, job = load('chain_en_seeds.json')['seeds'], load('chain_en_seeds_full.json')['seeds'], load('raw_full_en_job.json')
    cache = os.path.join(a.out_base, 'chain-cache')
    for seed in job['seeds']:
        t0 = time.time()
        old = C.prefiltered(seed, runs_of(old_t[seed]), cache)
        okeys, oglue = set(old['ev']), set(old['glue'])
        old_rec = old['records']
        del old
        gc.collect()
        new = C.prefiltered(seed, runs_of(full_t[seed]), cache)
        ev, glue = new['ev'], new['glue']
        add = [k for k in ev if k not in okeys]
        gone = [k for k in okeys if k not in ev]
        band = collections.Counter(ev[k]['band'] for k in add)
        q = sum(1 for k in add if 'QUERY' in ev[k]['types'])
        print(f"== {C.slug_of(seed)}: сырых было {old_rec}, на полном наборе {new['records']}; в работе было {len(okeys)}, стало {len(ev)}; "
              f"новых {len(add)} (живых {band.get('живой', 0)}, спорных {band.get('спорный', 0)}; с меткой настоящего запроса {q}), "
              f"выпало из работы {len(gone)} (из них в отложенные {sum(1 for k in gone if k in glue)}); отложено было {len(oglue)}, стало {len(glue)}; "
              f"правила {json.dumps(new['rules'], ensure_ascii=False)}; {'готовый' if new['from_cache'] else 'посчитан'} за {time.time() - t0:.0f} с; память {C.rss()} МБ", flush=True)
        del new
        gc.collect()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
