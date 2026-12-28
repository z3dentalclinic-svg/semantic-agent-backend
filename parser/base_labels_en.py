"""
Base Labels EN v0.1 — какие метки цепочка поставила ключам общей базы (Andrew 28.12.2026, 19:10: «годные — это прошедшие фильтры?»).
По каждому сиду выгружает метку каждого ключа в итогах прогонов w8 и w9 (VALID / GREY / TRASH, итог и отложенные). Сверка с базой — вне сервера.
Только читает итоги цепочки. Ничего не пишет и не меняет. Платных запросов нет. На экран — числа; данные — зашифрованной выгрузкой.
"""
import argparse
import collections
import gzip
import json
import os

from parser.planner_deep_en import export                                                 # выгрузка ключом опытов
from parser.merge_en import canon
from parser.raw_count_en import slug_of

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    seeds = list(json.load(open(os.path.join(ROOT, 'ops', 'chain_en_seeds.json'), encoding='utf-8'))['seeds'])
    out = {}
    for seed in seeds:
        rows, n = {}, collections.Counter()
        for tag in ('w8', 'w9'):
            for name in ('result.jsonl.gz', 'glue.jsonl.gz'):
                f = os.path.join(a.out_base, f"{tag}-{slug_of(seed)}", name)
                if os.path.isfile(f):
                    with gzip.open(f, 'rt', encoding='utf-8') as g:
                        for line in g:
                            o = json.loads(line)
                            lab = str(o.get('label') or '') + ('' if name.startswith('result') else '/отложен')
                            rows.setdefault(canon(o['keyword']), {})[tag] = lab
                            n[f"{tag} {lab}"] += 1
        out[seed] = [[c, d.get('w8'), d.get('w9')] for c, d in rows.items()]
        print(f"== {slug_of(seed)}: записей {len(rows)}; {dict(sorted(n.items()))}", flush=True)
    export('base-labels', out)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
