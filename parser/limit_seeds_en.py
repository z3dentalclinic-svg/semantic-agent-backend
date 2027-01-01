"""
Limit Seeds EN v0.1 — сколько пар букв перед сидом упирается в полный ответ на разных сидах и сколько запросов добавило бы правило деления
по живым буквам (Andrew 01.01.2027, 05:14). Только читает трассы готовых прогонов префикса; сети нет, ничего не меняется. На экран — числа.
"""
import argparse
import collections
import gzip
import json
import os

from parser.limit_live_en import ABC, FULL, ROOT, Lab, living, norm

LIMIT_SEEDS_EN_BUILD = 'limit_seeds_en_0.1'


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    runs = {}
    f = os.path.join(ROOT, 'ops', 'chain_en_seeds.json')
    for seed, rr in json.load(open(f, encoding='utf-8'))['seeds'].items():
        for r in rr:
            if r.startswith('prefix='):
                runs[seed] = r.split('=', 1)[1]
    st = json.load(open(os.path.join(a.out_base, 'research-new', 'state.json'), encoding='utf-8'))
    for seed, r in (st.get('runs') or {}).items():
        if (r.get('prefix') or {}).get('ok'):
            runs[seed] = str(r['prefix'].get('run_id'))
    d = os.environ.get('PREFIX_EN_RUNS_DIR') or '/var/data/prefix_en_runs'
    print(f'{LIMIT_SEEDS_EN_BUILD}: сидов {len(runs)}; полный ответ — {FULL} подсказок у chrome, курсор сразу после пары')
    for seed, run in runs.items():
        p = os.path.join(d, run, 'trace.jsonl.gz')
        if not os.path.isfile(p):
            print(f'{seed}: трассы нет'); continue
        L, ans, distinct, n = Lab(seed, {}, None), {}, set(), 0
        with gzip.open(p, 'rt', encoding='utf-8') as g:
            for line in g:
                n += 1
                t = json.loads(line)
                res = t.get('results') or []
                if res:
                    distinct.add(frozenset(norm(x) for x in res[:10]))
                if t.get('agent') != 'chrome' or t.get('status') not in ('ok', 'empty'):
                    continue
                q, cp = norm(t.get('query_sent') or ''), t.get('cp_override')
                if cp in (1, 2) and q == f'{q[:cp]} {L.seed}' and q[:cp].isalpha() and q[:cp].isascii() and t.get('suffix_type') in ('PBG', 'PB', 'PE'):
                    if len(res) > len(ans.get(q[:cp], ())):
                        ans[q[:cp]] = [str(x) for x in res]
        two = {k: v for k, v in ans.items() if len(k) == 2}
        full = [k for k, v in two.items() if len(v) >= FULL]
        live = living(L, (x for v in ans.values() for x in v))
        kids = {1: set(), 2: set(), 3: set()}
        for k in full:
            for x in L.kids(k, two[k]):
                for m in kids:
                    if live[x] >= m:
                        kids[m].add(x)
        print(f"{seed}: запросов префикса {n}, разных ответов {len(distinct)}; пар с ответом {sum(1 for v in two.values() if v)}, полных {len(full)}; "
              f"добавка первого шага: живые от 1 — {len(kids[1])}, от 2 — {len(kids[2])}, от 3 — {len(kids[3])}", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
