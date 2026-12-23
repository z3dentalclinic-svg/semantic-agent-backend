"""
raw_trace_en.py — сверка источников: все ли подсказки Google из трейса прогонов попали в файлы ключей, с которых начинается цепочка.

Для каждого прогона сидов из ops/chain_en_seeds.json читает trace.jsonl.gz (строка на запрос: что спросили, что ответил Google) и
считает разные подсказки, которых нет в keywords.jsonl.gz того же прогона. Только чтение; на экран — числа.

  python -m parser.raw_trace_en --out-base /opt/fgs/prefilter_en/out        (сиды — ops/raw_trace_en_job.json)
"""
import argparse
import gzip
import json
import os
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from parser.raw_count_en import RUNS_ENV, keys_of, run_dirs, slug_of                      # noqa: E402

norm = lambda s: ' '.join(str(s).lower().split())


def side_blocks(path) -> set:
    """Подсказки из блоков «человеческая сессия» и «мобильный»: парсер хранит их в сводке прогона отдельно, в файл ключей они не идут."""
    f = os.path.join(path, 'summary.json.gz')
    out = set()
    if not os.path.isfile(f):
        return out
    try:
        d = json.load(gzip.open(f, 'rt', encoding='utf-8'))
    except Exception:                                         # noqa: BLE001
        return out

    def walk(x):
        if isinstance(x, dict):
            for k, v in x.items():
                if k == 'results' and isinstance(v, list):
                    out.update(norm(t) for t in v if isinstance(t, str))
                else:
                    walk(v)
        elif isinstance(x, list):
            for v in x:
                walk(v)
    for k in ('experiments', 'human', 'mobile', 'blocks'):
        if k in d:
            walk(d[k])
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=False)
    ap.add_argument('--limit', type=float, default=370.0)
    a = ap.parse_args(argv)
    load = lambda n: json.load(open(os.path.join(ROOT, 'ops', n), encoding='utf-8'))
    table, job = load('chain_en_seeds.json')['seeds'], load('raw_trace_en_job.json')
    dirs, t0 = {p: run_dirs(p) for p in RUNS_ENV}, time.time()
    if job.get('only_side'):                                  # подсказки боковых блоков, которых нет в файлах ключей, — в зашифрованном виде
        import hashlib
        from parser.export_en import WIDTH, seal
        rows = []
        for seed in job['seeds']:
            side, union = set(), set()
            for r in table[seed]:
                p, _, name = r.partition('=')
                side |= side_blocks(dirs[p][name]); union |= keys_of(dirs[p][name])
            rows += [[k, seed] for k in sorted(side - union)]
            print(f'== {slug_of(seed)}: в боковых блоках {len(side)}, нет в файлах ключей {len(side - union)}; {time.time() - t0:.0f} с', flush=True)
        data = gzip.compress(json.dumps({'keys': rows, 'raw_union': 0, 'records': 0}, ensure_ascii=False).encode('utf-8'))
        z = seal(data, os.path.join(ROOT, 'ops', 'export_pub.pem'))
        print(f"#EK side {hashlib.sha256(data).hexdigest()} {len(data)} {z['key']}")
        for i in range(0, len(z['data']), WIDTH):
            print(f"#ED side {z['data'][i:i + WIDTH]}")
        return 0
    for seed in job['seeds']:
        tot, side, union = [0, 0, 0, 0], set(), set()
        for r in table[seed]:
            p, _, name = r.partition('=')
            path = dirs[p][name]
            tr = os.path.join(path, 'trace.jsonl.gz')
            if time.time() - t0 > a.limit:
                print('   время вышло'); return 0
            if not os.path.isfile(tr):
                print(f'   {slug_of(seed)} {p} {name[:15]}: трейса нет'); continue
            side |= side_blocks(path)
            seen, n, bad = set(), 0, 0
            with gzip.open(tr, 'rt', encoding='utf-8') as f:
                for line in f:
                    n += 1
                    if '"results": []' in line:
                        continue
                    try:
                        seen.update(json.loads(line).get('results') or ())
                    except ValueError:
                        bad += 1
            got = {norm(x) for x in seen}
            keys = keys_of(path)
            miss = len(got - keys)
            union |= keys
            tot = [tot[0] + n, tot[1] + len(got), tot[2] + len(keys), tot[3] + miss]
            print(f'   {slug_of(seed)[:24]:24s} {p:6s} {name[:15]}: ответов {n}, разных подсказок {len(got)}, в файле ключей {len(keys)}, нет в файле {miss}, лишних {len(keys - got)}' + (f', битых строк {bad}' if bad else ''), flush=True)
        print(f'   {slug_of(seed)[:24]:24s} блоки «человеческая сессия» и «мобильный»: подсказок {len(side)}, из них нет ни в одном файле ключей сида {len(side - union)}')
        print(f'== {slug_of(seed)}: ответов {tot[0]}, подсказок (сумма по прогонам) {tot[1]}, в файлах {tot[2]}, потеряно {tot[3]}; {time.time() - t0:.0f} с', flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
