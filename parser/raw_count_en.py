"""
raw_count_en.py — сколько сырых ключей было на входе английской цепочки и куда они делись до платных слоёв.

Только читает: файлы ключей прогонов (keywords.jsonl.gz) и сохранённые итоги пре-фильтра (out/chain-cache). Ничего не парсит,
моделей не вызывает. На экран — только числа и имена прогонов (ключи не печатаются).

  python -m parser.raw_count_en --out-base /opt/fgs/prefilter_en/out
"""
import argparse
import collections
import glob
import gzip
import json
import os
import pickle
import re
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
_extra = os.environ.get('EN_EXTRA_SITE')
if _extra and _extra not in sys.path:
    sys.path.append(_extra)

RUNS_ENV = {'suffix': ('SUFFIX_EN_RUNS_DIR', 'suffix_en_runs'), 'prefix': ('PREFIX_EN_RUNS_DIR', 'prefix_en_runs'),
            'infix': ('INFIX_EN_RUNS_DIR', 'infix_en_runs'), 'missed': ('MISSED_EN_RUNS_DIR', 'missed_en_runs')}
KW = re.compile(r'"keyword"\s*:\s*("(?:[^"\\]|\\.)*")')


def slug_of(seed: str) -> str:
    return ''.join(ch if ch.isalnum() else '-' for ch in seed.lower())[:40]


def run_dirs(parser: str):
    env, name = RUNS_ENV[parser]
    seen = {}
    for d in (os.getenv(env), os.path.join('/var/data', name), os.path.join('/opt/fgs/app', name)):
        if d and os.path.isdir(d):
            for p in sorted(glob.glob(os.path.join(d, '*'))):
                if os.path.isfile(os.path.join(p, 'keywords.jsonl.gz')):
                    seen.setdefault(os.path.basename(p), p)
    return seen


def keys_of(path: str) -> set:
    out = set()
    with gzip.open(os.path.join(path, 'keywords.jsonl.gz'), 'rt', encoding='utf-8') as f:
        for line in f:
            m = KW.search(line, 0, 4000)
            if m:
                out.add(' '.join(json.loads(m[1]).lower().split()))
    return out


def meta(path: str) -> str:
    try:
        d = json.load(open(os.path.join(path, 'meta.json'), encoding='utf-8'))
    except Exception:
        return ''
    return str(d.get('status') or '')


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    ap.add_argument('--limit', type=float, default=330.0)
    a = ap.parse_args(argv)
    t0 = time.time()
    seeds = json.load(open(os.path.join(ROOT, 'ops', 'chain_en_seeds.json'), encoding='utf-8'))['seeds']
    dirs = {p: run_dirs(p) for p in RUNS_ENV}
    print('прогонов на сервере: ' + ', '.join(f'{p} {len(d)}' for p, d in dirs.items()))
    known = {slug_of(s) for s in seeds}
    other = collections.Counter()
    for p, d in dirs.items():
        for name in d:
            sl = name.split('-', 2)[2] if name.count('-') >= 2 else name
            if sl[:40] not in known and not any(sl.startswith(k[:30]) for k in known):
                other[sl] += 1
    print('прогоны других сидов: ' + ', '.join(f'{k} ×{v}' for k, v in sorted(other.items())))
    tot = collections.Counter()
    for seed, used in seeds.items():
        sl = slug_of(seed)
        files = sorted(glob.glob(os.path.join(a.out_base, 'chain-cache', f'pre-{sl}-*.pkl.gz')), key=os.path.getmtime)
        rec, rules, left, glue = None, {}, None, None
        if files:
            with gzip.open(files[-1], 'rb') as f:
                d = pickle.load(f)
            rec, rules, left, glue = d['records'], d.get('rules') or {}, len(d['ev']), len(d['glue'])
            build = d.get('build')
            del d
        print(f"== {sl}: сырых {rec}; пре-фильтр ({build if files else '-'}) снял {rec - left - glue if rec else '-'}, осталось {left} + отложено {glue}; правила {json.dumps(rules, ensure_ascii=False)}")
        tot.update({'сырых': rec or 0, 'осталось': left or 0, 'отложено': glue or 0})
        used_ids = {u.partition('=')[2]: u.partition('=')[0] for u in used}
        union = set()
        mine = [(p, n, path) for p, dd in dirs.items() for n, path in dd.items() if n.split('-', 2)[-1][:40] == sl[:40] or n in used_ids]
        for p, n, path in sorted(mine, key=lambda x: x[1] not in used_ids):
            if time.time() - t0 > a.limit:
                print('   время вышло — дальше не считаю')
                break
            ks = keys_of(path)
            new = len(ks - union)
            union |= ks
            print(f"   {'взят    ' if n in used_ids else 'НЕ ВЗЯТ '} {p:6s} {n}: ключей {len(ks)}, новых к предыдущим {new}, {meta(path)}", flush=True)
        print(f"   всего разных по всем прогонам сида: {len(union)}", flush=True)
    print('ИТОГО ' + json.dumps(tot, ensure_ascii=False) + f'; {time.time() - t0:.0f} с')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
