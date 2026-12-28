"""
Base Survey EN v0.1 — что лежит на сервере для общей базы годных ключей (Andrew 28.12.2026, 17:54): только чтение и числа.
По каждому сиду: какие прогоны цепочки есть (тег → сколько VALID / GREY / TRASH), ответ планировщика на сид (устройство файла),
файлы связок (out/links), итог добора, трассы прогонов. Ничего не пишет, не запускает и не меняет. Платных запросов нет.
"""
import argparse
import collections
import glob
import gzip
import json
import os
import re
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
from parser.raw_count_en import RUNS_ENV, run_dirs, slug_of                               # noqa: E402

NAME = re.compile(r'^[A-Za-z_][A-Za-z0-9_\-]{0,24}$')


def shape(x, depth=0):
    """Устройство данных без самих ключей: имена полей, длины списков."""
    if isinstance(x, dict):
        if depth >= 4:
            return f"dict[{len(x)}]"
        names = [k for k in x if NAME.match(str(k))]
        if len(names) != len(x) or len(x) > 30:
            v = next(iter(x.values())) if x else None
            return f"dict[{len(x)} ключей-строк → {shape(v, depth + 1)}]"
        return '{' + ', '.join(f"{k}: {shape(v, depth + 1)}" for k, v in x.items()) + '}'
    if isinstance(x, list):
        return f"list[{len(x)}]" + (f" of {shape(x[0], depth + 1)}" if x and depth < 4 else '')
    if isinstance(x, str):
        return 'str' if not NAME.match(x) or len(x) > 12 else f"'{x}'"
    return type(x).__name__ if not isinstance(x, (int, float, bool)) or x is None else repr(x) if isinstance(x, bool) else type(x).__name__


def labels(path):
    c = collections.Counter()
    try:
        with gzip.open(path, 'rt', encoding='utf-8') as f:
            for line in f:
                c[json.loads(line).get('label')] += 1
    except Exception as e:                                    # noqa: BLE001
        c['ошибка ' + type(e).__name__] += 1
    return dict(c)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    base, t0 = a.out_base, time.time()
    seeds = json.load(open(os.path.join(ROOT, 'ops', 'chain_en_seeds.json'), encoding='utf-8'))['seeds']
    day = lambda p: time.strftime('%m-%d %H:%M', time.gmtime(os.path.getmtime(p)))
    top = collections.Counter(re.sub(r'-.*$', '', n) for n in os.listdir(base) if os.path.isdir(os.path.join(base, n)))
    print('папки итогов по тегам:', dict(sorted(top.items())))
    print('прочее в out:', sorted(n for n in os.listdir(base) if not re.match(r'^[a-z]+\d*-', n))[:40])
    dirs = {p: run_dirs(p) for p in RUNS_ENV}
    for si, (seed, runs) in enumerate(seeds.items()):
        slug = slug_of(seed)
        print(f"== сид {si + 1} ({len(seed.split())} слов, прогонов в списке {len(runs)})")
        for d in sorted(glob.glob(os.path.join(base, '*-' + slug)), key=os.path.getmtime)[-7:]:
            tag = os.path.basename(d)[:-len(slug) - 1]
            r, g = os.path.join(d, 'result.jsonl.gz'), os.path.join(d, 'glue.jsonl.gz')
            print(f"   {tag:8} {day(d)} итог {labels(r) if os.path.isfile(r) else 'нет'}; отложено {sum(labels(g).values()) if os.path.isfile(g) else 'нет'}; файлы {sorted(os.listdir(d))[:8]}")
        for name in ('planner', 'links', 'dobor'):
            for f in sorted(glob.glob(os.path.join(base, name, slug + '*'))):
                line = f"   {name}/{os.path.basename(f)[len(slug):]} {day(f)} {os.path.getsize(f) // 1024} КБ"
                if name == 'planner' or (name == 'links' and f.endswith(slug + '.json.gz') and os.path.getsize(f) < 30e6):
                    try:
                        d = json.load(gzip.open(f, 'rt', encoding='utf-8'))
                        line += ' ' + shape(d)[:900]
                    except Exception as e:                    # noqa: BLE001
                        line += ' ошибка ' + type(e).__name__
                print(line)
        tr = []
        for r in runs:
            p, _, nm = r.partition('=')
            f = os.path.join(dirs[p][nm], 'trace.jsonl.gz') if nm in dirs[p] else ''
            tr.append(f"{p}:{os.path.getsize(f) // (1 << 20)}МБ" if os.path.isfile(f) else f"{p}:нет")
        print('   трассы:', ' '.join(tr), f"; {time.time() - t0:.0f} с", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
