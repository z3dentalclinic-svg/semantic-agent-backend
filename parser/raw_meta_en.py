"""
raw_meta_en.py — опись прогонов английских парсеров на сервере: какие карты и какими версиями прогонялись.

Только читает meta.json прогонов. На экран — имена прогонов, версии карт, включённые блоки, числа запросов и ключей (ключей не печатает).

  python -m parser.raw_meta_en --out-base /opt/fgs/prefilter_en/out
"""
import argparse
import collections
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from parser.raw_count_en import RUNS_ENV, run_dirs                                       # noqa: E402


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=False)
    ap.parse_args(argv)
    for p in RUNS_ENV:
        d = run_dirs(p)
        print(f'== {p}: прогонов {len(d)}')
        roots = collections.Counter(os.path.dirname(x) for x in d.values())
        for r in roots:
            other = sorted(n for n in os.listdir(r) if n not in d)
            print(f'   папка {r}: {roots[r]} прогонов; без файла ключей: ' + ', '.join(x for x in other)[:600])
        for name, path in sorted(d.items()):
            try:
                m = json.load(open(os.path.join(path, 'meta.json'), encoding='utf-8'))
            except Exception as e:
                m = {'status': f'нет meta ({type(e).__name__})'}
            b, pr = m.get('builds') or {}, m.get('params') or {}
            on = {k: v for k, v in pr.items() if v not in (None, '', 0, False, [], {}) and k not in ('seed', 'country', 'language', 'region', 'ip_pause', 'delay_min', 'delay_max', 'prior')}
            print(f"   {name}: {m.get('status')}, карта {b.get('generator')}, парсер {b.get('parser')}, запросов {m.get('total_queries')}, ключей {m.get('total_keywords')}; "
                  f"{json.dumps(on, ensure_ascii=False)[:420]}")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
