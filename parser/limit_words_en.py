"""
Limit Words EN v0.1 — с каких букв начинаются слова подсказок по всем исследованным сидам (Andrew 01.01.2027, 05:14: «предложить точное решение»).
Нужно для порядка третьей буквы: таблица «начало слова → как часто оно встречается в подсказках» по всем сидам, кроме проверяемого, — то же,
чем для пар служит parser/map_en/map_values_en.csv. Только читает keywords.jsonl.gz законченных прогонов. Сети нет.
Слова уходят только зашифрованной выгрузкой, на экран — числа.
"""
import argparse
import collections
import glob
import gzip
import json
import os
import re
import time

from parser.limit_past_en import out

LIMIT_WORDS_EN_BUILD = 'limit_words_en_0.1'
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
norm = lambda s: ' '.join(str(s).lower().split())


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.parse_args(argv)
    t0, by = time.time(), collections.defaultdict(list)
    for p in ('suffix', 'prefix', 'infix', 'missed'):
        d = os.environ.get(f'{p.upper()}_EN_RUNS_DIR') or f'/var/data/{p}_en_runs'
        for m in sorted(glob.glob(os.path.join(d, '*', 'meta.json'))):
            try:
                o = json.load(open(m, encoding='utf-8'))
            except Exception:                                 # noqa: BLE001
                continue
            f = os.path.join(os.path.dirname(m), 'keywords.jsonl.gz')
            if o.get('status') == 'running' or not os.path.isfile(f) or not o.get('seed'):
                continue
            by[norm(o['seed'])].append((p, f, os.path.getsize(f)))
    W = {}
    for seed, fs in sorted(by.items()):
        best = {}
        for p, f, z in fs:                                    # самый полный прогон каждого парсера
            if p not in best or z > best[p][1]:
                best[p] = (f, z)
        keys = set()
        for f, _z in best.values():
            with gzip.open(f, 'rt', encoding='utf-8') as g:
                for line in g:
                    m = re.match(r'\{"keyword": ("(?:[^"\\]|\\.)*")', line)
                    try:
                        keys.add(norm(json.loads(m[1]) if m else json.loads(line)['keyword']))
                    except Exception:                         # noqa: BLE001
                        continue
        c = collections.Counter(w for k in keys for w in set(k.split()))
        if len(keys) >= 1000:
            W[seed] = {w: n for w, n in c.items() if re.fullmatch(r"[a-z][a-z'’-]*", w) and len(w) >= 2}
        print(f"{seed[:44]:44} прогонов {len(best)}, подсказок {len(keys)}, слов {len(W.get(seed, ()))}; {time.time() - t0:.0f} с", flush=True)
    out('words-by-seed', W, 'export_pub_limit.pem', t0)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
