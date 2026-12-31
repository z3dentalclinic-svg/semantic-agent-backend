"""
Test Compare EN v0.1 — сверка тестового английского парсера с исследованием на новых сидах (Andrew 31.12.2026: «убедиться, что предыдущие редакции
карты не были подогнаны под результат и наши 90 процентов чистых ключей — воспроизводимый результат»).
По каждому сиду: годные ключи исследования (итог цепочки фильтров out/<tag>-<сид>/result.jsonl.gz, label VALID) и подсказки, которые нашёл тестовый
парсер за свои 3 000 запросов (out/test-parser/<прогон>-<сид>/found.jsonl.gz). Ключи сравниваются в одном виде (parser/merge_en.canon), одна страна
с обеих сторон. Только читает; платных запросов нет; на экран — только числа.
"""
import argparse
import collections
import glob
import gzip
import json
import os
import re

from parser.merge_en import canon

TEST_COMPARE_EN_BUILD = 'test_compare_en_0.1'
KW = re.compile(r'"keyword"\s*:\s*("(?:[^"\\]|\\.)*")')
PARSERS = ('suffix', 'prefix', 'infix', 'missed')
slug_of = lambda seed: ''.join(ch if ch.isalnum() else '-' for ch in seed.lower())[:40]


def keywords(path):
    with gzip.open(path, 'rt', encoding='utf-8') as f:
        for line in f:
            m = KW.search(line)
            if m:
                yield json.loads(m.group(1))


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    ap.add_argument('--tag', default='n1')
    a = ap.parse_args(argv)
    st = json.load(open(os.path.join(a.out_base, 'research-new', 'state.json'), encoding='utf-8'))
    print(f'{TEST_COMPARE_EN_BUILD}: сидов {len(st["seeds"])}; годные ключи — итог цепочки {a.tag}')
    tot = collections.Counter()
    for seed in st['seeds']:
        slug = slug_of(seed)
        res = os.path.join(a.out_base, f'{a.tag}-{slug}', 'result.jsonl.gz')
        tests = sorted(glob.glob(os.path.join(a.out_base, 'test-parser', f'*-{slug}', 'found.jsonl.gz')))
        if not os.path.isfile(res) or not tests:
            print(f'{seed}: {"нет итога фильтров" if not os.path.isfile(res) else "нет прогона тестового парсера"}')
            continue
        valid = set()
        with gzip.open(res, 'rt', encoding='utf-8') as f:
            for line in f:
                o = json.loads(line)
                if o.get('label') == 'VALID':
                    valid.add(canon(o['keyword']))
        raw, by = set(), collections.defaultdict(set)              # сырьё исследования: ключ → какие парсеры его принесли
        for p in PARSERS:
            r = (st['runs'].get(seed) or {}).get(p) or {}
            d = os.environ.get(f'{p.upper()}_EN_RUNS_DIR') or f'/var/data/{p}_en_runs'
            f = os.path.join(d, str(r.get('run_id')), 'keywords.jsonl.gz')
            if r.get('ok') and os.path.isfile(f):
                for k in keywords(f):
                    c = canon(k)
                    raw.add(c)
                    by[c].add(p)
        found = {canon(k) for k in keywords(tests[-1])}
        summ = json.load(open(os.path.join(os.path.dirname(tests[-1]), 'summary.json'), encoding='utf-8'))
        hit, miss = valid & found, valid - found
        only = collections.Counter((next(iter(by[k])) if len(by.get(k, ())) == 1 else 'несколько парсеров' if by.get(k) else 'нет в сырье') for k in miss)
        print(f"{seed}: годных ключей {len(valid)}, тестовый парсер нашёл {len(hit)} = {100.0 * len(hit) / max(len(valid), 1):.1f}%; "
              f"за {summ.get('seconds')} с и {summ.get('sent_by_queue')} запросов (исследование — {sum(((st['runs'][seed].get(p) or {}).get('total_queries') or 0) for p in PARSERS)}); "
              f"подсказок у теста {len(found)}, из них есть в сырье исследования {len(found & raw)}, новых {len(found - raw)}; сырых ключей исследования {len(raw)}; "
              f"потерянные годные по парсеру исследования: {dict(only.most_common())}; прогонов теста {len(tests)}")
        tot['valid'] += len(valid)
        tot['hit'] += len(hit)
        tot['seeds'] += 1
    if tot['seeds']:
        print(f"ВСЕГО по {tot['seeds']} сидам: годных {tot['valid']}, найдено {tot['hit']} = {100.0 * tot['hit'] / max(tot['valid'], 1):.1f}%")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
