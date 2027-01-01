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
        vf = os.path.join(a.out_base, 'research-new', f'volume-{slug}.json.gz')      # 01.01: частота планировщика Google (parser/volume_new_en.py), если запрошена
        if os.path.isfile(vf):
            with gzip.open(vf, 'rt', encoding='utf-8') as g:
                gv = {h: max((x or 0) for x in v) for h, v in (json.load(g).get('volume') or {}).items()}
            wf = {h for h in valid if gv.get(h)}
            sm = lambda S: sum(gv[h] for h in S)
            print(f"{seed}, ключи с частотой Google: годных с частотой {len(wf)} из {len(valid)}; тестовый парсер нашёл {len(wf & found)} = {100.0 * len(wf & found) / max(len(wf), 1):.1f}%; "
                  f"по сумме частоты {100.0 * sm(wf & found) / max(sm(wf), 1):.1f}%; с частотой выше 10: годных {sum(1 for h in wf if gv[h] > 10)}, найдено {sum(1 for h in wf & found if gv[h] > 10)} = "
                  f"{100.0 * sum(1 for h in wf & found if gv[h] > 10) / max(sum(1 for h in wf if gv[h] > 10), 1):.1f}%")
            tot['wf'] += len(wf)
            tot['wf_hit'] += len(wf & found)
        tot['valid'] += len(valid)
        tot['hit'] += len(hit)
        tot['seeds'] += 1
    if tot['seeds']:
        print(f"ВСЕГО по {tot['seeds']} сидам: годных {tot['valid']}, найдено {tot['hit']} = {100.0 * tot['hit'] / max(tot['valid'], 1):.1f}%")
        if tot['wf']:
            print(f"ВСЕГО по ключам с частотой Google: годных {tot['wf']}, найдено {tot['wf_hit']} = {100.0 * tot['wf_hit'] / tot['wf']:.1f}%")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
