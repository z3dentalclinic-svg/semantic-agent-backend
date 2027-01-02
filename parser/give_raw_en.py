"""
Give Raw EN v0.1 — сырьё исследования сида и решения фильтров по нему, для сверки с внешней выгрузкой на стороне того, кто сверяет
(Andrew 02.01.2027, 04:37: «сравни с семраш наш парсер по этому сиду»). Ключи внешней выгрузки (Semrush) в репозиторий и на сервер
не передаются — правило Andrew; поэтому сверка идёт там, где лежит выгрузка, а отсюда забираются только наши ключи.
Что уходит: все разные ключи сырья четырёх прогонов сида (в общей записи parser/merge_en.canon), какие парсеры их принесли,
и метка цепочки фильтров (V — годный, G — спорный, T — мусор, S — отложен; нет метки — отсеян первой чисткой).
В журнал — только зашифрованным (открытый ключ ops/give_pub.pem, как parser/merged_new_en.py). На экран — только числа.
Только читает готовые файлы; сети и платных запросов нет.
"""
import argparse
import collections
import gzip
import hashlib
import json
import os

from parser.export_en import WIDTH, seal
from parser.merge_en import canon
from parser.test_compare_en import PARSERS, keywords, slug_of

GIVE_RAW_EN_BUILD = 'give_raw_en_0.1'
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BIT = {'suffix': 1, 'prefix': 2, 'infix': 4, 'missed': 8}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'give_raw_en_job.json'), encoding='utf-8'))
    st = json.load(open(os.path.join(a.out_base, 'research-new', 'state.json'), encoding='utf-8'))
    for seed in job['seeds']:
        slug = slug_of(seed)
        mask = {}
        for p in PARSERS:
            r = (st['runs'].get(seed) or {}).get(p) or {}
            d = os.environ.get(f'{p.upper()}_EN_RUNS_DIR') or f'/var/data/{p}_en_runs'
            f = os.path.join(d, str(r.get('run_id')), 'keywords.jsonl.gz')
            if not (r.get('ok') and os.path.isfile(f)):
                print(f'{seed} / {p}: файла ключей нет')
                continue
            for k in keywords(f):
                c = canon(k)
                mask[c] = mask.get(c, 0) | BIT[p]
        label, n = {}, collections.Counter()
        rank = {'V': 3, 'G': 2, 'T': 1, 'S': 0}
        for name, fixed in (('result.jsonl.gz', None), ('glue.jsonl.gz', 'S')):
            f = os.path.join(a.out_base, f"{job['tag']}-{slug}", name)
            if os.path.isfile(f):
                with gzip.open(f, 'rt', encoding='utf-8') as g:
                    for line in g:
                        o = json.loads(line)
                        x = fixed or {'VALID': 'V', 'GREY': 'G', 'TRASH': 'T'}.get(o.get('label'))
                        c = canon(o['keyword'])
                        if x and rank[x] >= rank.get(label.get(c), -1):
                            label[c] = x
        for c in label:
            mask.setdefault(c, 0)
        n.update(label.values())
        rows = [[c, m, label.get(c)] for c, m in sorted(mask.items())]
        print(f"{GIVE_RAW_EN_BUILD}: {seed}: разных ключей сырья {len(rows)}; с меткой цепочки {len(label)}: {dict(n)}; без метки (отсеяны первой чисткой) {len(rows) - len(label)}")
        data = gzip.compress(json.dumps({'seed': seed, 'tag': job['tag'], 'columns': ['canon', 'parsers', 'label'], 'rows': rows}, ensure_ascii=False).encode('utf-8'), 9)
        z = seal(data, os.path.join(ROOT, 'ops', 'give_pub.pem'))
        print(f"#GK {slug} {hashlib.sha256(data).hexdigest()} {len(data)} {z['key']}")
        for i in range(0, len(z['data']), WIDTH):
            print(f"#GD {slug} {z['data'][i:i + WIDTH]}")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
