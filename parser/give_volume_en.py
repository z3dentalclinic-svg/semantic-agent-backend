"""
Give Volume EN v0.1 — частота Google по ключам сида, запрошенная parser/volume_new_en.py (годные ключи и закрытый список внешней выгрузки),
для сверки на стороне того, кто сверяет (Andrew 02.01.2027, 04:46: «получи частотку по ключам семраш и сравни только частотные ихние и наши»).
Уходит содержимое out/research-new/volume-<сид>.json.gz: ключ в общей записи (parser/merge_en.canon) → частота. В журнал — только
зашифрованным (открытый ключ ops/give_pub.pem). На экран — только числа. Только читает готовый файл; сети и платных запросов нет.
"""
import argparse
import gzip
import hashlib
import json
import os

from parser.export_en import WIDTH, seal
from parser.test_compare_en import slug_of

GIVE_VOLUME_EN_BUILD = 'give_volume_en_0.1'
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'give_volume_en_job.json'), encoding='utf-8'))
    for seed in job['seeds']:
        slug = slug_of(seed)
        with gzip.open(os.path.join(a.out_base, 'research-new', f'volume-{slug}.json.gz'), 'rt', encoding='utf-8') as g:
            d = json.load(g)
        vol = {h: max((x or 0) for x in v) for h, v in (d.get('volume') or {}).items()}
        print(f"{GIVE_VOLUME_EN_BUILD}: {seed}: файл от {d.get('when')}, метки {d.get('tags')}, страны {d.get('countries')}, спрошено {d.get('asked')}; ключей с ответом {len(vol)}, с частотой больше нуля {sum(1 for v in vol.values() if v)}")
        data = gzip.compress(json.dumps({'seed': seed, 'when': d.get('when'), 'countries': d.get('countries'), 'volume': vol}, ensure_ascii=False).encode('utf-8'), 9)
        z = seal(data, os.path.join(ROOT, 'ops', 'give_pub.pem'))
        print(f"#GK {slug} {hashlib.sha256(data).hexdigest()} {len(data)} {z['key']}")
        for i in range(0, len(z['data']), WIDTH):
            print(f"#GD {slug} {z['data'][i:i + WIDTH]}")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
