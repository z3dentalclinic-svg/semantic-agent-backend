"""
Test Pack EN v0.1 — закрытая выгрузка ГОТОВЫХ прогонов тестового парсера (out/test-parser) для подсчёта доли нужных ключей вне сервера.
Ничего не спрашивает у Google, платных запросов нет. Берёт прогоны с момента --since (UTC, как в имени папки: 20270102-131500) с указанной картой:
из каждого — summary.json и пары «подсказка — номер запроса, который принёс её первым». Один зашифрованный файл на карту: out/map-rebuild/<имя>.sealed
(AES-256, ключ — RSA-4096, ops/export_pub_map_rebuild.pem); печатает его ops/map_data_en_print.sh. На экран — только числа.

    python -m parser.test_pack_en --out-base ПАПКА --since 20270102-130000 --name test-k1
"""
import argparse
import collections
import gzip
import json
import os
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
_extra = os.environ.get('EN_EXTRA_SITE')
if _extra and os.path.isdir(_extra) and _extra not in sys.path:
    sys.path.append(_extra)

from parser.map_data_en import write                                                      # noqa: E402

NAMES = {'старая': 'old', 'новая': 'new', 'новая+слои': 'layers'}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True); ap.add_argument('--since', required=True); ap.add_argument('--name', required=True)
    a = ap.parse_args(argv)
    t0, src, out = time.time(), os.path.join(a.out_base, 'test-parser'), os.path.join(a.out_base, 'map-rebuild')
    P = collections.defaultdict(list)
    for d in sorted(x for x in os.listdir(src) if x[:1] == '2' and x >= a.since):
        f = os.path.join(src, d)
        if not os.path.isfile(os.path.join(f, 'summary.json')):
            print(f'   {d[:15]}: сводки ещё нет — пропущен', flush=True)
            continue
        s = json.load(open(os.path.join(f, 'summary.json'), encoding='utf-8'))
        with gzip.open(os.path.join(f, 'found.jsonl.gz'), 'rt', encoding='utf-8') as g:
            F = [(r['keyword'], r['n']) for r in map(json.loads, g)]
        P[s.get('map') or 'старая'].append({'dir': d, 'head': s, 'found': F})
    os.makedirs(out, exist_ok=True)
    for m, runs in P.items():
        print(f"   карта {m}: прогонов {len(runs)}, подсказок {sum(len(x['found']) for x in runs)}", flush=True)
        write(out, f"{a.name}-{NAMES.get(m, 'other')}", runs, t0)
    return 0 if P else 1


if __name__ == '__main__':
    raise SystemExit(main())
