"""
Base Struct EN v0.2 — какие структуры карт приносят какие годные ключи (Andrew 28.12.2026, 18:47: «найди связки по каждому парсеру,
где есть пересечение с планировщиком; всегда ли они его дают или только на отдельном сиде»).
Структура = связка без значения перебора: парсер + агент + блок карты + структура + позиция курсора; обобщение то же, что в
parser/links_en.py (coarse): убрано то, что зависит от сида, — номер слова в поломке, цифра, место курсора внутри сида.
По каждому сиду выгружает: все структуры (сколько запросов ушло, сколько в структуре связок, сколько из них дали годный ключ) и
для каждой структуры — номера годных ключей, которые она принесла. Сверка с планировщиком и свод по сидам делаются вне сервера.
Только читает итоги цепочки (w8, w9) и трассы прогонов. Ничего не пишет и не меняет. Платных запросов нет.
На экран — числа; данные — зашифрованной выгрузкой.
"""
import argparse
import base64
import json
import os
import resource
import time
import zlib

from parser.planner_deep_en import export                                                 # выгрузка ключом опытов
from parser.base_links_en import read, valid
from parser.links_en import coarse
from parser.raw_count_en import RUNS_ENV, run_dirs, slug_of

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def varint(n, out):
    while True:
        b = n & 0x7f
        n >>= 7
        out.append(b | (0x80 if n else 0))
        if not n:
            return


def pack(seed, ids, R):
    names = [None] * len(ids)
    for c, i in ids.items():
        names[i] = c
    S = {}
    while R:
        r, (c, s) = R.popitem()
        x = S.get(coarse(r))
        if x is None:
            x = S[coarse(r)] = [0, 0, 0, None]
        x[0] += c; x[1] += 1; x[2] += 1 if s else 0
        if s:
            if x[3] is None:
                x[3] = set()
            x[3] |= s
    order = sorted(S)
    buf, pairs = bytearray(), 0
    for k in order:
        a = sorted(S[k][3] or ())
        pairs += len(a)
        varint(len(a), buf)
        prev = -1
        for i in a:
            varint(i - prev, buf)
            prev = i
    return {'seed': seed, 'keys': names, 'structs': order, 'req': [S[k][0] for k in order], 'links': [S[k][1] for k in order], 'links_valid': [S[k][2] for k in order],
            'inc': base64.b64encode(zlib.compress(bytes(buf), 9)).decode('ascii')}, pairs


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    load = lambda n: json.load(open(os.path.join(ROOT, 'ops', n), encoding='utf-8'))
    table, job, t0 = load('chain_en_seeds.json')['seeds'], load('base_struct_en_job.json'), time.time()
    dirs = {p: run_dirs(p) for p in RUNS_ENV}
    for seed in job['seeds']:
        ids, per_tag = valid(a.out_base, seed)
        runs = []
        for r in table[seed]:
            p, _, name = r.partition('=')
            f = os.path.join(dirs[p][name], 'trace.jsonl.gz') if name in dirs[p] else ''
            if os.path.isfile(f):
                runs.append((p, f))
        R, n = read(runs, ids, frozenset((job.get('extra') or {}).get(seed) or ()))   # 0.2: ключи базы вне меток VALID / GREY — по списку хешей
        nl = len(R)
        d, pairs = pack(seed, ids, R)
        print(f"== {slug_of(seed)}: годных {len(ids)}; трасс {len(runs)} из {len(table[seed])}; запросов {sum(v for k, v in n.items() if k in RUNS_ENV)}; связок {nl}; "
              f"структур {len(d['structs'])}, с годными {sum(1 for x in d['links_valid'] if x)}; пар «структура — ключ» {pairs}; {time.time() - t0:.0f} с; "
              f"память {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024} МБ", flush=True)
        export('base-struct-' + slug_of(seed), d)
        del d
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
