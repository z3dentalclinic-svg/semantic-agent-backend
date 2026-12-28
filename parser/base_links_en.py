"""
Base Links EN v0.1 — связки годных ключей для общей базы (Andrew 28.12.2026, 17:54: «совместить все годные ключи в одну общую базу,
где обязательно указаны связки, по которым ключ пришёл»).
Связка — как в parser/links_en.py: парсер + агент + блок карты + структура + позиция курсора + значение перебора. Один запрос к Google.
Только читает: итоги цепочки (метки VALID / GREY прогонов w8 и w9) и трассы прогонов парсеров из ops/chain_en_seeds.json.
Ключ сверяется по общей записи (parser/merge_en.canon), поэтому women's и womens — один ключ.
По каждому годному ключу считает: по скольким связкам он пришёл, сколько запросов его вернули, сколько связок в каждом блоке
(парсер | агент | блок). Полный список связок выгружается для ключей, пришедших не более чем по CAP связкам: у остальных связок тысячи.
Ничего не парсит, не пишет на сервере и не меняет. Платных запросов нет. На экран — числа; данные — зашифрованной выгрузкой.
0.2: job["extra"] = {сид: [первые 12 знаков sha256 общей записи ключа]} — ключи базы, которых нет среди меток VALID / GREY (пометки глазами):
     их связки ищутся прямо в трассах; job["only_extra"] — выгрузить только их.
"""
import argparse
import collections
import gzip
import hashlib
import json
import os
import resource
import time

from parser.planner_deep_en import export                                                 # выгрузка ключом опытов
from parser.links_en import rid
from parser.merge_en import canon
from parser.raw_count_en import RUNS_ENV, run_dirs, slug_of

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TAGS = ('w8', 'w9')
norm = lambda s: ' '.join(str(s).lower().split())


def valid(base, seed):
    """общая запись годного ключа → номер; метки VALID и GREY любого из прогонов TAGS (итог и отложенные)."""
    ids, per_tag = {}, {}
    for tag in TAGS:
        d = os.path.join(base, f"{tag}-{slug_of(seed)}")
        n = 0
        for name in ('result.jsonl.gz', 'glue.jsonl.gz'):
            f = os.path.join(d, name)
            if os.path.isfile(f):
                with gzip.open(f, 'rt', encoding='utf-8') as g:
                    for line in g:
                        o = json.loads(line)
                        if o.get('label') in ('VALID', 'GREY'):
                            ids.setdefault(canon(o['keyword']), len(ids))
                            n += 1
        per_tag[tag] = n
    return ids, per_tag


def read(runs, ids, extra=frozenset()):
    """runs: [(парсер, файл трассы)] → связка → [запросов, номера годных ключей или None]. extra — ключи по списку: получают номер при первой встрече."""
    R, n, memo = {}, collections.Counter(), {}
    for p, f in runs:
        with gzip.open(f, 'rt', encoding='utf-8') as g:
            for line in g:
                try:
                    t = json.loads(line)
                except ValueError:
                    n['битых строк'] += 1
                    continue
                r = rid(p, t)
                x = R.get(r)
                if x is None:
                    x = R[r] = [0, None]
                x[0] += 1
                n[p] += 1
                for kw in t.get('results') or ():
                    i = memo.get(kw)
                    if i is None:
                        c = canon(kw)
                        i = ids.get(c, -1)
                        if i < 0 and extra and hashlib.sha256(c.encode('utf-8')).hexdigest()[:12] in extra:
                            i = ids[c] = len(ids)
                        memo[kw] = i
                    if i >= 0:
                        if x[1] is None:
                            x[1] = set()
                        x[1].add(i)
    return R, n


def pack(seed, ids, R, cap):
    N = len(ids)
    names = [None] * N
    for c, i in ids.items():
        names[i] = c
    cnt, req, kb = [0] * N, [0] * N, [None] * N
    blocks, block_req = {}, []
    for r, (c, s) in R.items():
        p, agent, t = r.split('\t', 3)[:3]
        b = blocks.setdefault(f"{p}|{agent}|{t}", len(blocks))
        if b == len(block_req):
            block_req.append([0, 0, 0])
        br = block_req[b]
        br[0] += 1; br[1] += c; br[2] += 1 if s else 0
        for i in s or ():
            cnt[i] += 1; req[i] += c
            if kb[i] is None:
                kb[i] = collections.Counter()
            kb[i][b] += 1
    rare = {i for i in range(N) if 0 < cnt[i] <= cap}
    used, rc, kr = {}, [], {i: [] for i in rare}
    for r, (c, s) in R.items():
        if s:
            hit = [i for i in s if i in rare]
            if hit:
                j = used.setdefault(r, len(used))
                if j == len(rc):
                    rc.append(c)
                for i in hit:
                    kr[i].append(j)
    return {'seed': seed, 'cap': cap, 'keys': names, 'cnt': cnt, 'req': req, 'blocks': sorted(blocks, key=blocks.get), 'block_req': block_req,
            'kb': [[x for b, n in sorted(k.items()) for x in (b, n)] if k else [] for k in kb],
            'rids': sorted(used, key=used.get), 'rc': rc, 'kr': [sorted(kr[i]) if i in kr else None for i in range(N)]}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    load = lambda n: json.load(open(os.path.join(ROOT, 'ops', n), encoding='utf-8'))
    table, job, t0 = load('chain_en_seeds.json')['seeds'], load('base_links_en_job.json'), time.time()
    cap = int(job.get('cap') or 200)
    dirs = {p: run_dirs(p) for p in RUNS_ENV}
    for seed in job['seeds']:
        extra = frozenset((job.get('extra') or {}).get(seed) or ())
        ids, per_tag = ({}, {}) if job.get('only_extra') else valid(a.out_base, seed)
        runs, miss = [], 0
        for r in table[seed]:
            p, _, name = r.partition('=')
            f = os.path.join(dirs[p][name], 'trace.jsonl.gz') if name in dirs[p] else ''
            if os.path.isfile(f):
                runs.append((p, f))
            else:
                miss += 1
        R, n = read(runs, ids, extra)
        d = pack(seed, ids, R, cap)
        found = sum(1 for c in d['cnt'] if c)
        rare = sum(1 for k in d['kr'] if k is not None)
        print(f"== {slug_of(seed)}: годных {len(ids)} (метки по прогонам {per_tag}; по списку {len(extra)}); найдено в трассах {found}; запросов {sum(v for k, v in n.items() if k in RUNS_ENV)} "
              f"{dict(n)}; трасс нет {miss}; связок {len(R)}, с годными {sum(1 for x in R.values() if x[1])}; ключей со списком связок (≤{cap}) {rare}, "
              f"связок в списках {len(d['rids'])}; блоков {len(d['blocks'])}; {time.time() - t0:.0f} с; память {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024} МБ", flush=True)
        del R
        export('base-links-' + slug_of(seed), d)
        del d
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
