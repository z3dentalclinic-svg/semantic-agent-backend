"""
links_en.py — какие связки парсеров дают годные ключи и какие из этих ключей планировщик Google отдаёт сам (Andrew, 23.12.2026, 17:24:
«выбрать рабочие связки в парсере, отключить те, которые можно получать из планировщика»).

Связка = парсер + агент + структура карты + позиция курсора + значение перебора (как в suffix_analysis_en). Цена = число запросов к Google.
Только читает трассы прогонов (trace.jsonl.gz), итог цепочки (w8) и сохранённые ответы планировщика; ничего не парсит и не меняет.

  Шаг 1 (по сидам): out/links/<сид>.json.gz — связка → запросов отправлено, номера годных ключей «только у парсера» и «есть у Google».
  Шаг 2 ("total": true): сводка по всем сидам — какие связки не дают годных, какие дают только то, что есть у Google, и самый дешёвый набор
  связок, который сохраняет все годные ключи, которых у Google нет. На экран — числа; таблица связок — зашифрованной выгрузкой.
"""
import argparse
import collections
import gzip
import hashlib
import heapq
import json
import os
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from parser.merge_en import canon                                                         # noqa: E402
from parser.raw_count_en import RUNS_ENV, run_dirs, slug_of                               # noqa: E402

LINKS_EN_BUILD = 'links_en_0.2'     # 0.2: режим "raw" — какие ключи планировщика парсер нашёл (сырьё до чистки)
norm = lambda s: ' '.join(str(s).lower().split())


def accepted(base, job, seed) -> dict:
    """годный ключ (запись) → номер; одинаковые по общей записи ключи — один номер. Отбор тот же, что у перевода: метка цепочки ± пометки глазами"""
    skip, want = set(job.get('skip') or ()), set(job.get('want') or ())
    hh = lambda k: hashlib.sha256(f'want|{seed}|{k}'.encode('utf-8')).hexdigest()[:12]
    ids, out = {}, {}
    d = os.path.join(base, f"{job.get('tag') or 'w8'}-{slug_of(seed)}")
    for name in ('result.jsonl.gz', 'glue.jsonl.gz'):
        f = os.path.join(d, name)
        if os.path.isfile(f):
            with gzip.open(f, 'rt', encoding='utf-8') as g:
                for x in g:
                    o = json.loads(x)
                    k, h = o['keyword'], hh(o['keyword'])
                    if (o.get('label') in ('VALID', 'GREY') or h in want) and h[:8] not in skip:
                        out[norm(k)] = ids.setdefault(canon(k), len(ids))
    return out, ids


def google(base, seed) -> set:
    f = os.path.join(base, 'planner', slug_of(seed) + '.json.gz')
    if not os.path.isfile(f):
        return set()
    d = json.load(gzip.open(f, 'rt', encoding='utf-8'))
    out = set()

    def walk(x):
        if isinstance(x, dict):
            for k, v in x.items():
                if k in ('ideas', 'keys') or isinstance(v, (dict, list)):
                    walk(v)
        elif isinstance(x, list):
            for v in x:
                if isinstance(v, list) and v and isinstance(v[0], str):
                    out.add(canon(v[0]))
                elif isinstance(v, str):
                    out.add(canon(v))
                else:
                    walk(v)
    walk(d)
    return out


def rid(p, t) -> str:
    return '\t'.join((p, str(t.get('agent') or ''), str(t.get('suffix_type') or ''), str(t.get('structure') or ''), str(t.get('cp_tag') or ''), str(t.get('suffix_label') or '')))


def read_seed(runs, acc):
    """runs: [(парсер, файл трассы)] → связка → [запросов, множество номеров годных]"""
    R, n = {}, collections.Counter()
    for p, f in runs:
        with gzip.open(f, 'rt', encoding='utf-8') as g:
            for line in g:
                try:
                    t = json.loads(line)
                except ValueError:
                    n['битых строк'] += 1
                    continue
                x = R.setdefault(rid(p, t), [0, None])
                x[0] += 1
                n[p] += 1
                for kw in t.get('results') or ():
                    i = acc.get(norm(kw))
                    if i is not None:
                        if x[1] is None:
                            x[1] = set()
                        x[1].add(i)
    return R, n


def cover(items):
    """items: [(цена, множество)] → номера выбранных: каждый раз берётся связка, у которой больше всего новых ключей на один запрос; затем лишние убираются"""
    done, chosen = set(), []
    heap = [(-len(s) / c, i) for i, (c, s) in enumerate(items) if s]
    heapq.heapify(heap)
    while heap:
        _, i = heapq.heappop(heap)
        gain = len(items[i][1] - done)
        if not gain:
            continue
        v = -gain / items[i][0]
        if heap and v > heap[0][0]:
            heapq.heappush(heap, (v, i))
            continue
        done |= items[i][1]
        chosen.append(i)
    cnt = collections.Counter(k for i in chosen for k in items[i][1])
    keep = []
    for i in sorted(chosen, key=lambda i: (len(items[i][1]) / items[i][0], i)):          # сначала самые невыгодные
        if all(cnt[k] > 1 for k in items[i][1]):
            for k in items[i][1]:
                cnt[k] -= 1
        else:
            keep.append(i)
    return keep, len(done)


def total(base, seeds, limit_s=360.0):
    t0, S = time.time(), {}
    for si, seed in enumerate(seeds):
        d = json.load(gzip.open(os.path.join(base, 'links', slug_of(seed) + '.json.gz'), 'rt', encoding='utf-8'))
        for r, (c, own, goo) in d['links'].items():
            x = S.setdefault(r, [0, 0, set(), 0, [0] * len(seeds)])
            x[0] += c
            x[1] += 1
            x[2].update(si * 1000000 + i for i in own)
            x[3] += len(goo)
            x[4][si] = len(own)
    names = sorted(S)
    items = [(S[r][0], S[r][2]) for r in names]
    keep, n = cover(items)
    print(f'покрытие: ключей только у парсера {n}; выбрано связок {len(keep)}, запросов {sum(items[i][0] for i in keep)}; {time.time() - t0:.0f} с', flush=True)
    k = set(keep)
    rows = []
    stat = collections.defaultdict(lambda: [0, 0])
    for i, r in enumerate(names):
        c, ns, own, goo, by = S[r]
        kind = 'нет годных' if not own and not goo else 'только то, что есть у Google' if not own else 'нужна' if i in k else 'повторяет другие'
        for g in ('все', r.split('\t', 1)[0]):
            stat[(g, kind)][0] += 1
            stat[(g, kind)][1] += c
        if own or goo:
            rows.append([r, c, ns, len(own), goo, kind, by])
    for (g, kind), (a, b) in sorted(stat.items()):
        print(f'{g:7s} {kind:30s} связок {a:7d}, запросов {b:9d}')
    return rows, {f'{g}|{kind}': v for (g, kind), v in stat.items()}


def raw_check(base, table, dirs, seeds, limit_s) -> dict:
    """Какие ключи планировщика парсер на самом деле нашёл (сырьё прогонов, до любой чистки): {сид: [[ключ планировщика, маска парсеров]]}"""
    from parser.raw_count_en import keys_of
    BIT, out, t0 = {'suffix': 1, 'prefix': 2, 'infix': 4, 'missed': 8}, {}, time.time()
    for seed in seeds:
        if time.time() - t0 > limit_s:
            print('время вышло'); break
        G, hit, n = google(base, seed), collections.Counter(), 0
        for r in table[seed]:
            p, _, name = r.partition('=')
            K = keys_of(dirs[p][name])
            n += len(K)
            for k in K:
                c = canon(k)
                if c in G:
                    hit[c] |= BIT[p]
        out[seed] = [[c, b] for c, b in sorted(hit.items())]
        print(f'== {slug_of(seed)}: ключей планировщика {len(G)}, есть в сырье парсера {len(hit)}; строк сырья {n}; {time.time() - t0:.0f} с', flush=True)
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    ap.add_argument('--limit', type=float, default=350.0)
    a = ap.parse_args(argv)
    load = lambda n: json.load(open(os.path.join(ROOT, 'ops', n), encoding='utf-8'))
    table, job, t0 = load('chain_en_seeds.json')['seeds'], load('links_en_job.json'), time.time()
    print(LINKS_EN_BUILD)
    os.makedirs(os.path.join(a.out_base, 'links'), exist_ok=True)
    if job.get('total'):
        from parser.export_en import WIDTH, seal
        rows, stat = total(a.out_base, job['seeds'])
        data = gzip.compress(json.dumps({'keys': rows, 'raw_union': 0, 'records': 0, 'stat': stat, 'seeds': job['seeds']}, ensure_ascii=False).encode('utf-8'), 9)
        z = seal(data, os.path.join(ROOT, 'ops', 'export_pub.pem'))
        print(f"#EK links {hashlib.sha256(data).hexdigest()} {len(data)} {z['key']}")
        for i in range(0, len(z['data']), WIDTH):
            print(f"#ED links {z['data'][i:i + WIDTH]}")
        return 0
    dirs = {p: run_dirs(p) for p in RUNS_ENV}
    if job.get('raw'):
        from parser.export_en import WIDTH, seal
        data = gzip.compress(json.dumps({'keys': [], 'raw_union': 0, 'records': 0, 'raw': raw_check(a.out_base, table, dirs, job['seeds'], a.limit)}, ensure_ascii=False).encode('utf-8'), 9)
        z = seal(data, os.path.join(ROOT, 'ops', 'export_pub.pem'))
        print(f"#EK rawcheck {hashlib.sha256(data).hexdigest()} {len(data)} {z['key']}")
        for i in range(0, len(z['data']), WIDTH):
            print(f"#ED rawcheck {z['data'][i:i + WIDTH]}")
        return 0
    for seed in job['seeds']:
        if time.time() - t0 > a.limit:
            print('время вышло'); return 0
        acc, ids = accepted(a.out_base, job, seed)
        G = google(a.out_base, seed)
        isg = {i for c, i in ids.items() if c in G}
        runs = []
        for r in table[seed]:
            p, _, name = r.partition('=')
            f = os.path.join(dirs[p][name], 'trace.jsonl.gz') if name in dirs[p] else ''
            if os.path.isfile(f):
                runs.append((p, f))
            else:
                print(f'   нет трассы: {p} {name[:15]}')
        R, n = read_seed(runs, acc)
        found = set().union(*[x[1] for x in R.values() if x[1]]) if R else set()
        out = {r: [c, sorted(s - isg) if s else [], sorted(s & isg) if s else []] for r, (c, s) in R.items()}
        with gzip.open(os.path.join(a.out_base, 'links', slug_of(seed) + '.json.gz'), 'wt', encoding='utf-8', compresslevel=5) as g:
            json.dump({'seed': seed, 'links': out}, g, ensure_ascii=False)
        print(f"== {slug_of(seed)}: годных {len(ids)}, есть у Google {len(isg)}; в трассах найдено {len(found)}; запросов {sum(v for k, v in n.items() if k in RUNS_ENV)} {dict(n)}; "
              f"связок {len(R)}, с годными {sum(1 for x in R.values() if x[1])}; {time.time() - t0:.0f} с", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
