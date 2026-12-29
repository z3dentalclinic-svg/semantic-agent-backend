"""
Virtual Map EN v0.1 — «виртуальная карта» из наименьшего числа запросов (Andrew 29.12.2026, 01:15: «нужно взять 10 сидов, установить на них
минимальное количество запросов, потом собрать из этого виртуальную карту и проверить на оставшихся 3 сидах»).
Запрос карты здесь — «связка + значение перебора» (структура без значения + буква / цифра / слово / вариант): такой запрос карта шлёт на
каждом сиде, где он строится. Берутся структуры набора из задания (ops/virtual_map_en_job.json, поле structs).
Для каждого разбиения 13 сидов на 10 учебных и 3 проверочных:
  1) на 10 учебных сидах подбирается наименьший набор запросов «связка + значение», который даёт все их ключи с частотой
     (жадно: каждый раз запрос с наибольшим числом новых ключей с частотой на один отправленный запрос; цена запроса — число учебных сидов,
     на которых он строится);
  2) этот набор — виртуальная карта — применяется к 3 проверочным сидам, которых подбор не видел: сколько запросов уходит и сколько ключей
     с частотой находится; рядом для сравнения — весь набор структур целиком и карта «все значения, давшие ключ с частотой на учебных сидах».
Считаются все 286 разбиений (или сколько успеется за отведённое время — число печатается).
Ключи с частотой названы в задании отпечатками; чистый набор — clean_keys из parser/clean_links_en.py, его размер сверяется с отданным файлом.
Только читает трассы прогонов. Ничего не парсит, не пишет на сервере и не меняет. Платных запросов нет. На экран — числа; таблицы —
выгрузкой (ключей в ней нет).
"""
import argparse
import collections
import hashlib
import heapq
import itertools
import json
import os
import resource
import time

from parser.base_links_en import read
from parser.clean_links_en import clean_keys
from parser.links_en import coarse
from parser.merge_en import canon
from parser.planner_deep_en import export                                                 # выгрузка ключом опытов
from parser.raw_count_en import RUNS_ENV, run_dirs, slug_of

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
VIRTUAL_MAP_EN_BUILD = 'virtual_map_en_0.1'
hh = lambda s, c: hashlib.sha256(f'vf|{s}|{c}'.encode('utf-8')).hexdigest()[:12]


def build_map(PATS, train):
    """→ номера выбранных запросов «связка + значение»: наименьший набор, дающий все ключи с частотой учебных сидов."""
    items = []
    for i, d in enumerate(PATS):
        cost, s = 0, set()
        for sd in train:
            x = d.get(sd)
            if x:
                cost += x[0]
                s |= x[1]
        if s:
            items.append((cost, s, i))
    done, chosen = set(), []
    heap = [(-len(s) / c, j) for j, (c, s, _i) in enumerate(items)]
    heapq.heapify(heap)
    while heap:
        _, j = heapq.heappop(heap)
        c, s, i = items[j]
        gain = len(s - done)
        if not gain:
            continue
        v = -gain / c
        if heap and v > heap[0][0]:
            heapq.heappush(heap, (v, j))
            continue
        done |= s
        chosen.append(i)
    return chosen, [it[2] for it in items], len(done)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    load = lambda nm: json.load(open(os.path.join(ROOT, 'ops', nm), encoding='utf-8'))
    table, job, t0 = load('chain_en_seeds.json')['seeds'], load('virtual_map_en_job.json'), time.time()
    STRUCTS, seeds, n_test, limit = set(job['structs']), list(job['seeds']), int(job.get('test') or 3), float(job.get('time_limit') or 1500)
    dirs = {p: run_dirs(p) for p in RUNS_ENV}
    print(f"{VIRTUAL_MAP_EN_BUILD}; структур набора {len(STRUCTS)}; сидов {len(seeds)}; проверочных в разбиении {n_test}", flush=True)
    PID, PATS, bad = {}, [], 0                                   # запрос «связка + значение» → номер; номер → {номер сида: (разных запросов, ключи с частотой)}
    FULL = []                                                    # по сиду: [запросов набора, ключей с частотой у набора, ключей с частотой у сида всего]
    for h, seed in enumerate(seeds):
        slug = slug_of(seed)
        kp, kd, _n, tag = clean_keys(a.out_base, seed)
        ids = {}
        for k in kp:
            ids.setdefault(canon(k), len(ids))
        exp = (job.get('expect') or {}).get(seed)
        same = exp is None or [len(kp), len(ids), len(kd)] == list(exp)
        want = set(job['freq'].get(seed) or ())
        fset = {i for c, i in ids.items() if hh(seed, c) in want}
        if not same or len(fset) != len(want):
            bad += 1
            print(f"== {slug} ({tag}): {'набор НЕ СОВПАЛ с отданным файлом; ' if not same else ''}ключей с частотой найдено {len(fset)} из {len(want)} — расчёт не пойдёт", flush=True)
            continue
        runs = []
        for r in table[seed]:
            p, _, name = r.partition('=')
            f = os.path.join(dirs[p][name], 'trace.jsonl.gz') if name in dirs[p] else ''
            if os.path.isfile(f):
                runs.append((p, f))
        R, _nreq = read(runs, dict(ids))
        V = {}
        for r, (_c, s) in R.items():
            st = coarse(r)
            if st not in STRUCTS:
                continue
            f = r.split('\t')
            x = V.setdefault((st, f[3] + '\x1f' + f[5]), [0, set()])
            x[0] += 1
            if s:
                x[1] |= (s & fset)
        del R
        allk = set()
        for key, (n, s) in V.items():
            i = PID.get(key)
            if i is None:
                i = PID[key] = len(PATS)
                PATS.append({})
            g = frozenset((h << 20) | k for k in s)
            PATS[i][h] = (n, g)
            allk |= g
        FULL.append([sum(n for n, _s in V.values()), len(allk), len(fset)])
        print(f"== {slug} ({tag}): ключей с частотой {len(fset)}, у набора {len(allk)}; запросов набора {FULL[-1][0]}; запросов «связка + значение» всего {len(PATS)}; "
              f"{time.time() - t0:.0f} с; память {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024} МБ", flush=True)
    if bad:
        return 0
    H = list(range(len(seeds)))
    splits = list(itertools.combinations(H, n_test))
    order = sorted(range(len(splits)), key=lambda i: hashlib.sha256(f'vm|{splits[i]}'.encode('utf-8')).hexdigest())   # порядок не зависит от состава: если времени не хватит, посчитанная часть — случайная
    rows, t1 = [], time.time()
    agg = collections.defaultdict(lambda: [0, 0, 0, 0, 0, 0, 0])          # проверочный сид → разбиений; запросов карты; ключей карты; запросов «все полезные»; ключей «все полезные»; запросов в карте на учебных (сумма); запросов «связка + значение» в карте
    for si in order:
        if time.time() - t1 > limit:
            break
        test = splits[si]
        train = [h for h in H if h not in test]
        chosen, prod, covered = build_map(PATS, train)
        need = sum(FULL[h][1] for h in train)
        assert covered == need, (covered, need)
        train_req = sum(PATS[i][h][0] for i in chosen for h in train if h in PATS[i])
        row = {'test': list(test), 'map': len(chosen), 'train_req': train_req, 'train_full': sum(FULL[h][0] for h in train), 'prod': len(prod), 't': {}}
        for h in test:
            rq = kk = 0; ks = set()
            for i in chosen:
                x = PATS[i].get(h)
                if x:
                    rq += x[0]; ks |= x[1]
            pr = 0; ps = set()
            for i in prod:
                x = PATS[i].get(h)
                if x:
                    pr += x[0]; ps |= x[1]
            row['t'][h] = [rq, len(ks), pr, len(ps)]
            g = agg[h]
            g[0] += 1; g[1] += rq; g[2] += len(ks); g[3] += pr; g[4] += len(ps); g[5] += train_req; g[6] += len(chosen)
        rows.append(row)
    print(f"разбиений посчитано {len(rows)} из {len(splits)}; {time.time() - t1:.0f} с", flush=True)
    if not rows:
        return 0
    T = collections.Counter()
    for row in rows:
        for h, (rq, kk, pr, pk) in row['t'].items():
            T['запросов карты'] += rq; T['ключей карты'] += kk; T['запросов «все полезные»'] += pr; T['ключей «все полезные»'] += pk
            T['запросов набора'] += FULL[h][0]; T['ключей набора'] += FULL[h][1]
        T['запросов карты на учебных'] += row['train_req']; T['запросов набора на учебных'] += row['train_full']; T['размер карты'] += row['map']
    n = len(rows)
    sh = sorted(sum(v[1] for v in row['t'].values()) / max(1, sum(FULL[h][1] for h in row['test'])) for row in rows)
    print(f"УЧЕБНЫЕ 10 сидов: карта — в среднем {T['размер карты'] / n:.0f} запросов «связка + значение», на 10 сидах это {T['запросов карты на учебных'] / n:.0f} запросов "
          f"из {T['запросов набора на учебных'] / n:.0f} у набора ({T['запросов карты на учебных'] / T['запросов набора на учебных']:.2%}); все ключи с частотой учебных сидов найдены", flush=True)
    print(f"ПРОВЕРОЧНЫЕ 3 сида (сумма по разбиениям): карта — запросов {T['запросов карты'] / T['запросов набора']:.2%} от набора, ключей с частотой {T['ключей карты'] / T['ключей набора']:.1%}; "
          f"по разбиениям доля ключей от {sh[0]:.1%} до {sh[-1]:.1%}, середина {sh[len(sh) // 2]:.1%}", flush=True)
    print(f"   для сравнения «все значения, давшие ключ с частотой на учебных»: запросов {T['запросов «все полезные»'] / T['запросов набора']:.1%}, ключей {T['ключей «все полезные»'] / T['ключей набора']:.1%}", flush=True)
    per = {}
    for h in H:
        g = agg[h]
        if not g[0]:
            continue
        per[seeds[h]] = {'разбиений': g[0], 'запросов набора': FULL[h][0], 'ключей с частотой у набора': FULL[h][1], 'ключей с частотой у сида': FULL[h][2],
                         'карта: запросов (среднее)': g[1] / g[0], 'карта: ключей (среднее)': g[2] / g[0], 'все полезные: запросов (среднее)': g[3] / g[0], 'все полезные: ключей (среднее)': g[4] / g[0]}
        print(f"   новый сид {slug_of(seeds[h])[:34]:34} набор: {FULL[h][0]:6} запросов, {FULL[h][1]:5} ключей | карта: {g[1] / g[0]:7.0f} запросов ({g[1] / g[0] / FULL[h][0]:5.1%}), "
              f"{g[2] / g[0]:7.1f} ключей ({g[2] / g[0] / max(1, FULL[h][1]):5.1%}) | все полезные: {g[3] / g[0] / FULL[h][0]:5.1%} запросов, {g[4] / g[0] / max(1, FULL[h][1]):5.1%} ключей", flush=True)
    export('virtual-map', {'build': VIRTUAL_MAP_EN_BUILD, 'seeds': seeds, 'full': FULL, 'splits': rows, 'per_seed': per, 'total': dict(T), 'patterns': len(PATS)})
    print(f"ИТОГ: {time.time() - t0:.0f} с; память {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024} МБ", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
