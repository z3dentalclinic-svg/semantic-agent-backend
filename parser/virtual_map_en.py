"""
Virtual Map EN v0.2 — «виртуальная карта» из наименьшего числа запросов (Andrew 29.12.2026, 01:15: «нужно взять 10 сидов, установить на них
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
v0.2 (Andrew 29.12.2026, 01:31: «да» — карта с запасом): кроме наименьшей карты строятся карты с запасом — каждый ключ с частотой учебных сидов
должен приходить не менее чем от N разных запросов карты (N — поле margins задания; если ключ дают меньше N запросов, берутся все).
Карты вложены: карта с запасом 2 — это наименьшая карта плюс добавка, и так далее. Запас 1 — прежняя наименьшая карта (build_map оставлена для сверки).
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
VIRTUAL_MAP_EN_BUILD = 'virtual_map_en_0.2'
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


def build_maps(PATS, train, margins):
    """v0.2 → ({запас: сколько первых запросов из chosen входит в карту}, chosen, все запросы с ключами на учебных). Карты вложены: запасы идут по возрастанию."""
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
    cnt = collections.defaultdict(int)                            # ключ → сколько выбранных запросов его дают
    used, chosen, upto = [False] * len(items), [], {}
    for k in sorted(margins):
        heap = []
        for j, (c, s, _i) in enumerate(items):
            if not used[j]:
                ga = sum(1 for g in s if cnt[g] < k)
                if ga:
                    heap.append((-ga / c, j))
        heapq.heapify(heap)
        while heap:
            _, j = heapq.heappop(heap)
            c, s, i = items[j]
            ga = sum(1 for g in s if cnt[g] < k)
            if not ga:
                continue
            v = -ga / c
            if heap and v > heap[0][0]:
                heapq.heappush(heap, (v, j))
                continue
            used[j] = True
            chosen.append(i)
            for g in s:
                cnt[g] += 1
        upto[k] = len(chosen)
    return upto, chosen, [it[2] for it in items], len(cnt)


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
    MARG = sorted(int(x) for x in (job.get('margins') or [1]))
    rows, t1 = [], time.time()
    for si in order:
        if time.time() - t1 > limit:
            break
        test = splits[si]
        train = [h for h in H if h not in test]
        upto, chosen, prod, covered = build_maps(PATS, train, MARG)
        need = sum(FULL[h][1] for h in train)
        assert covered == need, (covered, need)
        row = {'test': list(test), 'train_full': sum(FULL[h][0] for h in train), 'prod': len(prod), 'k': {}, 'tp': {}}
        acc = {h: [0, set()] for h in test}
        train_req, pos = 0, 0
        for k in MARG:
            for i in chosen[pos:upto[k]]:
                d = PATS[i]
                for h in train:
                    x = d.get(h)
                    if x:
                        train_req += x[0]
                for h in test:
                    x = d.get(h)
                    if x:
                        acc[h][0] += x[0]; acc[h][1] |= x[1]
            pos = upto[k]
            row['k'][k] = {'map': upto[k], 'train_req': train_req, 't': {h: [acc[h][0], len(acc[h][1])] for h in test}}
        for h in test:
            pr = 0; ps = set()
            for i in prod:
                x = PATS[i].get(h)
                if x:
                    pr += x[0]; ps |= x[1]
            row['tp'][h] = [pr, len(ps)]
        rows.append(row)
    print(f"разбиений посчитано {len(rows)} из {len(splits)}; запасы {MARG}; {time.time() - t1:.0f} с", flush=True)
    if not rows:
        return 0
    n = len(rows)
    fullq = sum(FULL[h][0] for row in rows for h in row['test']); fullk = sum(FULL[h][1] for row in rows for h in row['test'])
    SUM, PER = {}, {}
    for k in MARG:
        rq = sum(v[0] for row in rows for v in row['k'][k]['t'].values()); kk = sum(v[1] for row in rows for v in row['k'][k]['t'].values())
        sh = sorted(sum(v[1] for v in row['k'][k]['t'].values()) / max(1, sum(FULL[h][1] for h in row['test'])) for row in rows)
        per = {}
        for h in H:
            xs = [row['k'][k]['t'][h] for row in rows if h in row['k'][k]['t']]
            if xs:
                per[seeds[h]] = [len(xs), sum(x[0] for x in xs) / len(xs), sum(x[1] for x in xs) / len(xs), FULL[h][0], FULL[h][1]]
        mean_seed = sum(v[2] / max(1, v[4]) for v in per.values()) / max(1, len(per))
        SUM[k] = {'образцов в карте (среднее)': sum(row['k'][k]['map'] for row in rows) / n, 'учебные: запросов на сид': sum(row['k'][k]['train_req'] for row in rows) / n / len(train),
                  'новый сид: запросов на сид': rq / n / n_test, 'новый сид: доля запросов набора': rq / fullq, 'новый сид: доля ключей (сумма)': kk / fullk,
                  'новый сид: доля ключей (среднее по сидам)': mean_seed, 'по разбиениям: мин': sh[0], 'середина': sh[len(sh) // 2], 'макс': sh[-1]}
        PER[k] = per
        x = SUM[k]
        print(f"ЗАПАС {k:2}: образцов {x['образцов в карте (среднее)']:7.0f}; учебные {x['учебные: запросов на сид']:6.0f} запросов на сид; НОВЫЙ СИД: {x['новый сид: запросов на сид']:6.0f} запросов на сид "
              f"({x['новый сид: доля запросов набора']:5.1%} набора), ключей с частотой {x['новый сид: доля ключей (среднее по сидам)']:5.1%} в среднем по сидам, {x['новый сид: доля ключей (сумма)']:5.1%} в сумме; "
              f"по разбиениям {x['по разбиениям: мин']:.1%} – {x['середина']:.1%} – {x['макс']:.1%}", flush=True)
    pq = sum(v[0] for row in rows for v in row['tp'].values()); pk = sum(v[1] for row in rows for v in row['tp'].values())
    print(f"для сравнения «все значения, давшие ключ с частотой на учебных»: запросов {pq / fullq:.1%} набора, ключей {pk / fullk:.1%} в сумме; весь набор: {fullq / n / n_test:.0f} запросов на сид", flush=True)
    for h in H:
        nm = seeds[h]
        if nm in PER[MARG[0]]:
            print(f"   новый сид {slug_of(nm)[:30]:30} набор {FULL[h][0]:6} / {FULL[h][1]:5} | " + ' | '.join(f"з{k}: {PER[k][nm][1]:6.0f} зап., {PER[k][nm][2] / max(1, PER[k][nm][4]):4.0%}" for k in MARG), flush=True)
    export('virtual-map', {'build': VIRTUAL_MAP_EN_BUILD, 'seeds': seeds, 'full': FULL, 'margins': MARG, 'summary': SUM, 'per_seed': PER, 'splits': len(rows), 'patterns': len(PATS),
                           'prod': {'запросов': pq / fullq, 'ключей': pk / fullk}})
    print(f"ИТОГ: {time.time() - t0:.0f} с; память {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024} МБ", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
