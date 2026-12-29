"""
Value Cover EN v0.1 — значения перебора внутри связок (Andrew 29.12.2026, 00:50–00:53: «из связки живой ключ выбивается сочетанием не более
20 процентов от прохождения этой связки» — проверить; «да, именно это я и хотел»).
Связка здесь — структура без значения (парсер + агент + блок + структура + курсор); внутри неё запросы отличаются значением перебора
(буква, цифра, слово, сломанный вариант). Считается по наборам структур из задания (ops/value_cover_en_job.json, поле sets):
  1) по каждой структуре: сколько у неё значений, сколько из них вернули чистый ключ, сколько вернули ключ с частотой и сколько значений
     достаточно, чтобы получить все её ключи с частотой;
  2) по набору на сид: сколько запросов достаточно, если знать полезные значения заранее (нижняя граница);
  3) проверка на новом сиде: в структуре оставляются только значения, которые дали ключ с частотой хотя бы на 1 / 2 / 3 ДРУГИХ сидах, —
     сколько запросов уходит и сколько ключей с частотой теряется на сиде, которого отбор не видел;
  4) совпадают ли полезные значения между сидами.
Ключи с частотой названы в задании отпечатками (частота есть только в локальной базе); чистый набор — clean_keys из parser/clean_links_en.py,
его размер сверяется с отданным файлом. Только читает трассы прогонов (как parser/clean_links_en.py). Ничего не парсит, не пишет на сервере
и не меняет. Платных запросов нет. На экран — числа; таблицы — выгрузкой (в ней нет ключей: только имена структур, значения перебора и счёт).
"""
import argparse
import collections
import hashlib
import heapq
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
VALUE_COVER_EN_BUILD = 'value_cover_en_0.1'
hh = lambda s, c: hashlib.sha256(f'vf|{s}|{c}'.encode('utf-8')).hexdigest()[:12]
TH = (1, 2, 3)


def min_cover(items):
    """items: [(цена, множество)] → (сколько запросов достаточно, чтобы получить всё объединение; сколько значений). Жадно, по числу новых ключей на запрос."""
    done, cost, n = set(), 0, 0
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
        cost += items[i][0]; n += 1
    return cost, n


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    load = lambda nm: json.load(open(os.path.join(ROOT, 'ops', nm), encoding='utf-8'))
    table, job, t0 = load('chain_en_seeds.json')['seeds'], load('value_cover_en_job.json'), time.time()
    SETS = {name: set(v) for name, v in job['sets'].items()}
    ALLS = set().union(*SETS.values())
    dirs = {p: run_dirs(p) for p in RUNS_ENV}
    print(f"{VALUE_COVER_EN_BUILD}; наборов {len(SETS)}: {({k: len(v) for k, v in SETS.items()})}; структур всего {len(ALLS)}", flush=True)
    DATA, bad, seeds = {}, 0, list(job['seeds'])
    for seed in seeds:
        slug = slug_of(seed)
        kp, kd, _n, tag = clean_keys(a.out_base, seed)
        ids = {}
        for k in kp:
            ids.setdefault(canon(k), len(ids))
        exp = (job.get('expect') or {}).get(seed)
        same = exp is None or [len(kp), len(ids), len(kd)] == list(exp)
        want = set(job['freq'].get(seed) or ())
        fset = {i for c, i in ids.items() if hh(seed, c) in want}
        okf = len(fset) == len(want)
        if not same or not okf:
            bad += 1
            print(f"== {slug} ({tag}): {'набор НЕ СОВПАЛ с отданным файлом; ' if not same else ''}ключей с частотой найдено {len(fset)} из {len(want)} — сид пропущен", flush=True)
            continue
        runs, miss = [], 0
        for r in table[seed]:
            p, _, name = r.partition('=')
            f = os.path.join(dirs[p][name], 'trace.jsonl.gz') if name in dirs[p] else ''
            if os.path.isfile(f):
                runs.append((p, f))
            else:
                miss += 1
        R, nreq = read(runs, dict(ids))
        V = {}                                                    # структура → значение → [разных запросов, ключи с частотой, вернул ли чистый ключ]
        for r, (_c, s) in R.items():
            st = coarse(r)
            if st not in ALLS:
                continue
            f = r.split('\t')
            x = V.setdefault(st, {}).setdefault(f[3] + '\x1f' + f[5], [0, set(), False])
            x[0] += 1
            if s:
                x[2] = True
                x[1] |= (s & fset)
        del R
        DATA[seed] = V
        nv = sum(x[0] for v in V.values() for x in v.values())
        print(f"== {slug} ({tag}): чистых ключей {len(ids)}, с частотой {len(fset)}; трасс {len(runs)} (нет {miss}); структур наборов на сиде {len(V)}, запросов в них {nv}; "
              f"{time.time() - t0:.0f} с; память {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024} МБ", flush=True)
    if bad:
        print(f"сидов с расхождением {bad} — расчёт не выполнен", flush=True)
        return 0
    # где значение полезно (дало ключ с частотой): структура → значение → множество сидов
    PROD = collections.defaultdict(lambda: collections.defaultdict(set))
    SENT = collections.defaultdict(lambda: collections.defaultdict(set))
    for seed, V in DATA.items():
        for st, vals in V.items():
            for val, x in vals.items():
                SENT[st][val].add(seed)
                if x[1]:
                    PROD[st][val].add(seed)
    # 1) и 4) по структурам
    S_OUT = {}
    for st in sorted(ALLS):
        row = [0] * 12            # сидов; значений всего (разных по сидам); полезных на 1+/2+/3+ сидах; полезных на всех сидах, где структура шла; сумма по сидам: запросов, вернули чистый, вернули с частотой, достаточно запросов, достаточно значений, ключей с частотой
        ss = [s for s in seeds if st in DATA[s]]
        row[0] = len(ss)
        if not ss:
            S_OUT[st] = row
            continue
        row[1] = len(SENT[st])
        cnt = collections.Counter(len(v) for v in PROD[st].values())
        row[2] = sum(c for k, c in cnt.items() if k >= 1); row[3] = sum(c for k, c in cnt.items() if k >= 2); row[4] = sum(c for k, c in cnt.items() if k >= 3)
        row[5] = sum(1 for val, sd in PROD[st].items() if len(sd) == len(SENT[st][val]) == len(ss))
        for s in ss:
            vals = DATA[s][st]
            row[6] += sum(x[0] for x in vals.values()); row[7] += sum(x[0] for x in vals.values() if x[2]); row[8] += sum(x[0] for x in vals.values() if x[1])
            c, n = min_cover([(x[0], x[1]) for x in vals.values()])
            row[9] += c; row[10] += n
            row[11] += len(set().union(*[x[1] for x in vals.values()]) if vals else set())
        S_OUT[st] = row
    # 2) и 3) по наборам и сидам
    SET_OUT = {}
    for name, structs in SETS.items():
        per = {}
        tot = collections.Counter()
        for seed in seeds:
            V = DATA[seed]
            items, full_req, full_keys, any_req, prod_req = [], 0, set(), 0, 0
            lo = {t: [0, set()] for t in TH}
            for st in structs:
                vals = V.get(st)
                if not vals:
                    continue
                for val, x in vals.items():
                    full_req += x[0]; full_keys |= x[1]
                    any_req += x[0] if x[2] else 0
                    if x[1]:
                        prod_req += x[0]
                        items.append((x[0], x[1]))
                    others = len(PROD[st][val] - {seed}) if val in PROD[st] else 0
                    for t in TH:
                        if others >= t:
                            lo[t][0] += x[0]; lo[t][1] |= x[1]
            need_req, need_n = min_cover(items)
            row = {'запросов набора': full_req, 'ключей с частотой': len(full_keys), 'запросов, вернувших чистый ключ': any_req, 'запросов, вернувших ключ с частотой': prod_req,
                   'достаточно запросов': need_req}
            for t in TH:
                row[f'новый сид, значение полезно на {t}+ других сидах: запросов'] = lo[t][0]
                row[f'новый сид, значение полезно на {t}+ других сидах: ключей с частотой'] = len(lo[t][1])
            per[seed] = row
            for k, v in row.items():
                tot[k] += v
        SET_OUT[name] = {'per_seed': per, 'total': dict(tot)}
        T = tot
        print(f"НАБОР {name}: запросов {T['запросов набора']}, ключей с частотой {T['ключей с частотой']}; вернули чистый ключ {T['запросов, вернувших чистый ключ']} "
              f"({T['запросов, вернувших чистый ключ'] / max(1, T['запросов набора']):.1%}); вернули ключ с частотой {T['запросов, вернувших ключ с частотой']} "
              f"({T['запросов, вернувших ключ с частотой'] / max(1, T['запросов набора']):.1%}); достаточно {T['достаточно запросов']} ({T['достаточно запросов'] / max(1, T['запросов набора']):.1%})", flush=True)
        for t in TH:
            rq, kk = T[f'новый сид, значение полезно на {t}+ других сидах: запросов'], T[f'новый сид, значение полезно на {t}+ других сидах: ключей с частотой']
            print(f"   новый сид, оставить значения, полезные на {t}+ других сидах: запросов {rq} ({rq / max(1, T['запросов набора']):.1%}), ключей с частотой {kk} из {T['ключей с частотой']} "
                  f"({kk / max(1, T['ключей с частотой']):.1%})", flush=True)
    # примеры: какие значения полезны на каком сиде (значения — буквы, цифры, имена вариантов; ключей в них нет)
    EX = {}
    for st in job.get('examples') or ():
        if st in ALLS:
            EX[st] = {s: sorted(val.split('\x1f', 1)[1] for val, x in DATA[s][st].items() if x[1]) for s in seeds if st in DATA[s]}
            EX[st]['#всего значений'] = {s: len(DATA[s][st]) for s in seeds if st in DATA[s]}
    export('value-cover', {'build': VALUE_COVER_EN_BUILD, 'seeds': seeds, 'sets': SET_OUT, 'structs': S_OUT, 'examples': EX})
    print(f"ИТОГ: сидов {len(seeds)}, структур {len(S_OUT)}; {time.time() - t0:.0f} с; память {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024} МБ", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
