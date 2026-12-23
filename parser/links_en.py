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
import re
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from parser.merge_en import canon                                                         # noqa: E402
from parser.raw_count_en import RUNS_ENV, run_dirs, slug_of                               # noqa: E402

LINKS_EN_BUILD = 'links_en_0.7'     # 0.2: режим "raw" — какие ключи планировщика парсер нашёл (сырьё до чистки); 0.3: "struct" — сводка по структурам; 0.4: структуры без номера слова, цифры и места внутри сида (их сотни тысяч на сид); 0.5: "marks" — наборы с порогом на каждом сиде; 0.6: "check" — проверка набора на незнакомом сиде; 0.7: "values" — счёт по связкам с буквой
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


# ── 0.3: сводка по структурам (связка без значения перебора): связок по значениям — миллионы, в память они не помещаются
def _bits(ids) -> int:
    if not ids:
        return 0
    a = bytearray(max(ids) // 8 + 1)
    for i in ids:
        a[i >> 3] |= 1 << (i & 7)
    return int.from_bytes(a, 'little')


def _count(x: int) -> int:
    return bin(x).count('1')


_WORD = re.compile(r'_(?:w|b|p|g|c)\d+(?=$|_|:)')


def coarse(r: str) -> str:
    """имя структуры без того, что зависит от сида или само перебирается: номер слова в поломке, цифра, место курсора внутри сида"""
    p, agent, t, st, cp = r.split('\t')[:5]
    if p == 'missed' and st.count(':') >= 2:                  # sfx:sp_mid_w1:cp1 → sfx:sp_mid:cp1
        side, tag, b = st.split(':', 2)
        st = f'{side}:{_WORD.sub("", tag)}:{b}'
    elif t.startswith(('IBRK', 'M_', 'PM_', 'IM_')) and ':' in st:
        tag, b = st.split(':', 1)
        st = f'{_WORD.sub("", tag)}:{b}'
    elif t in ('SD', 'SDL', 'PSD', 'PSDL', 'ISD', 'ISDL') and ':' in st:
        st = '#:' + st.split(':', 1)[1]
    if t.endswith('_num') or t in ('MS_num', 'MP_num'):
        st = re.sub(r'\d+', '#', st)
    st = re.sub(r'seed\+\d+', 'seed+#', st)
    return '\t'.join((p, agent, t, st, re.sub(r'seed\+\d+', 'seed+#', cp)))


def struct_seed(base, seed):
    """out/links/<сид>.json.gz (связки по значениям) → out/links/<сид>.struct.json.gz: структура → [запросов, из них с годными, годные «только у парсера», годные «есть у Google»]"""
    src, dst = (os.path.join(base, 'links', slug_of(seed) + x) for x in ('.json.gz', '.struct4.json.gz'))
    if os.path.isfile(dst) and os.path.getmtime(dst) > os.path.getmtime(src):
        return json.load(gzip.open(dst, 'rt', encoding='utf-8'))
    d = json.load(gzip.open(src, 'rt', encoding='utf-8'))['links']
    S = {}
    while d:
        r, (c, own, goo) = d.popitem()
        x = S.setdefault(coarse(r), [0, 0, set(), set()])
        x[0] += c
        x[1] += 1 if own or goo else 0
        x[2].update(own)
        x[3].update(goo)
    out = {k: [a, b, '%x' % _bits(o), '%x' % _bits(g)] for k, (a, b, o, g) in S.items()}
    with gzip.open(dst, 'wt', encoding='utf-8', compresslevel=5) as g:
        json.dump(out, g, ensure_ascii=False)
    return out


def greedy(items, goal=None):
    """items: [(цена, биты)] → порядок выбора: каждый раз берётся структура, у которой больше всего новых ключей на один запрос"""
    done, order = 0, []
    heap = [(-_count(b) / c, i) for i, (c, b) in enumerate(items) if b]
    heapq.heapify(heap)
    while heap:
        _, i = heapq.heappop(heap)
        gain = _count(items[i][1] & ~done)
        if not gain:
            continue
        v = -gain / items[i][0]
        if heap and v > heap[0][0]:
            heapq.heappush(heap, (v, i))
            continue
        done |= items[i][1]
        order.append((i, gain))
    return order


def struct_total(base, seeds, limit_s):
    t0, D = time.time(), []
    for seed in seeds:
        D.append(struct_seed(base, seed))
        print(f'{slug_of(seed)}: структур {len(D[-1])}, запросов {sum(x[0] for x in D[-1].values())}; {time.time() - t0:.0f} с', flush=True)
        if time.time() - t0 > limit_s:
            print('время вышло'); return None
    names = sorted(set().union(*D))
    own = [[int(d[n][2], 16) if n in d else 0 for d in D] for n in names]
    goo = [[int(d[n][3], 16) if n in d else 0 for d in D] for n in names]
    req = [sum(d[n][0] for d in D if n in d) for n in names]
    prod = [sum(d[n][1] for d in D if n in d) for n in names]
    size = [max([1] + [max(own[i][s].bit_length(), goo[i][s].bit_length()) for i in range(len(names))]) for s in range(len(seeds))]
    off = [sum(size[:s]) for s in range(len(seeds))]
    join = lambda b: sum(x << off[s] for s, x in enumerate(b) if x)
    O, G = [join(b) for b in own], [join(b) for b in goo]
    allo, allg = 0, 0
    for a, b in zip(O, G):
        allo |= a; allg |= b
    print(f'структур всего {len(names)}, запросов {sum(req)}; годных только у парсера {_count(allo)}, есть у Google {_count(allg)}; {time.time() - t0:.0f} с', flush=True)
    uo = _once(O)                                             # ключи «только у парсера», которые нашла ровно одна структура
    mask = [((1 << size[s]) - 1) << off[s] for s in range(len(seeds))]
    tot = [_count(allo & m) for m in mask]

    def curve(items, tag):
        order, done, cost, rows = greedy(items), 0, 0, []
        goal = 0
        for _i, b in items:
            goal |= b
        n = _count(goal)
        need = [_count(goal & m) for m in mask]
        marks, k = [50, 60, 70, 80, 90, 95, 98, 99, 100], 0
        for q, (i, gain) in enumerate(order, 1):
            done |= items[i][1]; cost += items[i][0]
            pct = 100.0 * _count(done) / max(1, n)
            while k < len(marks) and pct >= marks[k] - 1e-9:
                low = min((100.0 * _count(done & m) / w, s) for s, (m, w) in enumerate(zip(mask, need)) if w)
                rows.append([marks[k], q, cost, round(low[0], 1), low[1]]); k += 1
        print(tag + ': ' + '; '.join(f'{a}% — структур {b}, запросов {c}, худший сид {d}%' for a, b, c, d, _ in rows), flush=True)
        return order, rows
    order, c1 = curve(list(zip(req, O)), 'все годные, которых нет у Google')
    _o, c2 = curve(list(zip(req, [a | b for a, b in zip(O, G)])), 'все годные')
    place = {i: (q, gain) for q, (i, gain) in enumerate(order, 1)}
    rows = []
    for i, n in enumerate(names):
        rows.append([n, req[i], prod[i], _count(O[i]), _count(G[i]), _count(O[i] & uo), place.get(i, (0, 0))[0], place.get(i, (0, 0))[1], sum(1 for x in own[i] if x), sum(1 for d in D if n in d)])
    groups = {}
    for lvl, pos in (('парсер', (0,)), ('агент', (1,)), ('парсер и агент', (0, 1))):
        B, R = {}, collections.Counter()
        for i, n in enumerate(names):
            k = ' / '.join(n.split('\t')[p] for p in pos)
            B[k] = B.get(k, 0) | O[i]; R[k] += req[i]
        u = _once(list(B.values()))
        groups[lvl] = [[k, R[k], _count(B[k]), _count(B[k] & u)] for k in sorted(B, key=lambda k: -_count(B[k]))]
        print(lvl + ': ' + '; '.join(f'{k}: запросов {a}, годных {b}, только здесь {c}' for k, a, b, c in groups[lvl]), flush=True)
    return {'rows': rows, 'curve_own': c1, 'curve_all': c2, 'groups': groups, 'seeds': seeds, 'per_seed': tot}


def struct_map(base, seeds, marks, limit_s):
    """Наборы структур, при которых каждый сид (а не среднее) сохраняет не меньше порога годных ключей, которых у Google нет: сиды весят одинаково"""
    t0, D = time.time(), [struct_seed(base, seed) for seed in seeds]
    names = sorted(set().union(*D))
    own = [[int(d[n][2], 16) if n in d else 0 for d in D] for n in names]
    req = [sum(d[n][0] for d in D if n in d) for n in names]
    alls = [0] * len(seeds)
    for x in own:
        for s, b in enumerate(x):
            alls[s] |= b
    N = [_count(b) for b in alls]
    everything = sum(req)
    print(f'структур {len(names)}, запросов {everything}, на сид {everything // len(seeds)}; годных по сидам {N}; {time.time() - t0:.0f} с', flush=True)
    base_n = [[_count(b) for b in x] for x in own]
    out = {}
    for T in marks:
        if time.time() - t0 > limit_s:
            print('время вышло'); break
        need = [-(-n * T // 100) for n in N]
        done, have, chosen = [0] * len(seeds), [0] * len(seeds), []
        heap = [(-sum(c / n for c, n in zip(base_n[i], N) if n) / req[i], i) for i in range(len(names)) if any(base_n[i])]
        heapq.heapify(heap)
        while heap and any(h < w for h, w in zip(have, need)):
            _, i = heapq.heappop(heap)
            v = 0.0
            for s, b in enumerate(own[i]):
                if b and have[s] < need[s]:
                    v += _count(b & ~done[s]) / N[s]
            if not v:
                continue
            v = -v / req[i]
            if heap and v > heap[0][0]:
                heapq.heappush(heap, (v, i))
                continue
            chosen.append(i)
            for s, b in enumerate(own[i]):
                if b:
                    done[s] |= b
                    have[s] = _count(done[s])
        # лишние: структура, без которой порог держится на каждом сиде; сначала самые дорогие
        for i in sorted(chosen, key=lambda i: -req[i]):
            rest = [j for j in chosen if j != i]
            ok = True
            for s in range(len(seeds)):
                if own[i][s]:
                    b = 0
                    for j in rest:
                        b |= own[j][s]
                    if _count(b) < need[s]:
                        ok = False
                        break
            if ok:
                chosen = rest
        cov = []
        for s in range(len(seeds)):
            b = 0
            for j in chosen:
                b |= own[j][s]
            cov.append(round(100.0 * _count(b) / max(1, N[s]), 1))
        cost = sum(req[i] for i in chosen)
        by = {}
        for lvl, pos in (('парсер', 0), ('агент', 1)):
            c = collections.Counter()
            for i in chosen:
                c[names[i].split('\t')[pos]] += req[i]
            by[lvl] = dict(c.most_common())
        per = [sum(D[s][names[i]][0] for i in chosen if names[i] in D[s]) for s in range(len(seeds))]
        out[T] = {'structures': [names[i] for i in chosen], 'requests': cost, 'per_seed': per, 'coverage': cov, 'by': by}
        print(f'не меньше {T}% на каждом сиде: структур {len(chosen)}, запросов {cost} ({100.0 * cost / everything:.2f}%), на сид в среднем {cost // len(seeds)}, от {min(per)} до {max(per)}; покрытие {min(cov)}–{max(cov)}%; {by}; {time.time() - t0:.0f} с', flush=True)
    return {'maps': out, 'seeds': seeds, 'valid': N, 'everything': everything}


def pick(own, req, base_n, N, use, T, drop=()):
    """жадный набор: порог T% на каждом сиде из use (без удаления лишних)"""
    need = {s: -(-N[s] * T // 100) for s in use}
    done, have, chosen = {s: 0 for s in use}, {s: 0 for s in use}, []
    heap = []
    for i in range(len(own)):
        if i in drop or not req[i]:
            continue
        v = sum(base_n[i][s] / N[s] for s in use if base_n[i][s])
        if v:
            heap.append((-v / req[i], i))
    heapq.heapify(heap)
    while heap and any(have[s] < need[s] for s in use):
        _, i = heapq.heappop(heap)
        v = 0.0
        for s in use:
            if have[s] < need[s] and own[i][s]:
                v += _count(own[i][s] & ~done[s]) / N[s]
        if not v:
            continue
        v = -v / req[i]
        if heap and v > heap[0][0]:
            heapq.heappush(heap, (v, i))
            continue
        chosen.append(i)
        for s in use:
            if own[i][s]:
                done[s] |= own[i][s]
                have[s] = _count(done[s])
    return chosen


def struct_check(base, seeds, T, limit_s):
    """1) сколько ключей держат агенты и парсеры по отдельности и вместе; 2) проверка на незнакомом сиде: набор собран по остальным сидам, а считается на отложенном"""
    t0, D = time.time(), [struct_seed(base, seed) for seed in seeds]
    names = sorted(set().union(*D))
    own = [[int(d[n][2], 16) if n in d else 0 for d in D] for n in names]
    n1 = [[_count(b) for b in x] for x in own]
    S = range(len(seeds))
    alls = [0] * len(seeds)
    for x in own:
        for s, b in enumerate(x):
            alls[s] |= b
    N = [max(1, _count(b)) for b in alls]
    for lvl, pos in (('агент', 1), ('парсер', 0)):
        B, R = {}, collections.Counter()
        for i, n in enumerate(names):
            k = n.split('\t')[pos]
            b = B.setdefault(k, [0] * len(seeds))
            for s in S:
                b[s] |= own[i][s]
            R[k] += sum(d[n][0] for d in D if n in d)
        have, order, left = [0] * len(seeds), [], set(B)
        while left:
            k = max(sorted(left), key=lambda k: sum(_count(have[s] | B[k][s]) / N[s] for s in S))
            left.discard(k)
            have = [have[s] | B[k][s] for s in S]
            c = [100.0 * _count(have[s]) / N[s] for s in S]
            order.append(f"+{k or '—'} ({R[k]} запр.): всего {100.0 * sum(map(_count, have)) / sum(N):.2f}%, худший сид {min(c):.1f}%")
        print(f'{lvl} по очереди: ' + '; '.join(order), flush=True)
    res = []
    for s in S:
        if time.time() - t0 > limit_s:
            print('время вышло'); break
        use = [x for x in S if x != s]
        req = [sum(D[x][n][0] for x in use if n in D[x]) for n in names]
        ch = pick(own, req, n1, N, use, T)
        b = 0
        for i in ch:
            b |= own[i][s]
        cost = sum(D[s][names[i]][0] for i in ch if names[i] in D[s])
        res.append((100.0 * _count(b) / N[s], cost))
        print(f'незнакомый сид {slug_of(seeds[s])}: набор {T}% по остальным 12 сидам — структур {len(ch)}; здесь держит {res[-1][0]:.1f}% ключей за {cost} запросов (сейчас {sum(x[0] for x in D[s].values())}); {time.time() - t0:.0f} с', flush=True)
    if res:
        print(f'в среднем на незнакомом сиде: {sum(a for a, _ in res) / len(res):.1f}% ключей, запросов {sum(b for _, b in res) // len(res)}; худший {min(a for a, _ in res):.1f}%')
    return None


def value_level(base, seeds, limit_s):
    """То же на уровне связки с буквой или цифрой: сколько связок ни на одном сиде не дали годного ключа, сколько дали только то, что есть у Google"""
    import numpy as np
    t0, H, F, C, P = time.time(), [], [], [], []
    bit = {p: i for i, p in enumerate(RUNS_ENV)}
    for seed in seeds:
        if time.time() - t0 > limit_s:
            print('время вышло'); return None
        d = json.load(gzip.open(os.path.join(base, 'links', slug_of(seed) + '.json.gz'), 'rt', encoding='utf-8'))['links']
        n = len(d)
        h, f, c, q = np.empty(n, 'u8'), np.empty(n, 'u1'), np.empty(n, 'u4'), np.empty(n, 'u1')
        i = one = 0
        while d:
            r, (k, own, goo) = d.popitem()
            h[i] = int.from_bytes(hashlib.blake2b(r.encode('utf-8'), digest_size=8).digest(), 'little')
            f[i] = (1 if own else 0) | (2 if goo else 0)
            c[i] = k
            q[i] = bit[r.split('\t', 1)[0]]
            i += 1
        one = int(c[f == 2].sum())
        print(f'{slug_of(seed)}: связок {n}, запросов {int(c.sum())}; без годных {int(c[f == 0].sum())}, только то, что есть у Google {one} ({100.0 * one / int(c.sum()):.2f}%); {time.time() - t0:.0f} с', flush=True)
        H.append(h); F.append(f); C.append(c); P.append(q)
    H, F, C, P = (np.concatenate(x) for x in (H, F, C, P))
    o = np.argsort(H, kind='stable')
    H, F, C, P = H[o], F[o], C[o], P[o]
    st = np.flatnonzero(np.r_[True, H[1:] != H[:-1]])
    fl, co, pa, ns = np.bitwise_or.reduceat(F, st), np.add.reduceat(C.astype('u8'), st), P[st], np.diff(np.r_[st, len(H)])
    allc = int(co.sum())
    for name, m in [('все', np.ones(len(fl), bool))] + [(p, pa == i) for p, i in bit.items()]:
        parts = []
        for k, t in ((0, 'без годных'), (2, 'только то, что есть у Google'), (1, 'есть свои')):
            z = m & ((fl == k) if k != 1 else ((fl & 1) == 1))
            parts.append(f'{t} — связок {int(z.sum())}, запросов {int(co[z].sum())} ({100.0 * int(co[z].sum()) / max(1, int(co[m].sum())):.2f}%)')
        print(f'{name}: разных связок {int(m.sum())}, запросов {int(co[m].sum())}: ' + '; '.join(parts), flush=True)
    for n in (2, 5, 10, 13):                                  # связки, проверенные не на одном сиде
        z = ns >= n
        print(f'проверены на {n}+ сидах: связок {int(z.sum())}, запросов {int(co[z].sum())}; только то, что есть у Google: связок {int((z & (fl == 2)).sum())}, запросов {int(co[z & (fl == 2)].sum())}', flush=True)
    return None


def _once(B) -> int:
    a = b = 0                                                 # a — встретился хотя бы раз, b — хотя бы два раза
    for x in B:
        b |= a & x
        a |= x
    return a & ~b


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
    if job.get('struct'):
        from parser.export_en import WIDTH, seal
        r = value_level(a.out_base, job['seeds'], a.limit) if job.get('values') else struct_check(a.out_base, job['seeds'], job['check'], a.limit) if job.get('check') else struct_map(a.out_base, job['seeds'], job['marks'], a.limit) if job.get('marks') else struct_total(a.out_base, job['seeds'], a.limit)
        if r is None:
            return 0
        data = gzip.compress(json.dumps({'keys': [], 'raw_union': 0, 'records': 0, **r}, ensure_ascii=False).encode('utf-8'), 9)
        z = seal(data, os.path.join(ROOT, 'ops', 'export_pub.pem'))
        print(f"#EK struct {hashlib.sha256(data).hexdigest()} {len(data)} {z['key']}")
        for i in range(0, len(z['data']), WIDTH):
            print(f"#ED struct {z['data'][i:i + WIDTH]}")
        return 0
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
