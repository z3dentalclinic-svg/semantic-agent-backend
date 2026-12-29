"""
Pair Skip EN v0.1 — строгий пропуск пар знаков на английских трассах (Andrew 29.12.2026, 03:37: «да»).
Правило уже работает в суффиксном парсере для пар букв X_BG («вторая буква только там, где первая вернула полный лимит клиента»);
здесь оно проигрывается на всех связках набора, где значение перебора — два знака, набранные подряд перед курсором
(пары букв в префиксе PBG и инфиксе IBG, двузначные числа и т. п.).
  Родитель пары — тот же запрос того же агента без последнего набранного знака, курсор на знак левее («ab| seed» → «a| seed»).
  PAIR(T)     пара шлётся, только если родитель вернул не меньше T подсказок. Если родителя нет в наборе, он шлётся как проба
              и стоит один запрос (ключи пробы в счёт не идут). Нет родителя в трассах — пара шлётся как раньше.
  GATE(N)     пропуск буквы по пробе, как в parser/skip_sim_en.py (для сравнения и в сочетании).
  «без пар букв совсем» — блоки IBG, PBG, X_BG убраны из набора целиком.
Набор связок и ключи с частотой — из ops/skip_sim_en_job.json (набор на 95% ключей с частотой, подобранный без самого сида; агенты
chrome, firefox, safari). Считается: сколько запросов ушло бы и сколько ключей с частотой (и всех чистых) нашлось бы.
Только читает трассы прогонов. Ничего не парсит, не пишет на сервере и не меняет. Платных запросов нет.
На экран — числа; таблицы — выгрузкой (ключей в ней нет).
"""
import argparse
import collections
import gzip
import json
import os
import resource
import time

from parser.clean_links_en import clean_keys
from parser.links_en import coarse
from parser.merge_en import canon
from parser.planner_deep_en import export                                                 # выгрузка ключом опытов
from parser.raw_count_en import RUNS_ENV, run_dirs, slug_of
from parser.skip_sim_en import AGENTS, hh, seed_runs, side_of

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# PAIR_SKIP_EN_BUILD = 'pair_skip_en_0.1'
PAIR_SKIP_EN_BUILD = 'pair_skip_en_0.2'   # v0.2: пороги до полного списка агента (у chrome полный список — 15 подсказок, у firefox и safari — 10), сочетания с GATE+
BG = ('IBG', 'PBG', 'X_BG')                                                               # блоки пар букв
# THR = (10, 8, 5, 3, 1)
THR = (15, 12, 10, 8, 5, 3, 1)
FULL = {'chrome': 15, 'firefox': 10, 'safari': 10}                                        # полный список подсказок по агентам (по распределению ответов в трассах, запуск 52443242137)


def cpn(q, cp):
    """Курсор запроса одним числом: -1 — не отправлялся, иначе позиция (None — конец строки)."""
    if cp is None:
        return len(q)
    try:
        return int(cp)
    except (TypeError, ValueError):
        return len(q)


def parent_of(q, cp, v):
    """→ (запрос родителя, его курсор) или None, если два знака значения не стоят подряд перед курсором."""
    c = cpn(q, cp)
    nocp = c == -1
    if nocp:
        c = len(q)
    if len(v) != 2 or c < 2 or c > len(q) or q[c - 2:c] != v:
        return None
    return q[:c - 1] + q[c:], (-1 if nocp else c - 1)


def load(runs, structs, ids, fset):
    """Трассы → (связка → значение → запись; гистограмма числа подсказок по агентам)."""
    st_memo, kw_memo = {}, {}
    D, P = {}, {}
    H = {a: collections.Counter() for a in AGENTS}
    for p, f in runs:
        with gzip.open(f, 'rt', encoding='utf-8') as g:
            for line in g:
                try:
                    t = json.loads(line)
                except ValueError:
                    continue
                agent = str(t.get('agent') or '')
                if agent not in AGENTS:
                    continue
                res = t.get('results') or ()
                n = len(res)
                v = str(t.get('suffix_val') or '').lower()
                q = str(t.get('query_sent') or '').lower()
                cp = t.get('cp_override')
                ok = str(t.get('status') or '') in ('ok', 'empty')
                if ok:
                    H[agent][min(n, 21)] += 1
                    if len(v) == 1 and q:                                                 # возможный родитель пары
                        k = hash((agent, q, cpn(q, cp)))
                        if n > P.get(k, -1):
                            P[k] = n
                key = (p, agent, str(t.get('suffix_type') or ''), str(t.get('structure') or ''), str(t.get('cp_tag') or ''))
                st = st_memo.get(key)
                if st is None:
                    st = st_memo[key] = coarse('\t'.join(key + ('',)))
                if st not in structs:
                    continue
                vid = key[3] + '\x1f' + str(t.get('suffix_label') or '')
                x = D.setdefault(st, {}).get(vid)
                if x is None:
                    x = D[st][vid] = {'v': v, 'n': 0, 'k': set(), 'c': set(), 'q': hash((agent, q, cpn(q, cp))), 'pk': None, 'pf': None, 'pn': None, 'how': ''}
                    if len(v) == 2 and q:
                        par = parent_of(q, cp, v)
                        if par:
                            x['pk'] = hash((agent, par[0], par[1]))
                            alt = len(par[0]) if par[1] == -1 else (-1 if par[1] == len(par[0]) else None)
                            x['pf'] = hash((agent, par[0], alt)) if alt is not None else None
                x['n'] = max(x['n'], n)
                for kw in res:
                    i = kw_memo.get(kw)
                    if i is None:
                        i = kw_memo[kw] = ids.get(canon(kw), -1)
                    if i >= 0:
                        x['c'].add(i)
                        if i in fset:
                            x['k'].add(i)
    for vals in D.values():                                                               # родитель: сначала с тем же курсором, иначе конец строки ↔ без курсора
        for x in vals.values():
            if x['pk'] is None:
                continue
            pn = P.get(x['pk'])
            if pn is not None:
                x['pn'], x['how'] = pn, 'exact'
            elif x['pf'] is not None and P.get(x['pf']) is not None:
                x['pn'], x['pk'], x['how'] = P[x['pf']], x['pf'], 'fallback'
    return D, H


def simulate(order, D, gate=0, gate_plus=False, pair=0, pair_blocks=None, drop=()):
    """→ (запросов, ключи с частотой, чистые ключи, счётчики). pair — порог родителя (0 — правило выключено); число либо словарь агент → порог."""
    found, clean, req = set(), set(), 0
    probe, sent, probes = {}, set(), set()
    stat = collections.Counter()
    for st in order:
        vals = D.get(st)
        if not vals:
            continue
        f = st.split('\t')
        p, blk, sd = f[0], f[2], side_of(st)
        thr = pair.get(f[1], 0) if isinstance(pair, dict) else pair                       # v0.2: порог родителя может зависеть от агента
        if blk in drop:
            stat['убрано блоком'] += len(vals)
            continue
        for x in sorted(vals.values(), key=lambda x: (len(x['v']), x['v'])):
            v = x['v']
            letter = v[0] if (v and v[0].isalpha() and (len(v) == 1 or gate_plus)) else ''
            if gate and letter:
                pk = (p, sd, letter)
                pr = probe.get(pk)
                if pr is None:
                    if len(v) == 1:
                        probe[pk] = x['n']
                elif pr < gate:
                    stat['пропуск буквы'] += 1
                    continue
            # if pair and x['pn'] is not None and (pair_blocks is None or blk in pair_blocks):
            if thr and x['pn'] is not None and (pair_blocks is None or blk in pair_blocks):
                if x['pk'] not in sent and x['pk'] not in probes:
                    probes.add(x['pk']); req += 1; stat['проб родителя'] += 1       # родителя нет среди отправленных — шлётся как проба
                # if x['pn'] < pair:
                if x['pn'] < thr:
                    stat['пропуск пары'] += 1
                    continue
            if x['q'] not in probes:
                req += 1
            sent.add(x['q'])
            found |= x['k']; clean |= x['c']
    return req, found, clean, stat


RULES = [('без пропусков', {}),
         ('GATE(10)', {'gate': 10}), ('GATE+(10)', {'gate': 10, 'gate_plus': True}),
         ('PAIR(10)', {'pair': 10}), ('PAIR(8)', {'pair': 8}), ('PAIR(5)', {'pair': 5}), ('PAIR(3)', {'pair': 3}), ('PAIR(1)', {'pair': 1}),
         ('PAIR(10) только пары букв', {'pair': 10, 'pair_blocks': BG}), ('PAIR(5) только пары букв', {'pair': 5, 'pair_blocks': BG}),
         ('GATE(10) + PAIR(10)', {'gate': 10, 'pair': 10}), ('GATE(10) + PAIR(8)', {'gate': 10, 'pair': 8}),
         ('GATE(10) + PAIR(5)', {'gate': 10, 'pair': 5}), ('GATE(10) + PAIR(3)', {'gate': 10, 'pair': 3}),
         ('без пар букв совсем', {'drop': BG}), ('без пар букв совсем + GATE(10)', {'drop': BG, 'gate': 10}),
         # v0.2
         ('PAIR(полный список)', {'pair': FULL}), ('PAIR(12)', {'pair': 12}),
         ('PAIR(полный список) только пары букв', {'pair': FULL, 'pair_blocks': BG}),
         ('GATE(10) + PAIR(полный список)', {'gate': 10, 'pair': FULL}), ('GATE(10) + PAIR(12)', {'gate': 10, 'pair': 12}),
         ('GATE+(10) + PAIR(10)', {'gate': 10, 'gate_plus': True, 'pair': 10}), ('GATE+(10) + PAIR(12)', {'gate': 10, 'gate_plus': True, 'pair': 12}),
         ('GATE+(10) + PAIR(полный список)', {'gate': 10, 'gate_plus': True, 'pair': FULL}),
         ('GATE+(5) + PAIR(полный список)', {'gate': 5, 'gate_plus': True, 'pair': FULL})]


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    ld = lambda nm: json.load(open(os.path.join(ROOT, 'ops', nm), encoding='utf-8'))
    table, job, t0 = ld('chain_en_seeds.json')['seeds'], ld('skip_sim_en_job.json'), time.time()
    dirs = {p: run_dirs(p) for p in RUNS_ENV}
    seeds = list(job['seeds'])
    print(f"{PAIR_SKIP_EN_BUILD}; сидов {len(seeds)}; правил {len(RULES)}", flush=True)
    OUT, TOT = {}, collections.defaultdict(lambda: [0, 0, 0])
    BLK = collections.defaultdict(collections.Counter)
    HT = {ag: collections.Counter() for ag in AGENTS}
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
        if not same or len(fset) != len(want):
            print(f"== {slug} ({tag}): набор не совпал с отданным файлом или не найдены ключи с частотой ({len(fset)} из {len(want)}) — расчёт остановлен", flush=True)
            return 0
        order = list(job['folds'][seed])
        D, H = load(seed_runs(seed, table, dirs), set(order), ids, fset)
        for ag in AGENTS:
            HT[ag].update(H[ag])
        blk = collections.defaultdict(collections.Counter)
        for st, vals in D.items():
            b = st.split('\t')[2]
            for x in vals.values():
                c = blk[b]
                c['запросов'] += 1
                if len(x['v']) != 2:
                    continue
                c['пар'] += 1; c['ключей с частотой в парах'] += len(x['k'])
                if x['pk'] is None:
                    c['форма не подходит'] += 1
                elif x['pn'] is None:
                    c['родителя нет в трассах'] += 1
                else:
                    c['родитель найден'] += 1; c['родитель по запасному курсору'] += x['how'] == 'fallback'
                    for T in THR:
                        if x['pn'] < T:
                            c[f'<{T}'] += 1; c[f'k<{T}'] += len(x['k'])
                    if x['pn'] < FULL.get(st.split('\t')[1], 0):                           # v0.2: родитель вернул неполный список своего агента
                        c['<полного'] += 1; c['k<полного'] += len(x['k'])
        for b, c in blk.items():
            BLK[b].update(c)
        res, stats = {}, {}
        for name, kw in RULES:
            rq, fk, ck, stt = simulate(order, D, **kw)
            res[name] = [rq, len(fk), len(ck)]; stats[name] = dict(stt)
            t = TOT[name]; t[0] += rq; t[1] += len(fk); t[2] += len(ck)
        OUT[seed] = {'freq_total': len(fset), 'structs_on_seed': len(D), 'rules': res, 'stats': stats, 'blocks': {b: dict(c) for b, c in blk.items()},
                     'hist': {ag: dict(H[ag]) for ag in AGENTS}}
        # b = res['без пропусков']; r = res['GATE(10) + PAIR(10)']
        b = res['без пропусков']; r = res['GATE+(10) + PAIR(полный список)']
        print(f"== {slug} ({tag}): без пропусков {b[0]} запросов, {b[1]} ключей с частотой; GATE+(10) + PAIR(полный список): {r[0]} запросов ({r[0] / max(1, b[0]):.0%}), "
              f"{r[1]} ключей ({r[1] / max(1, b[1]):.1%}); {time.time() - t0:.0f} с; память {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024} МБ", flush=True)
    b = TOT['без пропусков']
    for name, _kw in RULES:
        t = TOT[name]
        print(f"ПРАВИЛО {name:38}: запросов на сид {t[0] / len(seeds):8,.0f} ({t[0] / b[0]:6.1%}); ключей с частотой {t[1]:6} ({t[1] / b[1]:6.1%}, потеряно {b[1] - t[1]:4}); "
              f"всех чистых {t[2]:6} ({t[2] / b[2]:6.1%})", flush=True)
    for bname, c in sorted(BLK.items(), key=lambda kv: -kv[1]['пар']):
        if not c['пар']:
            continue
        print(f"БЛОК {bname:10}: запросов {c['запросов']:6}; пар {c['пар']:6}; родитель найден {c['родитель найден']:6} (по запасному курсору {c['родитель по запасному курсору']}); "
              f"нет в трассах {c['родителя нет в трассах']}; форма не подходит {c['форма не подходит']}; ключей с частотой в парах {c['ключей с частотой в парах']}; "
              + f"родитель вернул неполный список: {c['<полного']} пар, {c['k<полного']} ключей; "
              + '; '.join(f"родитель <{T}: {c[f'<{T}']} пар, {c[f'k<{T}']} ключей" for T in THR), flush=True)
    for ag in AGENTS:
        h = HT[ag]; n = sum(h.values()) or 1
        print(f"АГЕНТ {ag:8}: ответов {n}; подсказок 0: {h[0] / n:.1%}; 1–4: {sum(h[i] for i in range(1, 5)) / n:.1%}; 5–7: {sum(h[i] for i in range(5, 8)) / n:.1%}; "
              f"8–9: {(h[8] + h[9]) / n:.1%}; ровно 10: {h[10] / n:.1%}; 11–20: {sum(h[i] for i in range(11, 21)) / n:.1%}; больше 20: {h[21] / n:.1%}", flush=True)
    export('pair-skip', {'build': PAIR_SKIP_EN_BUILD, 'seeds': seeds, 'per_seed': OUT, 'total': {k: v for k, v in TOT.items()},
                         'blocks': {b: dict(c) for b, c in BLK.items()}, 'hist': {ag: dict(HT[ag]) for ag in AGENTS}})
    print(f"ИТОГ: {time.time() - t0:.0f} с", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
