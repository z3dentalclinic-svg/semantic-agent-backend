"""
Skip Sim EN v0.1 — проигрывание правил пропуска («скипов») русского парсера на английских трассах (Andrew 29.12.2026, 03:20–03:22:
«как насчёт стратегии скипов, в русском парсере она реализована» — «да»).
Набор связок — из задания (ops/skip_sim_en_job.json, поле folds): для каждого сида это набор на 95% ключей с частотой, подобранный на
остальных 12 сидах (сам сид в подборе не участвовал), связки идут в порядке отбора. Агенты набора — chrome, firefox, safari.
Прогон проигрывается так, будто связки шлются в порядке набора, а значения перебора внутри связки — по порядку (a…z, 0…9, aa…zz).
Правила (по образцу parser/suffix_parser.py):
  NOV(B, M)   остановка по новизне: значения связки идут пачками по B; если пачка принесла меньше M новых подсказок (новизна —
              по набору слов подсказки без слов сида, относительно всего, что уже пришло в прогоне), остальные значения связки не шлются;
  GATE(N)     пропуск буквы: первый запрос парсера с данной буквой с данной стороны от сида — проба; если проба вернула меньше N
              подсказок, остальные запросы этого парсера с этой буквой с этой стороны не шлются;
  GATE+(N)    то же, но проба буквы действует и на значения, которые с этой буквы начинаются (пары букв, буква + цифра);
  сочетания GATE и NOV.
Считается по каждому правилу: сколько запросов ушло бы и сколько ключей с частотой (и всех чистых ключей) нашлось бы, против прогона
без пропусков. Ключи с частотой названы в задании отпечатками; чистый набор — clean_keys из parser/clean_links_en.py (сверяется с
отданным файлом). Только читает трассы прогонов. Ничего не парсит, не пишет на сервере и не меняет. Платных запросов нет.
На экран — числа; таблицы — выгрузкой (ключей в ней нет).
"""
import argparse
import collections
import gzip
import hashlib
import json
import os
import resource
import time

from parser.clean_links_en import clean_keys
from parser.links_en import coarse
from parser.merge_en import canon
from parser.planner_deep_en import export                                                 # выгрузка ключом опытов
from parser.raw_count_en import RUNS_ENV, run_dirs, slug_of

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SKIP_SIM_EN_BUILD = 'skip_sim_en_0.1'
hh = lambda s, c: hashlib.sha256(f'vf|{s}|{c}'.encode('utf-8')).hexdigest()[:12]
AGENTS = ('chrome', 'firefox', 'safari')


def seed_runs(seed, table, dirs):
    """→ [(парсер, файл трассы)] по сиду."""
    out = []
    for r in table[seed]:
        p, _, name = r.partition('=')
        f = os.path.join(dirs[p][name], 'trace.jsonl.gz') if name in dirs[p] else ''
        if os.path.isfile(f):
            out.append((p, f))
    return out


def load(runs, structs, ids, fset, seed):
    """Трассы → связка → значение → {'v': значение перебора, 'n': подсказок, 'fp': новизна, 'k': ключи с частотой, 'c': чистые ключи}."""
    st_memo, kw_memo = {}, {}
    seed_tok = set(canon(seed).split())
    D = {}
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
                key = (p, agent, str(t.get('suffix_type') or ''), str(t.get('structure') or ''), str(t.get('cp_tag') or ''))
                st = st_memo.get(key)
                if st is None:
                    st = st_memo[key] = coarse('\t'.join(key + ('',)))
                if st not in structs:
                    continue
                vid = key[3] + '\x1f' + str(t.get('suffix_label') or '')
                x = D.setdefault(st, {}).get(vid)
                if x is None:
                    x = D[st][vid] = {'v': str(t.get('suffix_val') or ''), 'n': 0, 'fp': set(), 'k': set(), 'c': set()}
                res = t.get('results') or ()
                x['n'] = max(x['n'], len(res))
                for kw in res:
                    m = kw_memo.get(kw)
                    if m is None:
                        c = canon(kw)
                        i = ids.get(c, -1)
                        toks = tuple(sorted(set(c.split()) - seed_tok))
                        m = kw_memo[kw] = (i, hash(toks) if toks else None)
                    if m[1] is not None:
                        x['fp'].add(m[1])
                    if m[0] >= 0:
                        x['c'].add(m[0])
                        if m[0] in fset:
                            x['k'].add(m[0])
    return D


def side_of(st):
    p, _a, _t, s, cp = st.split('\t')[:5]
    return 'pfx' if (s.startswith('pfx:') or cp.startswith('start')) else 'sfx'


def simulate(order, D, gate=0, gate_plus=False, nov=None):
    """→ (запросов, множество ключей с частотой, множество чистых ключей). gate — порог пробы буквы (0 — нет); nov — (пачка, минимум новых) или None."""
    seen, found, clean, req = set(), set(), set(), 0
    probe = {}
    for st in order:
        vals = D.get(st)
        if not vals:
            continue
        p, sd = st.split('\t', 1)[0], side_of(st)
        items = sorted(vals.values(), key=lambda x: (len(x['v']), x['v']))
        batch_new, in_batch = 0, 0
        for x in items:
            v = x['v']
            letter = v[0] if (v and v[0].isalpha() and (len(v) == 1 or gate_plus)) else ''
            if gate and letter:
                pk = (p, sd, letter)
                pr = probe.get(pk)
                if pr is None:
                    if len(v) == 1:
                        probe[pk] = x['n']                      # проба: первый отправленный запрос с этой буквой
                elif pr < gate:
                    continue                                    # буква пустая — запрос не шлётся
            req += 1
            new = x['fp'] - seen
            seen |= x['fp']; found |= x['k']; clean |= x['c']
            if nov:
                batch_new += len(new); in_batch += 1
                if in_batch == nov[0]:
                    if batch_new < nov[1]:
                        break                                   # пачка почти ничего нового не дала — остальные значения связки не шлются
                    batch_new, in_batch = 0, 0
    return req, found, clean


RULES = [('без пропусков', {}),
         ('NOV(5,1)', {'nov': (5, 1)}), ('NOV(5,2) как в русском', {'nov': (5, 2)}), ('NOV(5,3)', {'nov': (5, 3)}), ('NOV(5,5)', {'nov': (5, 5)}), ('NOV(5,10)', {'nov': (5, 10)}),
         ('NOV(3,2)', {'nov': (3, 2)}), ('NOV(10,2)', {'nov': (10, 2)}),
         ('GATE(10) как в русском', {'gate': 10}), ('GATE(5)', {'gate': 5}), ('GATE(3)', {'gate': 3}),
         ('GATE+(10)', {'gate': 10, 'gate_plus': True}), ('GATE+(5)', {'gate': 5, 'gate_plus': True}),
         ('GATE(10) + NOV(5,2) как в русском', {'gate': 10, 'nov': (5, 2)}), ('GATE+(10) + NOV(5,2)', {'gate': 10, 'gate_plus': True, 'nov': (5, 2)}),
         ('GATE+(10) + NOV(5,5)', {'gate': 10, 'gate_plus': True, 'nov': (5, 5)}), ('GATE+(5) + NOV(5,1)', {'gate': 5, 'gate_plus': True, 'nov': (5, 1)})]


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    ld = lambda nm: json.load(open(os.path.join(ROOT, 'ops', nm), encoding='utf-8'))
    table, job, t0 = ld('chain_en_seeds.json')['seeds'], ld('skip_sim_en_job.json'), time.time()
    dirs = {p: run_dirs(p) for p in RUNS_ENV}
    seeds = list(job['seeds'])
    print(f"{SKIP_SIM_EN_BUILD}; сидов {len(seeds)}; правил {len(RULES)}; связок в наборах по сидам {[len(job['folds'][s]) for s in seeds]}", flush=True)
    OUT, TOT = {}, collections.defaultdict(lambda: [0, 0, 0])
    KIN = collections.Counter()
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
        D = load(seed_runs(seed, table, dirs), set(order), ids, fset, seed)
        res = {}
        for name, kw in RULES:
            rq, fk, ck = simulate(order, D, **kw)
            res[name] = [rq, len(fk), len(ck)]
            t = TOT[name]; t[0] += rq; t[1] += len(fk); t[2] += len(ck)
        kinds = collections.Counter()                                                     # какие значения перебора в наборе: от этого зависит, на что действует проба буквы
        for vals in D.values():
            for x in vals.values():
                v = x['v']
                kinds['пусто' if not v else 'одна буква' if (len(v) == 1 and v.isalpha()) else 'одна цифра или знак' if len(v) == 1 else 'два знака' if len(v) == 2 else 'слово или длиннее'] += 1
                kinds['ответов меньше 10'] += x['n'] < 10
                kinds['ответов 0'] += x['n'] == 0
        OUT[seed] = {'freq_total': len(fset), 'clean_total': len(ids), 'structs': len(order), 'structs_on_seed': len(D), 'rules': res, 'kinds': dict(kinds)}
        for k, v in kinds.items():
            KIN[k] += v
        b = res['без пропусков']; r = res['GATE(10) + NOV(5,2) как в русском']
        print(f"== {slug} ({tag}): связок набора на сиде {len(D)} из {len(order)}; без пропусков {b[0]} запросов, {b[1]} ключей с частотой из {len(fset)}; "
              f"по правилам русского парсера {r[0]} запросов ({r[0] / max(1, b[0]):.0%}), {r[1]} ключей ({r[1] / max(1, b[1]):.1%}); {time.time() - t0:.0f} с; "
              f"память {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024} МБ", flush=True)
    b = TOT['без пропусков']
    for name, _kw in RULES:
        t = TOT[name]
        print(f"ПРАВИЛО {name:36}: запросов на сид {t[0] / len(seeds):8,.0f} ({t[0] / b[0]:6.1%}); ключей с частотой {t[1]:6} ({t[1] / b[1]:6.1%}, потеряно {b[1] - t[1]:4}); "
              f"всех чистых {t[2]:6} ({t[2] / b[2]:6.1%})", flush=True)
    print('ЗНАЧЕНИЯ перебора в наборах (запросов по 13 сидам): ' + '; '.join(f'{k} {v}' for k, v in KIN.most_common()), flush=True)
    export('skip-sim', {'build': SKIP_SIM_EN_BUILD, 'seeds': seeds, 'per_seed': OUT, 'total': {k: v for k, v in TOT.items()}})
    print(f"ИТОГ: {time.time() - t0:.0f} с", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
