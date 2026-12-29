"""
Brief Data EN v0.1 — выгрузка сжатых трасс для проверки предложений моделей (бриф 29.12.2026 по двум блокам: пары букв и
изменённое слово сида + буква). Andrew 29.12.2026, 05:50: «бери все предложения, ничего не отбрасывай и все тестируй по одному».

Чтобы проверять правила по одному и быстро, сами трассы нужны у расчётчика, а не на сервере. Модуль ничего не считает,
только отбирает строки трасс исследовательского прогона и отдаёт их зашифрованной выгрузкой (по сиду — своя выгрузка):
  роль 0  строки связок наборов на 95% ключей с частотой — объединение наборов всех 13 сидов (ops/skip_sim_en_job.json, folds),
          чтобы пороги правил можно было подбирать на 12 сидах и проверять на 13-м;
  роль 1  перебор одной буквы на неизменённом сиде (блоки E, PE, IE и пробы) — три агента;
  роль 2  родители пар знаков из наборов (тот же запрос без последнего знака) — любой блок, три агента;
  роль 3  пробы изменённого сида без буквы (звёздочки и пробелы: M_A, MS_A, MP_A, IM_A, PM_A и пустые значения в блоках поломок);
  other   пары букв (IBG, PBG, X_BG) вне наборов и у остальных агентов — сжато: число подсказок и номера ключей с частотой.
По каждой строке: связка, сырая структура (с номером слова), значение, текст запроса, курсор, число подсказок, подсказки.
Подсказки идут словарём: текст, номер чистого ключа (или −1), признак «ключ с частотой».
Только читает трассы прогонов и чистый набор. Ничего не парсит, не пишет на сервере и не меняет. Платных запросов нет.
На экран — только числа; строки трасс и подсказки — только зашифрованной выгрузкой.
"""
import argparse
import collections
import gzip
import json
import os
import re
import resource
import time

from parser.clean_links_en import clean_keys
from parser.links_en import coarse
from parser.merge_en import canon
from parser.pair_skip_en import cpn, parent_of
from parser.planner_deep_en import export                                                 # выгрузка ключом опытов
from parser.raw_count_en import RUNS_ENV, run_dirs, slug_of
from parser.skip_sim_en import AGENTS, hh, seed_runs

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BRIEF_DATA_EN_BUILD = 'brief_data_en_0.1'
PAIR_BLOCKS = ('IBG', 'PBG', 'X_BG')
LETTER_RE = re.compile(r'^(E|PE|IE)(_.*)?$|^[IP]PROBE$')                                 # перебор буквы на неизменённом сиде
MUT_PREFIX = ('M_', 'MS_', 'MP_', 'PM_', 'IM_', 'IBRK')                                   # блоки изменённого сида
PROBE_BLOCKS = ('M_A', 'MS_A', 'MP_A', 'IM_A', 'PM_A')


def load(runs, structs, ids, fset):
    """Трассы сида → (строки по ролям, словарь подсказок, сжатые пары остальных агентов, опись блоков)."""
    st_memo, sug_id, sug = {}, {}, []
    R0, R1, R3, CAND = {}, {}, {}, {}
    OTHER = {}
    INV = collections.Counter()
    need = set()                                                                          # родители пар из наборов: (агент, запрос, курсор)

    def sids(res):
        out = []
        for kw in res:
            t = str(kw).lower()
            i = sug_id.get(t)
            if i is None:
                c = ids.get(canon(kw), -1)
                i = sug_id[t] = len(sug)
                sug.append([t, c, 1 if c in fset else 0])
            out.append(i)
        return out

    def put(store, k, st, raw, v, q, cp, n, ok, res):
        x = store.get(k)
        if x is None:
            x = store[k] = {'st': st, 'rs': raw, 'v': v, 'q': q, 'cp': cp, 'n': 0, 'ok': 0, 'r': []}
        x['n'] = max(x['n'], n)
        x['ok'] |= ok
        if res:
            have = set(x['r'])
            x['r'].extend(i for i in sids(res) if i not in have and not have.add(i))
        return x

    for p, f in runs:
        with gzip.open(f, 'rt', encoding='utf-8') as g:
            for line in g:
                try:
                    t = json.loads(line)
                except ValueError:
                    continue
                agent = str(t.get('agent') or '')
                blk = str(t.get('suffix_type') or '')
                INV[(p, blk, agent if agent in AGENTS else 'другие')] += 1
                three = agent in AGENTS
                if not three and blk not in PAIR_BLOCKS:
                    continue
                res = t.get('results') or ()
                n = len(res)
                v = str(t.get('suffix_val') or '').lower()
                q = str(t.get('query_sent') or '').lower()
                cp_raw = t.get('cp_override')
                cp = cpn(q, cp_raw)
                ok = 1 if str(t.get('status') or '') in ('ok', 'empty') else 0
                raw = str(t.get('structure') or '')
                key = (p, agent, blk, raw, str(t.get('cp_tag') or ''))
                st = st_memo.get(key)
                if st is None:
                    st = st_memo[key] = coarse('\t'.join(key + ('',)))
                vid = raw + '\x1f' + str(t.get('suffix_label') or '')
                if three and st in structs:
                    x = put(R0, (st, vid), st, raw, v, q, cp, n, ok, res)
                    if len(v) == 2 and q and 'pq' not in x:
                        par = parent_of(q, cp_raw, v)
                        x['pq'] = list(par) if par else None
                        if par:
                            need.add((agent, par[0], par[1]))
                            alt = len(par[0]) if par[1] == -1 else (-1 if par[1] == len(par[0]) else None)
                            if alt is not None:
                                need.add((agent, par[0], alt))
                    continue
                if blk in PAIR_BLOCKS:                                                    # пары вне наборов и у остальных агентов — сжато
                    k = (agent, st, raw, v)
                    o = OTHER.get(k)
                    if o is None:
                        o = OTHER[k] = [0, set(), cp]
                    o[0] = max(o[0], n)
                    for kw in res:
                        c = ids.get(canon(kw), -1)
                        if c in fset:
                            o[1].add(c)
                    continue
                if blk.startswith(MUT_PREFIX):
                    if blk in PROBE_BLOCKS or not any(ch.isalnum() for ch in v):
                        put(R3, (st, vid), st, raw, v, q, cp, n, ok, res)
                    continue
                if len(v) == 1 and v.isalpha() and q:
                    if LETTER_RE.match(blk):
                        put(R1, (st, vid), st, raw, v, q, cp, n, ok, res)
                    elif ok:
                        k = (agent, q, cp)                                                # возможный родитель пары: держим самый полный ответ
                        c = CAND.get(k)
                        if c is None or n > c[5]:
                            CAND[k] = (st, raw, v, q, cp, n, tuple(res))
    R2 = {}
    for k in need:
        c = CAND.get(k)
        if c is not None:
            put(R2, k, c[0], c[1], c[2], c[3], c[4], c[5], 1, c[6])
    return (R0, R1, R2, R3), sug, OTHER, INV


def pack(seed, tag, ids, fset, rows, sug, other):
    """→ объект выгрузки по сиду (строки — списками, имена — номерами)."""
    st_i, rs_i = {}, {}
    num = lambda d, s: d.setdefault(s, len(d))
    out_rows = []
    for role, store in enumerate(rows):
        for x in store.values():
            out_rows.append([role, num(st_i, x['st']), num(rs_i, x['rs']), x['v'], x['q'], x['cp'], x['n'], x['ok'], x['r']] + ([x['pq']] if x.get('pq') else []))
    oth = [[num(st_i, k[1]), num(rs_i, k[2]), k[3], o[2], o[0], sorted(o[1])] for k, o in other.items()]
    return {'build': BRIEF_DATA_EN_BUILD, 'seed': seed, 'tag': tag, 'freq_total': len(fset), 'clean_total': len(ids),
            'st': list(st_i), 'rs': list(rs_i), 'sug': sug, 'rows': out_rows, 'other': oth}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--only', default='')
    a = ap.parse_args(argv)
    ld = lambda nm: json.load(open(os.path.join(ROOT, 'ops', nm), encoding='utf-8'))
    table, job, t0 = ld('chain_en_seeds.json')['seeds'], ld('skip_sim_en_job.json'), time.time()
    dirs = {p: run_dirs(p) for p in RUNS_ENV}
    seeds = [s for s in job['seeds'] if not a.only or slug_of(s) in a.only.split(',')]
    structs = set()
    for f in job['folds'].values():
        structs.update(f)
    print(f"{BRIEF_DATA_EN_BUILD}; сидов {len(seeds)}; связок в объединении наборов {len(structs)}", flush=True)
    INV_ALL = collections.Counter()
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
            print(f"== {slug} ({tag}): набор не совпал с отданным файлом или не найдены ключи с частотой ({len(fset)} из {len(want)}) — выгрузка остановлена", flush=True)
            return 0
        rows, sug, other, inv = load(seed_runs(seed, table, dirs), structs, ids, fset)
        INV_ALL.update(inv)
        obj = pack(seed, tag, ids, fset, rows, sug, other)
        own = set(job['folds'][seed])
        n_own = sum(1 for x in rows[0].values() if x['st'] in own)
        print(f"== {slug} ({tag}): строк наборов {len(rows[0])} (своего набора {n_own}), букв на сиде {len(rows[1])}, родителей пар {len(rows[2])}, проб поломок {len(rows[3])}, "
              f"пар вне наборов {len(other)}; разных подсказок {len(sug)}; {time.time() - t0:.0f} с; память {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024} МБ", flush=True)
        export(f'bd-{slug}', obj)
        del rows, sug, other, obj
    agg = collections.defaultdict(lambda: [0, 0])
    for (p, blk, ag), n in INV_ALL.items():
        agg[(p, blk)][0 if ag != 'другие' else 1] += n
    print('ОПИСЬ блоков в трассах (строк по всем сидам: три агента / остальные): ' +
          '; '.join(f'{p}|{b} {v[0]}/{v[1]}' for (p, b), v in sorted(agg.items(), key=lambda kv: -sum(kv[1]))), flush=True)
    print(f"ИТОГ: {time.time() - t0:.0f} с", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
