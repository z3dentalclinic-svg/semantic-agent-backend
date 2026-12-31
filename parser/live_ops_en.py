"""
Live Ops EN v0.1 — живая проверка вопроса Andrew (31.12.2026, 04:43): можно ли заменить перебор пар букв («ab», «ac», «ad»…) запросом
«буква + оператор» («a*», «a-», «a_», «a№» или другой знак), чтобы одним запросом получить всё, что приходит с пар на букву «a».
ОТДЕЛЬНЫЙ запуск: карты, парсеры, фильтры и сервис не меняются; отправка — MissedParserEN без изменений, подменяется только список
запросов. Платных запросов нет (только подсказки Google).
На каждом сиде задания, для четырёх букв, у которых в трассах больше всего ключей пар:
  контроль   пары после сида (chrome и firefox), пары перед сидом (chrome), сама буква — что Google отдаёт на пары сегодня;
  опыт       буква со знаком: после сида «сид a_», «сид a _», «сид _a» (chrome) и «сид a_» (firefox); перед сидом «a_ сид», «_a сид»;
             17 знаков: _ № + . / = ~ | # @ & ' " ( и, для сравнения, уже бывшие в карте * - :
Считается, какую долю ключей с частотой, пришедших сегодня с пар на ту же букву в том же месте, вернул запрос со знаком; отдельно —
по «глубоким» ключам пар (тем, которых нет в ответе на саму букву: ради них пары и шлются).
На экран — только числа; подсказки — зашифрованной выгрузкой.
"""
import argparse
import asyncio
import collections
import json
import os
import time

from parser.clean_links_en import clean_keys
from parser.deep_prefix_en import ROOT, busy
from parser.live_brief_en import ABC, Q, context, country_of, send
from parser.merge_en import canon
from parser.planner_deep_en import export
from parser.raw_count_en import RUNS_ENV, run_dirs, slug_of
from parser.skip_sim_en import hh, seed_runs

LIVE_OPS_EN_BUILD = 'live_ops_en_0.1'
SYMS = [('under', '_'), ('numero', '№'), ('plus', '+'), ('dot', '.'), ('slash', '/'), ('eq', '='), ('tilde', '~'), ('pipe', '|'), ('hash', '#'), ('at', '@'), ('amp', '&'),
        ('apos', "'"), ('quote', '"'), ('paren', '('), ('star', '*'), ('hyphen', '-'), ('colon', ':')]
OLD = ('star', 'hyphen', 'colon')                                                         # эти знаки с буквой уже были в исследовательской карте
POS = (('sfx', 'после сида'), ('pfx', 'перед сидом'))


def plan(seed, letters):
    S = seed.lower(); qs = []
    for a in letters:
        q = f'{S} {a}'
        qs.append(Q(q, a, 'ctl', 'sfx_letter_chr', len(q))); qs.append(Q(q, a, 'ctl', 'sfx_letter_ff', -1, 'firefox'))
        qs.append(Q(f'{a} {S}', a, 'ctl', 'pfx_letter_chr', 1))
        for b in ABC:
            q = f'{S} {a}{b}'
            qs.append(Q(q, a + b, 'ctl', 'sfx_pair_chr', len(q))); qs.append(Q(q, a + b, 'ctl', 'sfx_pair_ff', -1, 'firefox'))
            qs.append(Q(f'{a}{b} {S}', a + b, 'ctl', 'pfx_pair_chr', 2))
        for name, s in SYMS:
            q = f'{S} {a}{s}'; qs.append(Q(q, a, 'sfx', f'{name}.Ls', len(q)))            # «сид a_»
            q = f'{S} {a} {s}'; qs.append(Q(q, a, 'sfx', f'{name}.L_s', len(q)))          # «сид a _»
            q = f'{S} {s}{a}'; qs.append(Q(q, a, 'sfx', f'{name}.sL', len(q)))            # «сид _a»
            qs.append(Q(f'{S} {a}{s}', a, 'sfx', f'{name}.Ls_ff', -1, 'firefox'))         # «сид a_» у firefox
            qs.append(Q(f'{a}{s} {S}', a, 'pfx', f'{name}.Ls', 2))                        # «a_ сид», курсор после знака
            qs.append(Q(f'{s}{a} {S}', a, 'pfx', f'{name}.sL', 2))                        # «_a сид», курсор после буквы
    return qs


def tally(trace, ids, fset, letters, kp, inset):
    """Трасса опыта → строки для выгрузки и счёт: по месту — ключи пар сегодня, по виду запроса — сколько из них он вернул."""
    rows = []
    CK = collections.defaultdict(set)                                                     # (место, буква) → ключи с частотой, пришедшие сегодня с пар
    LK = collections.defaultdict(set)                                                     # (место, буква) → ключи самой буквы
    T = collections.defaultdict(lambda: {'n': 0, 'ok': 0, 'sug': 0, 'k': collections.defaultdict(set)})
    for t in trace:
        lab = str(t.get('suffix_label') or '')
        if not lab.startswith('lb|'):
            continue
        _, exp, form, typed = lab.split('|', 3)
        res = [str(x).lower() for x in (t.get('results') or [])]
        stt = str(t.get('status') or '')
        fl = [[kw, ids.get(canon(kw), -1)] for kw in res]
        ks = {i for _kw, i in fl if i in fset}
        rows.append([exp, form, typed, str(t.get('agent') or ''), str(t.get('query_sent') or '').lower(), t.get('cp_override'), stt, [[kw, i, 1 if i in fset else 0] for kw, i in fl]])
        if exp == 'ctl':
            (CK if '_pair_' in form else LK)[(form[:3], typed[0])] |= ks
        else:
            g = T[(exp, form)]; g['n'] += 1; g['ok'] += stt in ('ok', 'empty'); g['sug'] += len(res); g['k'][typed] |= ks
    out = {}
    for pos, _name in POS:
        den = set().union(*[CK[(pos, x)] for x in letters]); own = set().union(*[LK[(pos, x)] for x in letters])
        deep = den - own
        out[(pos, 'пары')] = {'den': len(den), 'deep': len(deep), 'kp': len(den & kp)}
        allk = {'все знаки вместе': collections.defaultdict(set), 'новые знаки вместе': collections.defaultdict(set)}
        nn = collections.Counter()
        for (exp, form), g in T.items():
            if exp != pos:
                continue
            rec, recd, k_all = set(), set(), set()
            for x in letters:
                rec |= g['k'][x] & CK[(pos, x)]; recd |= g['k'][x] & (CK[(pos, x)] - LK[(pos, x)]); k_all |= g['k'][x]
                allk['все знаки вместе'][x] |= g['k'][x]
                if form.split('.')[0] not in OLD:
                    allk['новые знаки вместе'][x] |= g['k'][x]
            nn['все знаки вместе'] += g['n']; nn['новые знаки вместе'] += g['n'] if form.split('.')[0] not in OLD else 0
            out[(pos, form)] = {'n': g['n'], 'ok': g['ok'], 'sug': g['sug'], 'rec': len(rec), 'recd': len(recd), 'new': len(k_all - inset)}
        for nm, kk in allk.items():
            ra = set().union(*[kk[x] & CK[(pos, x)] for x in letters]); rd = set().union(*[kk[x] & (CK[(pos, x)] - LK[(pos, x)]) for x in letters])
            out[(pos, nm)] = {'n': nn[nm], 'rec': len(ra), 'recd': len(rd)}
    return rows, out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    ld = lambda nm: json.load(open(os.path.join(ROOT, 'ops', nm), encoding='utf-8'))
    table, job, lj, t0 = ld('chain_en_seeds.json')['seeds'], ld('skip_sim_en_job.json'), ld('live_ops_en_job.json'), time.time()
    if busy():
        print('идёт прогон EN-парсеров — останов'); return 1
    from parser.missed_endpoint_en import _proven_tempo
    tempo = _proven_tempo()
    dirs = {p: run_dirs(p) for p in RUNS_ENV}
    print(f"{LIVE_OPS_EN_BUILD}; сидов {len(lj['seeds'])}; знаков {len(SYMS)}", flush=True)
    TOT = collections.defaultdict(collections.Counter)
    for seed in lj['seeds']:
        slug = slug_of(seed)
        kp, kd, _n, tag = clean_keys(a.out_base, seed)
        ids = {}
        for k in kp:
            ids.setdefault(canon(k), len(ids))
        want = set(job['freq'].get(seed) or ())
        fset = {i for c, i in ids.items() if hh(seed, c) in want}
        if len(fset) != len(want):
            print(f"== {slug}: не найдены ключи с частотой ({len(fset)} из {len(want)}) — сид пропущен", flush=True); continue
        cx = context(seed, seed_runs(seed, table, dirs), set(job['folds'][seed]), ids, fset)
        inset = set().union(*cx['cov'].values())
        letters = [x for x, _ in cx['pair_keys'].most_common() if x in ABC][:int(lj.get('letters', 4))]
        qs = plan(seed, letters)
        country, language, city = country_of(seed, table, dirs)
        pr = asyncio.run(send(seed, qs, country, language, city, tempo))
        stop = ((pr.health or {}).get('sequential') or {}).get('aborted')
        rows, out = tally(pr.trace, ids, fset, letters, cx['kp'], inset)
        print(f"== {slug} ({tag}; страна {country}): буквы {''.join(letters)}; запросов {len(qs)}, строк {len(rows)}, остановка {stop}; {time.time() - t0:.0f} с", flush=True)
        for pos, name in POS:
            d = out[(pos, 'пары')]
            print(f"   пары {name}: ключей с частотой с пар {d['den']}; из них нет в ответе на саму букву {d['deep']}; только из пар в наборе {d['kp']}", flush=True)
            for nm in ('новые знаки вместе', 'все знаки вместе'):
                v = out[(pos, nm)]
                print(f"   {nm} {name}: запросов {v['n']}; вернули ключей пар {v['rec']} из {d['den']} ({v['rec'] / max(1, d['den']):.1%}); "
                      f"«глубоких» {v['recd']} из {d['deep']} ({v['recd'] / max(1, d['deep']):.1%})", flush=True)
        for k, v in out.items():
            TOT[k].update(v)
        export(f'lo-{slug}', {'build': LIVE_OPS_EN_BUILD, 'seed': seed, 'letters': letters, 'rows': rows, 'kp': sorted(cx['kp']), 'inset': sorted(inset)})
        if stop:
            print('   прогон остановлен парсером по сбоям — остальные сиды не шлются', flush=True)
            break
    print('ИТОГО ПО СИДАМ (числа по сидам сложены)', flush=True)
    for pos, name in POS:
        d = TOT[(pos, 'пары')]
        print(f"  пары {name}: ключей с частотой {d['den']}, из них «глубоких» {d['deep']}", flush=True)
        for (p, form), v in sorted(TOT.items(), key=lambda kv: (-kv[1].get('recd', 0), -kv[1].get('rec', 0))):
            if p != pos or form == 'пары':
                continue
            print(f"    {form:20} запросов {v['n']:4}; подсказок на запрос {v.get('sug', 0) / max(1, v['n']):4.1f}; вернул ключей пар {v['rec']:4} ({v['rec'] / max(1, d['den']):5.1%}); "
                  f"«глубоких» {v['recd']:4} ({v['recd'] / max(1, d['deep']):5.1%}); ключей сверх набора {v.get('new', 0):3}", flush=True)
    print(f"ИТОГ: {time.time() - t0:.0f} с", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
