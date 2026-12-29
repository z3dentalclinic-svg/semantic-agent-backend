"""
Live Brief 2 EN v0.1 — проверка до конца двух приёмов, которые в первом живом опыте (parser/live_brief_en.py) дали плюс
(Andrew 29.12.2026, 06:03: «делай с платными шагами… нужно проверить все теории до конца»):
  A. пары букв после сида через chrome вместо firefox (в карте они идут только через firefox; предложение DeepSeek 1.2, GPT astra 9);
  B. «дерево слов»: сид + слово, уже встречавшееся в подсказках этого сида, + пробел — после сида (два уровня), перед сидом,
     между словами (Perplexity, GPT astra 3).
ОТДЕЛЬНЫЙ запуск: карты, парсеры, фильтры и сервис не меняются; отправка — MissedParserEN без изменений, подменяется только список запросов.
Три отправки на сид: 1) буквы после сида у firefox и chrome; 2) пары после сида (firefox — как сейчас в парсере: только там, где буква
вернула 10; chrome — там, где буква вернула полный список у любого из двух) и первый уровень дерева; 3) второй уровень дерева.
Подсказки, которых нет в чистой базе сида, проверяются на частоту Планировщиком Google так же, как база (страна и годы — из
ops/planner_groups_en_job.json; запросы к Планировщику бесплатные, идут в суточную квоту). Для сверки туда же идёт выборка ключей базы
с известным ответом. Фильтры цепочки новые подсказки НЕ проходят: «с частотой» здесь — верхняя оценка числа новых ключей.
На экран — только числа; подсказки — зашифрованной выгрузкой.
"""
import argparse
import asyncio
import collections
import importlib.util
import json
import os
import random
import re
import sys
import time

from parser.clean_links_en import clean_keys
from parser.deep_prefix_en import ROOT, busy, norm
from parser.live_brief_en import ABC, Q, context, country_of, send
from parser.merge_en import canon
from parser.planner_deep_en import clip, export, fit, metrics
from parser.planner_en import COUNTRIES, ask, clean, fits
from parser.raw_count_en import RUNS_ENV, run_dirs, slug_of
from parser.skip_sim_en import hh, seed_runs

# LIVE_BRIEF2_EN_BUILD = 'live_brief2_en_0.1'
LIVE_BRIEF2_EN_BUILD = 'live_brief2_en_0.2'   # v0.2: частота новых подсказок — тем же способом, что у базы (четыре региона, parser/planner_en.ask, замена слова для «iphone repair»)
OKCH = re.compile(r"[a-z0-9&'/ .+-]+")
TREE_SFX, TREE_PFX, TREE_IFX, TREE_L2 = 200, 100, 60, 200


def rows_of(pr, tag='lb|'):
    out = []
    for t in pr.trace:
        lab = str(t.get('suffix_label') or '')
        if not lab.startswith(tag):
            continue
        _, exp, form, typed = lab.split('|', 3)
        out.append({'exp': exp, 'form': form, 'typed': typed, 'agent': str(t.get('agent') or ''), 'q': str(t.get('query_sent') or '').lower(), 'cp': t.get('cp_override'),
                    'st': str(t.get('status') or ''), 'res': [str(x).lower() for x in (t.get('results') or [])]})
    return out


# v0.1: одна страна (gb), 4 года — не тот способ, которым считалась частота базы; на сверке ключи базы подтверждались на 40–100%.
# async def planner(mod, job, keys):
#     import httpx
#     out = {}
#     async with httpx.AsyncClient(timeout=180) as client:
#         geo, lang = await mod._geo_constant(client, job['country']), await mod._lang_constant(client, 'en')
#         for i in range(0, len(keys), 2000):
#             part = keys[i:i + 2000]
#             try:
#                 out.update(await metrics(mod, client, geo, lang, part, job['years']))
#             except Exception as e:
#                 for j in range(0, len(part), 200):
#                     try:
#                         out.update(await metrics(mod, client, geo, lang, part[j:j + 200], job['years']))
#                     except Exception:
#                         pass
#     return out
async def planner(mod, keys):
    """Частота как у базы: четыре региона (мир, Ирландия, Великобритания, США), ключ «с частотой», если она больше нуля хотя бы в одном.
    → {ключ: [частота по регионам]}"""
    out = {k: [0] * len(COUNTRIES) for k in keys}
    for ci, (name, code) in enumerate(COUNTRIES):
        for i in range(0, len(keys), 5000):
            part = keys[i:i + 5000]
            m, _st, bad = await ask(mod, part, code)
            for q, x in m.items():
                if q in out:
                    out[q][ci] = x.get('volume') or 0
            if bad:
                print(f"   планировщик, {name}: ошибки {bad[:2]}", flush=True)
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--app', required=True)
    a = ap.parse_args(argv)
    ld = lambda nm: json.load(open(os.path.join(ROOT, 'ops', nm), encoding='utf-8'))
    table, job, lj, pj, t0 = ld('chain_en_seeds.json')['seeds'], ld('skip_sim_en_job.json'), ld('live_brief2_en_job.json'), ld('planner_groups_en_job.json'), time.time()
    swap = ld('volume_clean_en_job.json').get('swap') or {}
    if busy():
        print('идёт прогон EN-парсеров — останов'); return 1
    sp = importlib.util.spec_from_file_location('kp_service', os.path.join(a.app, 'utils', 'keyword_planner.py'))
    mod = importlib.util.module_from_spec(sp); sys.modules['kp_service'] = mod; sp.loader.exec_module(mod)
    plan_on = bool(mod.is_configured())
    from parser.missed_endpoint_en import _proven_tempo
    tempo = _proven_tempo()
    dirs = {p: run_dirs(p) for p in RUNS_ENV}
    print(f"{LIVE_BRIEF2_EN_BUILD}; сидов {len(lj['seeds'])}; планировщик {'включён' if plan_on else 'ВЫКЛЮЧЕН — частота новых подсказок не считается'}; частота — как у базы: {', '.join(n for n, _ in COUNTRIES)}", flush=True)
    rnd = random.Random(29)
    for seed in lj['seeds']:
        slug = slug_of(seed); S = seed.lower(); W = S.split(); L = len(W)
        kp, kd, _n, tag = clean_keys(a.out_base, seed)
        ids = {}
        for k in kp:
            ids.setdefault(canon(k), len(ids))
        want = set(job['freq'].get(seed) or ())
        fset = {i for c, i in ids.items() if hh(seed, c) in want}
        if len(fset) != len(want):
            print(f"== {slug}: не найдены ключи с частотой — сид пропущен", flush=True); continue
        cx = context(seed, seed_runs(seed, table, dirs), set(job['folds'][seed]), ids, fset)
        inset = set().union(*cx['cov'].values())
        country, language, city = country_of(seed, table, dirs)
        print(f"== {slug} ({tag}; страна подсказок {country}): в наборе ключей с частотой {len(inset)}, только из пар {len(cx['kp'])}; {time.time() - t0:.0f} с", flush=True)
        ALL = []
        # 1) буквы после сида
        qs = []
        for x in ABC:
            qs.append(Q(f'{S} {x}', x, 'let', 'ff', -1, 'firefox')); q = f'{S} {x}'; qs.append(Q(q, x, 'let', 'chr', len(q)))
        qs.append(Q(f'{S} ', '', 'let', 'space_chr', len(S) + 1)); qs.append(Q(f'{S} ', '', 'let', 'space_ff', -1, 'firefox'))
        pr = asyncio.run(send(seed, qs, country, language, city, tempo)); r1 = rows_of(pr); ALL += r1
        stop = ((pr.health or {}).get('sequential') or {}).get('aborted')
        if stop:
            print(f"   остановка парсером на первой отправке: {stop}", flush=True); break
        nff = {r['typed']: len(r['res']) for r in r1 if r['form'] == 'ff'}; nch = {r['typed']: len(r['res']) for r in r1 if r['form'] == 'chr'}
        full_ff = [x for x in ABC if nff.get(x, 0) >= 10]; full_ch = [x for x in ABC if nch.get(x, 0) >= 15]
        words = collections.Counter(cx['words']['sfx'])
        for r in r1:
            for kw in r['res']:
                w = kw.split()
                if w[:L] == W and len(w) > L:
                    words[w[L]] += 1
        skip = set(W)
        # 2) пары и первый уровень дерева
        qs = []
        for x in sorted(set(full_ff) | set(full_ch)):
            for y in ABC:
                q = f'{S} {x}{y}'
                qs.append(Q(q, x + y, 'pair', 'chr', len(q)))
                if x in full_ff:
                    qs.append(Q(q, x + y, 'pair', 'ff', -1, 'firefox'))
        sfx_words = [w for w, _ in words.most_common() if w not in skip and OKCH.fullmatch(w)][:TREE_SFX]
        for w in sfx_words:
            q = f'{S} {w} '; qs.append(Q(q, w, 'tree', 'sfx_l1', len(q)))
        for w in [w for w, _ in cx['words']['pfx'].most_common() if w not in skip and OKCH.fullmatch(w)][:TREE_PFX]:
            qs.append(Q(f'{w} {S}', w, 'tree', 'pfx_word', len(w)))
        if L > 1:
            for w in [w for w, _ in cx['words']['ifx'].most_common() if w not in skip and OKCH.fullmatch(w)][:TREE_IFX]:
                qs.append(Q(f'{W[0]} {w} ' + ' '.join(W[1:]), w, 'tree', 'ifx_word', len(W[0]) + 1 + len(w)))
        pr = asyncio.run(send(seed, qs, country, language, city, tempo)); r2 = rows_of(pr); ALL += r2
        stop = ((pr.health or {}).get('sequential') or {}).get('aborted')
        print(f"   буквы с полным ответом: firefox {len(full_ff)}, chrome {len(full_ch)}; вторая отправка: запросов {len(qs)}, строк {len(r2)}, остановка {stop}; {time.time() - t0:.0f} с", flush=True)
        # 3) второй уровень дерева: сид + слово + следующее слово, виденное в ответе первого уровня
        nxt = collections.Counter()
        for r in r2:
            if r['form'] != 'sfx_l1':
                continue
            pre = W + [r['typed']]
            for kw in r['res']:
                w = kw.split()
                if w[:L + 1] == pre and len(w) > L + 1 and OKCH.fullmatch(w[L + 1]):
                    nxt[(r['typed'], w[L + 1])] += 1
        qs = []
        for (w, v), _c in nxt.most_common(TREE_L2):
            q = f'{S} {w} {v} '; qs.append(Q(q, f'{w} {v}', 'tree', 'sfx_l2', len(q)))
        if qs and not stop:
            pr = asyncio.run(send(seed, qs, country, language, city, tempo)); r3 = rows_of(pr); ALL += r3
            print(f"   третья отправка (второй уровень дерева): запросов {len(qs)}, строк {len(r3)}; {time.time() - t0:.0f} с", flush=True)
        # разбор
        G = collections.defaultdict(lambda: {'n': 0, 'ok': 0, 'sug': 0, 'k': set(), 'unk': set()})
        for r in ALL:
            g = G[(r['exp'], r['form'])]; g['n'] += 1; g['ok'] += r['st'] in ('ok', 'empty'); g['sug'] += len(r['res'])
            fl = []
            for kw in r['res']:
                i = ids.get(canon(kw), -1)
                fl.append([kw, i, 1 if i in fset else 0])
                if i in fset:
                    g['k'].add(i)
                elif i < 0:
                    g['unk'].add(norm(kw))
            r['fl'] = fl
        def pq(k):                                                                        # ключ → запрос к планировщику (как в parser/volume_clean_en.py)
            q = clean(k)
            if seed in swap:
                a_, b_ = swap[seed]
                q = ' '.join(b_ if w == a_ else w for w in q.split())
            return q
        unk_all = sorted({k for g in G.values() for k in g['unk'] if fits(pq(k))})
        pm, ctrl = {}, {}
        if plan_on:
            base_f = [k for k in kp if ids.get(canon(k), -1) in fset and fits(pq(k))]
            base_z = [k for k in kp if ids.get(canon(k), -1) not in fset and fits(pq(k))]
            cf, cz = rnd.sample(base_f, min(300, len(base_f))), rnd.sample(base_z, min(300, len(base_z)))
            try:
                pm = asyncio.run(planner(mod, sorted({pq(k) for k in unk_all} | {pq(k) for k in cf + cz})))
            except BaseException as e:                                                    # noqa: BLE001
                print(f"   планировщик: ошибка {clip(e)[:160]}", flush=True)
            hit = lambda k: max(pm.get(pq(k)) or [0])
            ctrl = {'с частотой в базе': len(cf), 'из них планировщик дал частоту': sum(1 for k in cf if hit(k) > 0), 'без частоты в базе': len(cz),
                    'из них планировщик дал частоту ': sum(1 for k in cz if hit(k) > 0)}
            print(f"   планировщик: новых подсказок отправлено {len(unk_all)}; сверка на ключах базы: {ctrl}; {time.time() - t0:.0f} с", flush=True)
        vol = lambda k: max(pm.get(pq(k)) or [0])
        for g in sorted(G):
            x = G[g]; uf = {k for k in x['unk'] if vol(k) > 0}
            print(f"   {g[0]:5} {g[1]:10} запросов {x['n']:4} (ответ {x['ok']:4}); подсказок на запрос {x['sug'] / max(1, x['n']):5.1f}; ключей с частотой из базы {len(x['k']):4}: в наборе {len(x['k'] & inset):4} "
                  f"(только из пар {len(x['k'] & cx['kp']):4}), сверх набора {len(x['k'] - inset):3}; подсказок вне базы {len(x['unk']):5}, из них с частотой у планировщика {len(uf):4}", flush=True)
        # A: chrome против firefox на одних и тех же парах; B: дерево сверх пар
        def pool(forms):
            k, u = set(), set()
            for f in forms:
                k |= G[f]['k']; u |= {z for z in G[f]['unk'] if vol(z) > 0}
            return k, u
        kf, uf = pool([('pair', 'ff'), ('let', 'ff')]); kc, uc = pool([('pair', 'chr'), ('let', 'chr')])
        kt, ut = pool([('tree', 'sfx_l1'), ('tree', 'sfx_l2'), ('tree', 'pfx_word'), ('tree', 'ifx_word')])
        print(f"   A. буквы и пары после сида: firefox — ключей базы с частотой {len(kf)}, новых с частотой {len(uf)}; chrome — {len(kc)} и {len(uc)}; chrome сверх firefox: {len(kc - kf)} из базы "
              f"(сверх набора {len(kc - kf - inset)}) + {len(uc - uf)} новых; firefox сверх chrome: {len(kf - kc)} + {len(uf - uc)}", flush=True)
        print(f"   B. дерево слов: ключей базы с частотой {len(kt)}, из них сверх набора {len(kt - inset)}, только из пар {len(kt & cx['kp'])}; новых с частотой {len(ut)}, из них нет и у пар (chrome, firefox) {len(ut - uc - uf)}", flush=True)
        export(f'lb2-{slug}', {'build': LIVE_BRIEF2_EN_BUILD, 'seed': seed, 'rows': [[r['exp'], r['form'], r['typed'], r['agent'], r['q'], r['cp'], r['st'], r['fl']] for r in ALL],
                               'kp': sorted(cx['kp']), 'inset': sorted(inset), 'planner': {k: pm[pq(k)] for k in unk_all if pq(k) in pm}, 'ctrl': ctrl, 'full': [full_ff, full_ch]})
        if stop:
            print('   прогон остановлен парсером по сбоям — остальные сиды не шлются', flush=True)
            break
    print(f"ИТОГ: {time.time() - t0:.0f} с", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
