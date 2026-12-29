"""
Live Brief EN v0.1 — живая проверка предложений брифа, которых нет в исследовательской карте (Andrew 29.12.2026, 05:50: «бери все
предложения, ничего не отбрасывай и все тестируй по одному»; 06:03: «делай с платными шагами… нужно проверить все теории до конца»).
ОТДЕЛЬНЫЙ запуск: карты, парсеры, фильтры и сервис не меняются; отправка — MissedParserEN без изменений (пул адресов, проверенный темп,
остановка по сбоям), подменяется только список запросов. Платных запросов нет (только подсказки Google).

Опыты на каждом сиде задания (все — на неизменённых картах, запросы помечены и в общий набор не попадают):
  ctrl    контроль: те же запросы, что в трассах (буквы после сида; пары после сида, перед сидом, между словами) — сколько ключей
          трасс Google отдаёт сегодня (без этого новые приёмы не с чем сравнивать);
  chr     пары после сида у chrome (в карте они есть только у firefox) — DeepSeek 1.2, GPT astra 9;
  cli     клиенты psy-ab и toolbar — ChatGPT 10, 11;
  par     параметры gs_ri, gs_rn, psi, xssi и pq=сид у gws-wiz на «сид + буква» — ChatGPT 13, Gemini 2.2, hydrogen 2.3;
  host    другие адреса подсказок (google.ie, google.co.uk, suggestqueries, clients1) — ChatGPT 12, GPT astra 15;
  cpin    курсор внутри правильно написанного слова, с буквой и без — GPT astra 12, DeepSeek C, Gemini 2.1, ChatGPT 16, Grok 2.2;
  trunc   обрезка слова с курсором в точке обрезки + буква — GPT astra 14;
  wild    звёздочка внутри обрезанного слова — DeepSeek 2.2;
  mod     слова best / cheap / vs / near, которых нет в карте — Gemini 2.3;
  tree    «дерево слов»: сид + слово, уже встречавшееся в подсказках сида, + пробел (после сида, перед сидом, между словами) —
          Perplexity (дерево следующих слов), GPT astra 3;
  rec     повторный обход 10 самых длинных найденных подсказок буквами a–z — Grok (ограниченная рекурсия);
  rctx    правый контекст: «сид ␣␣ хвост» и «сид * хвост» с курсором в пропуске — GPT astra 11.
По каждому опыту считается: сколько запросов, сколько подсказок, сколько ключей с частотой из чистой базы, из них ключей, которые
в наборе приходят только из пар букв / только из «изменённое слово + буква», сколько ключей с частотой сверх набора и сколько подсказок,
которых нет в чистой базе совсем. На экран — только числа; подсказки — зашифрованной выгрузкой.
"""
import argparse
import asyncio
import collections
import gzip
import html
import json
import os
import re
import time

import httpx

from parser.clean_links_en import clean_keys
from parser.deep_prefix_en import ROOT, MapGen, busy
from parser.links_en import coarse
from parser.merge_en import canon
from parser.missed_generator_en import MissedQueryEN
from parser.missed_parser_en import MissedParserEN
from parser.pair_skip_en import cpn
from parser.planner_deep_en import export                                                 # выгрузка ключом опытов
from parser.raw_count_en import RUNS_ENV, run_dirs, slug_of
from parser.skip_sim_en import AGENTS, hh, seed_runs

LIVE_BRIEF_EN_BUILD = 'live_brief_en_0.1'
PAIR_BLOCKS = ('IBG', 'PBG', 'X_BG')
MUTL = ('M_E', 'MS_E', 'MP_E', 'IM_E', 'PM_E')
ABC = 'abcdefghijklmnopqrstuvwxyz'
L8 = 'abcdmpst'
L10 = 'abcdempstw'
HOSTS = {'google.ie': 'https://www.google.ie/complete/search', 'google.co.uk': 'https://www.google.co.uk/complete/search',
         'suggestqueries': 'https://suggestqueries.google.com/complete/search', 'clients1': 'https://clients1.google.com/complete/search'}

_orig_get = httpx.AsyncClient.get


RAW = {}                                                                                  # сырые ответы клиентов с другим форматом (psy-ab — свой JSON, toolbar — XML)


async def _get(self, url, *a, params=None, **kw):
    """Другой адрес подсказок для опыта host: адрес передан служебным параметром _host и в запрос не уходит. Только в этом процессе.
    Ответы клиентов psy-ab и toolbar запоминаются как есть: их формат парсер не разбирает."""
    if params and '_host' in params:
        params = dict(params)
        url = params.pop('_host')
    resp = await _orig_get(self, url, *a, params=params, **kw)
    try:
        if params and params.get('client') in ('psy-ab', 'toolbar'):
            RAW[(str(params.get('client')), str(params.get('q')).lower())] = (resp.status_code, resp.text[:20000])
    except Exception:                                                                     # noqa: BLE001
        pass
    return resp


def parse_raw(client, text):
    """Сырой ответ psy-ab / toolbar → список подсказок."""
    out = []
    try:
        if client == 'toolbar':
            out = [html.unescape(x) for x in re.findall(r'<suggestion data="([^"]*)"', text)]
        else:
            d = json.loads(text[text.index('['):])
            for it in (d[1] if isinstance(d, list) and len(d) > 1 and isinstance(d[1], list) else []):
                x = it[0] if isinstance(it, (list, tuple)) and it else it
                if isinstance(x, str):
                    out.append(html.unescape(re.sub(r'<[^>]+>', '', x)))
    except Exception:                                                                     # noqa: BLE001
        return None
    return [x.strip().lower() for x in out if x and x.strip()]


def Q(query, typed, exp, form, cp, agent='chrome', client=None, params=None):
    return MissedQueryEN(query=query, suffix_val=typed, suffix_label=f"lb|{exp}|{form}|{typed}", suffix_type="LB", priority=1, markers=["live_brief"],
                         cp_override=cp, variant=form, agents=(agent,), seed_variant=form, morph_kind=exp, client_override=client,
                         extra_params=params, side="sfx", variant_text="", cp_tag=f"cp{cp}")


def context(seed, runs, fold, ids, fset):
    """Трассы набора сида → покрытие по группам, слова на местах пар, прежние ответы контрольных запросов, длинные подсказки, хвосты."""
    st_memo = {}
    cov = {'пары': set(), 'поломки': set(), 'остальное': set()}
    S = seed.lower(); st = S.split(); L = len(st)
    words = {'sfx': collections.Counter(), 'pfx': collections.Counter(), 'ifx': collections.Counter()}
    old, pair_keys = {}, collections.Counter()
    longs, tails = collections.Counter(), collections.Counter()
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
                blk = str(t.get('suffix_type') or '')
                key = (p, agent, blk, str(t.get('structure') or ''), str(t.get('cp_tag') or ''))
                name = st_memo.get(key)
                if name is None:
                    name = st_memo[key] = coarse('\t'.join(key + ('',)))
                if name not in fold:
                    continue
                grp = 'пары' if blk in PAIR_BLOCKS else 'поломки' if blk in MUTL else 'остальное'
                res = [str(x).lower() for x in (t.get('results') or ())]
                v = str(t.get('suffix_val') or '').lower()
                q = str(t.get('query_sent') or '').lower()
                kk = set()
                for kw in res:
                    i = ids.get(canon(kw), -1)
                    if i in fset:
                        kk.add(i)
                cov[grp] |= kk
                if grp == 'пары' or (len(v) == 1 and v.isalpha() and q == f'{S} {v}'):
                    old[(agent, q, cpn(q, t.get('cp_override')))] = res
                    if grp == 'пары' and blk == 'X_BG':
                        pair_keys[v[:1]] += len(kk)
                if grp != 'остальное':
                    continue
                for kw in res:
                    w = kw.split()
                    if len(w) <= L:
                        continue
                    if w[:L] == st:
                        words['sfx'][w[L]] += 1
                        if len(w) >= L + 2:
                            longs[kw] += 1
                        if len(w) >= L + 3:
                            tails[' '.join(w[-2:])] += 1
                        if len(w) >= L + 2:
                            tails[w[-1]] += 1
                    if w[-L:] == st:
                        words['pfx'][w[-L - 1]] += 1
                    if L > 1 and w[:1] == st[:1] and w[2:L + 1] == st[1:]:
                        words['ifx'][w[1]] += 1
    only = lambda g: cov[g] - set().union(*(cov[x] for x in cov if x != g))
    return {'cov': cov, 'kp': only('пары'), 'km': only('поломки'), 'words': words, 'old': old, 'pair_keys': pair_keys, 'longs': longs, 'tails': tails}


def plan(seed, cx):
    """→ список запросов опытов по сиду."""
    S = seed.lower(); W = S.split(); n = len(S); qs = []
    full = [a for a, _ in cx['pair_keys'].most_common()] or list('acst')
    l4 = full[:4]; l2 = full[:2]
    # ctrl
    for a in ABC:
        qs.append(Q(f'{S} {a}', a, 'ctrl', 'letter_ff', -1, 'firefox'))
    for a in l4:
        for b in ABC:
            qs.append(Q(f'{S} {a}{b}', a + b, 'ctrl', 'sfx_ff', -1, 'firefox'))
    for a in l2:
        for b in ABC:
            qs.append(Q(f'{a}{b} {S}', a + b, 'ctrl', 'pfx_chr', 2))
            if len(W) > 1:
                q = f'{W[0]} {a}{b} ' + ' '.join(W[1:])
                qs.append(Q(q, a + b, 'ctrl', 'ifx_chr', len(W[0]) + 3))
    # chr: пары после сида у chrome
    for a in l4:
        for b in ABC:
            q = f'{S} {a}{b}'
            qs.append(Q(q, a + b, 'chr', 'sfx_chr_end', len(q)))
    for a in ABC:
        q = f'{S} {a}'
        qs.append(Q(q, a, 'chr', 'letter_chr_end', len(q)))
    # cli: psy-ab, toolbar
    for a in ABC:
        q = f'{S} {a}'
        qs.append(Q(q, a, 'cli', 'psyab_letter', len(q), client='psy-ab'))
        qs.append(Q(q, a, 'cli', 'toolbar_letter', len(q), client='toolbar'))
    for a in l2:
        for b in ABC:
            q = f'{S} {a}{b}'
            qs.append(Q(q, a + b, 'cli', 'psyab_pair', len(q), client='psy-ab'))
    # par: параметры
    for a in L10:
        q = f'{S} {a}'
        for form, prm in (('gs_ri', {'gs_ri': 'chrome-ext-ansg'}), ('gs_rn', {'gs_rn': '42'}), ('psi', {'psi': '1'}), ('xssi', {'xssi': 't'})):
            qs.append(Q(q, a, 'par', form, len(q), params=prm))
    for a in ABC:
        q = f'{S} {a}'
        qs.append(Q(q, a, 'par', 'pq_gwswiz', len(q), client='gws-wiz', params={'pq': S}))
    # host: другие адреса
    for a in L10:
        q = f'{S} {a}'
        for form, url in HOSTS.items():
            qs.append(Q(q, a, 'host', form, len(q), params={'_host': url}))
    # cpin: курсор внутри слова
    ws = sorted(range(len(W)), key=lambda i: -len(W[i]))[:2]
    cps = []
    for i in ws:
        b = len(' '.join(W[:i])) + (1 if i else 0); m = len(W[i])
        if m >= 4:
            cps += [(f'w{i + 1}_1', b + 1), (f'w{i + 1}_mid', b + m // 2), (f'w{i + 1}_pen', b + m - 1)]
    for tag, cp in cps:
        qs.append(Q(S, '', 'cpin', f'bare_{tag}', cp))
        for a in L8:
            qs.append(Q(f'{S} {a}', a, 'cpin', f'let_{tag}', cp))
    for a in L8:
        qs.append(Q(f'{S} {a}', a, 'cpin', 'let_before_space', n))
        qs.append(Q(f'{S} {a}', a, 'cpin', 'let_before_letter', n + 1))
    # trunc: обрезка с курсором в точке обрезки
    def cut(i, k):
        w = W[i][:-k]
        return ' '.join(W[:i] + [w] + W[i + 1:]), len(' '.join(W[:i] + [w]))
    tr = [(f'last-{k}', cut(len(W) - 1, k)) for k in (1, 2, 3) if len(W[-1]) - k >= 3]
    if len(W) > 1 and len(W[0]) >= 4:
        tr.append(('first-1', cut(0, 1)))
    for tag, (ts, cp) in tr:
        for a in L8:
            qs.append(Q(f'{ts} {a}', a, 'trunc', tag, cp))
    # wild: звёздочка внутри обрезанного слова
    for i in ws:
        if len(W[i]) < 5:
            continue
        h = W[i][:max(3, len(W[i]) // 2)]; b = len(' '.join(W[:i])) + (1 if i else 0)
        q = ' '.join(W[:i] + [h + '*'] + W[i + 1:])
        qs.append(Q(q, '*', 'wild', f'w{i + 1}_before_star', b + len(h)))
        qs.append(Q(q, '*', 'wild', f'w{i + 1}_after_star', b + len(h) + 1))
        qs.append(Q(q, '*', 'wild', f'w{i + 1}_ff', -1, 'firefox'))
    # mod: слова, которых нет в карте
    for w in ('best', 'cheap'):
        q = f'{w} {S}'; qs.append(Q(q, w, 'mod', f'{w}_before', len(q)))
        q = f'{S} {w}'; qs.append(Q(q, w, 'mod', f'{w}_after', len(q)))
    for w in ('vs', 'near'):
        q = f'{S} {w} '; qs.append(Q(q, w, 'mod', f'{w}_space', len(q)))
    # tree: дерево слов
    q = f'{S} '
    qs.append(Q(q, '', 'tree', 'l1_chr', len(q))); qs.append(Q(q, '', 'tree', 'l1_ff', -1, 'firefox'))
    skip = set(W)
    for w, _ in [x for x in cx['words']['sfx'].most_common() if x[0] not in skip][:150]:
        q = f'{S} {w} '
        qs.append(Q(q, w, 'tree', 'sfx_chr', len(q)))
    for w, _ in [x for x in cx['words']['sfx'].most_common() if x[0] not in skip][:60]:
        qs.append(Q(f'{S} {w} ', w, 'tree', 'sfx_ff', -1, 'firefox'))
    for w, _ in [x for x in cx['words']['pfx'].most_common() if x[0] not in skip][:60]:
        qs.append(Q(f'{w} {S}', w, 'tree', 'pfx_word', len(w)))
        qs.append(Q(f'{w}  {S}', w, 'tree', 'pfx_gap', len(w) + 1))
    if len(W) > 1:
        for w, _ in [x for x in cx['words']['ifx'].most_common() if x[0] not in skip][:60]:
            q = f'{W[0]} {w} ' + ' '.join(W[1:])
            qs.append(Q(q, w, 'tree', 'ifx_word', len(W[0]) + 1 + len(w)))
    # rec: повторный обход длинных подсказок
    longs = sorted(cx['longs'], key=lambda k: (-len(k.split()), -cx['longs'][k], k))[:10]
    for j, k in enumerate(longs):
        for a in ABC:
            qs.append(Q(f'{k} {a}', a, 'rec', f'k{j}', -1, 'firefox'))
    # rctx: правый контекст
    for j, (tl, _) in enumerate(cx['tails'].most_common(3)):
        q = f'{S}  {tl}'; qs.append(Q(q, tl, 'rctx', f'gap{j}', n + 1))
        q = f'{S} * {tl}'; qs.append(Q(q, tl, 'rctx', f'star{j}', n + 2))
    seen, out = set(), []
    for x in qs:                                                                          # один и тот же запрос (агент, клиент, текст, курсор, параметры) — один раз
        k = (x.agents, x.client_override, x.query, x.cp_override, tuple(sorted((x.extra_params or {}).items())), x.suffix_label.split('|')[1])
        if k not in seen:
            seen.add(k); out.append(x)
    return out


def country_of(seed, table, dirs):
    for r in table[seed]:
        p, _, name = r.partition('=')
        d = dirs.get(p, {}).get(name)
        if d and os.path.isfile(os.path.join(d, 'meta.json')):
            try:
                prm = json.load(open(os.path.join(d, 'meta.json'), encoding='utf-8')).get('params') or {}
                return str(prm.get('country') or 'ie'), str(prm.get('language') or 'en'), prm.get('city')
            except Exception:                                                             # noqa: BLE001
                pass
    return 'ie', 'en', None


async def send(seed, qs, country, language, city, tempo):
    p = MissedParserEN(); p.generator = MapGen(seed, qs)
    return await p.parse(seed, country=country, language=language, city=city, include_experiments=False, include_human=False, include_mobile=False,
                         include_extra_agents=False, **tempo)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--dry', action='store_true')
    a = ap.parse_args(argv)
    ld = lambda nm: json.load(open(os.path.join(ROOT, 'ops', nm), encoding='utf-8'))
    table, job, lj, t0 = ld('chain_en_seeds.json')['seeds'], ld('skip_sim_en_job.json'), ld('live_brief_en_job.json'), time.time()
    if busy():
        print('идёт прогон EN-парсеров — останов'); return 1
    from parser.missed_endpoint_en import _proven_tempo
    tempo = _proven_tempo()
    dirs = {p: run_dirs(p) for p in RUNS_ENV}
    httpx.AsyncClient.get = _get
    print(f"{LIVE_BRIEF_EN_BUILD}; сидов {len(lj['seeds'])}; темп {tempo.get('stage_pause')}", flush=True)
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
        qs = plan(seed, cx)
        country, language, city = country_of(seed, table, dirs)
        byexp = collections.Counter(q.suffix_label.split('|')[1] for q in qs)
        print(f"== {slug} ({tag}; страна {country}, язык {language}): в наборе ключей с частотой {len(inset)}, только из пар {len(cx['kp'])}, только из поломок {len(cx['km'])}; "
              f"запросов опыта {len(qs)}: {dict(byexp)}; {time.time() - t0:.0f} с", flush=True)
        if a.dry:
            continue
        # три отдельные отправки: основные опыты; параметры и адреса; клиенты с другим форматом ответа (их сбои разбора не должны остановить остальное)
        exp_of = lambda x: x.suffix_label.split('|')[1]
        parts = [('основные', [x for x in qs if exp_of(x) not in ('par', 'host', 'cli')]), ('параметры и адреса', [x for x in qs if exp_of(x) in ('par', 'host')]),
                 ('клиенты', [x for x in qs if exp_of(x) == 'cli'])]
        trace, stop = [], None
        RAW.clear()
        for pname, part in parts:
            if not part:
                continue
            try:
                pr = asyncio.run(send(seed, part, country, language, city, tempo))
            except Exception as e:                                                        # noqa: BLE001
                print(f"   отправка «{pname}»: ошибка {type(e).__name__}", flush=True)
                if pname == 'основные':
                    stop = f'ошибка {type(e).__name__}'
                    break
                continue
            st1 = ((pr.health or {}).get('sequential') or {}).get('aborted')
            trace.extend(pr.trace)
            print(f"   отправка «{pname}»: запросов {len(part)}, строк трассы {len(pr.trace)}, остановка {st1}; {time.time() - t0:.0f} с", flush=True)
            if st1 and pname == 'основные':
                stop = st1
                break
        rows, R = [], collections.defaultdict(lambda: collections.Counter())
        K = collections.defaultdict(set); KF = collections.defaultdict(set); UNK = collections.defaultdict(set)
        new_ctrl = {}
        for (cl, q), (code, text) in sorted(RAW.items()):                                 # psy-ab и toolbar: свой разбор сырого ответа
            res = parse_raw(cl, text)
            trace.append({'suffix_label': f"lb|raw|{cl}|{q.rsplit(' ', 1)[-1]}", 'results': res or [], 'status': ('ok' if res else 'empty') if res is not None else f'parse_error_{code}',
                          'query_sent': q, 'agent': cl, 'cp_override': None})
        for t in trace:
            lab = str(t.get('suffix_label') or '')
            if not lab.startswith('lb|'):
                continue
            _, exp, form, typed = lab.split('|', 3)
            res = [str(x).lower() for x in (t.get('results') or [])]
            stt = str(t.get('status') or ''); q = str(t.get('query_sent') or '').lower(); agent = str(t.get('agent') or '')
            cp = t.get('cp_override')
            flags = []
            for kw in res:
                i = ids.get(canon(kw), -1)
                flags.append([kw, i, 1 if i in fset else 0])
                g = (exp, form)
                if i in fset:
                    KF[g].add(i)
                elif i < 0:
                    UNK[g].add(kw)
                K[g].add(kw)
            r = R[(exp, form)]
            r['запросов'] += 1; r['ok'] += stt == 'ok'; r['пусто'] += stt == 'empty'; r['сбой'] += stt not in ('ok', 'empty'); r['подсказок'] += len(res)
            rows.append([exp, form, typed, agent, q, cp, stt, flags, [m[:2] if isinstance(m, (list, tuple)) else None for m in (t.get('meta') or [])]])
            if exp == 'ctrl':
                new_ctrl[(agent, q, cpn(q, cp))] = (res, stt)
        print(f"   отправлено строк опыта {len(rows)}; остановка {stop}; {time.time() - t0:.0f} с", flush=True)
        for g in sorted(R):
            r, kf = R[g], KF[g]
            print(f"   {g[0]:6} {g[1]:18} запросов {r['запросов']:4} (ok {r['ok']:4}, пусто {r['пусто']:3}, сбой {r['сбой']:3}); подсказок на запрос {r['подсказок'] / max(1, r['запросов']):5.1f}; "
                  f"разных {len(K[g]):5}; ключей с частотой {len(kf):4}: из них только из пар {len(kf & cx['kp']):4}, только из поломок {len(kf & cx['km']):3}, сверх набора {len(kf - inset):3}; "
                  f"подсказок вне чистой базы {len(UNK[g]):5}", flush=True)
        # контроль: сколько прежних ответов повторилось
        c = collections.Counter()
        for k, (res, stt) in new_ctrl.items():
            o = cx['old'].get(k)
            if o is None or stt not in ('ok', 'empty'):
                c['нет прежнего ответа или сбой'] += 1; continue
            so, sn = set(o), set(res)
            c['запросов'] += 1; c['прежних подсказок'] += len(so); c['из них пришло снова'] += len(so & sn); c['новых подсказок'] += len(sn - so); c['ответ совпал полностью'] += so == sn
            fo = {ids.get(canon(x), -1) for x in so} & fset; fn = {ids.get(canon(x), -1) for x in sn} & fset
            c['прежних ключей с частотой'] += len(fo); c['из них пришло снова (ключи)'] += len(fo & fn)
        print(f"   КОНТРОЛЬ (те же запросы, что в трассах): {dict(c)}", flush=True)
        export(f'lb-{slug}', {'build': LIVE_BRIEF_EN_BUILD, 'seed': seed, 'country': country, 'rows': rows, 'kp': sorted(cx['kp']), 'km': sorted(cx['km']), 'inset': sorted(inset),
                              'old': [[k[0], k[1], k[2], v] for k, v in cx['old'].items() if k in new_ctrl], 'stop': stop})
        if stop:
            print('   прогон остановлен парсером по сбоям — остальные сиды не шлются', flush=True)
            break
    print(f"ИТОГ: {time.time() - t0:.0f} с", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
