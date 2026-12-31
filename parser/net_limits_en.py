"""
Net Limits EN v0.1 — как Google считает запросы с адреса: по журналам уже сделанных прогонов (ТЗ Andrew 31.12.2026 «сетевые решения
для пропускной способности EN-парсера», вопросы 1, 3, 4, 8).
ТОЛЬКО ЧИТАЕТ журналы запросов (request_log.jsonl.gz, meta.json) и файлы очередей (_batch-*.json). Ничего не шлёт, не пишет и не меняет.
Разделы:
  A  форма предела: для окон от 1 с до часа — сколько запросов адрес прошёл без отказа и сколько было в окне к первому 403;
     окно, где эти два числа не перекрываются, и есть окно счёта; то же для модели «ведро с утечкой»
  B  предел одного соединения: где в соединении приходит 403 и был ли адрес заблокирован незадолго до этого
  C  восстановление: пробы пула из очередей (раз в 5 минут) и время от последнего 403 до первого ответа
  D  чувствительные адреса: время ответа и запросов в секунду против выносливых
  E  ошибка 400: какие формы запроса её дают
  F  время ответа: хвост, таймаут, сбои сети
  G  переключение этапов: простой, хвост и разгон
На экран — только числа; адреса — метками ip01…ip50; тексты запросов и подсказок не печатаются.
"""
import argparse
import calendar
import collections
import glob
import gzip
import json
import os
import re
import time

import numpy as np

from parser.raw_count_en import ROOT, RUNS_ENV, run_dirs

# NET_LIMITS_EN_BUILD = 'net_limits_en_0.1'
# NET_LIMITS_EN_BUILD = 'net_limits_en_0.2'
# NET_LIMITS_EN_BUILD = 'net_limits_en_0.3'
NET_LIMITS_EN_BUILD = 'net_limits_en_0.4'   # v0.4: раздел M — возраст клиента и число его запросов к «отказу соединения»   # v0.2: разделы H–K (уточнение окна, первые секунды быстрых прогонов, восстановление от момента блокировки, 400 по меткам)
SLOW = set(json.load(open(os.path.join(ROOT, 'ops', 'pace_stats_en_job.json'), encoding='utf-8'))['slow_ips'])   # = MISSED_SLOW_IPS
WINS = (1, 2, 5, 10, 20, 30, 60, 120, 300, 600, 750, 900, 1050, 1200, 1500, 1800, 2700, 3600)
OK, F403, F429, F400, ERR, OTHER = 0, 1, 2, 3, 4, 5
LAB, LABX = collections.Counter(), collections.Counter()
pct = lambda a, p: float(np.percentile(a, p)) if len(a) else 0.0


def code_of(s):
    if s in ('ok', 'empty'):
        return OK
    if s == 'http_403':
        return F403
    if s in ('rate_limit', 'http_429'):
        return F429
    if s == 'http_400':
        return F400
    return ERR if s.startswith('error:') else OTHER


def stage_of(agent, typ):
    if agent in ('youtube', 'gws-wiz-serp'):
        return 'chrome'
    return agent + ('+bg' if typ in ('X_BG', 'PBG', 'IBG') else '')


def load():
    """Все журналы запросов → массивы. Время — абсолютное (начало прогона + t_start)."""
    T, E, I, C, R, G = [], [], [], [], [], []
    runs, stages = [], {}
    f400, ftot, errs = collections.Counter(), collections.Counter(), collections.Counter()
    for p in RUNS_ENV:
        for name, d in sorted(run_dirs(p).items()):
            path = os.path.join(d, 'request_log.jsonl.gz')
            m = re.match(r'(\d{8})-(\d{6})', name)
            if not os.path.isfile(path) or not m:
                continue
            try:
                meta = json.load(open(os.path.join(d, 'meta.json'), encoding='utf-8'))
            except Exception:                                                             # noqa: BLE001
                meta = {}
            base = calendar.timegm(time.strptime(m[1] + m[2], '%Y%m%d%H%M%S'))
            ri = len(runs); n0 = len(T)
            with gzip.open(path, 'rt', encoding='utf-8') as f:
                for line in f:
                    try:
                        x = json.loads(line)
                    except ValueError:
                        continue
                    cid = str(x.get('client_id') or '')
                    if not re.fullmatch(r'ip\d\d', cid) or 't_start' not in x:
                        continue
                    s = str(x.get('status') or ''); c = code_of(s); ag = str(x.get('agent') or ''); ty = str(x.get('suffix_type') or '')
                    T.append(base + float(x['t_start'])); E.append(float(x['t_end']) - float(x['t_start'])); I.append(int(cid[2:]) - 1); C.append(c); R.append(ri)
                    G.append(stages.setdefault((ri, stage_of(ag, ty)), len(stages)))
                    form = (p, ag, ty, str(x.get('variant') or '')[:28])
                    if ag in ('safari', 'gws-wiz'):
                        lb = str(x.get('suffix_label') or '')
                        LAB[(ag, 'ds_it' if 'ds_it' in lb else 'ds_sh' if 'ds_sh' in lb else 'ds' if re.search(r'(^|[|_:])ds([|_:]|$)', lb) else 'без ds', c == F400)] += 1
                        if c == F400 and len(LABX) < 4000:
                            LABX[re.sub(r'[^A-Za-z_|:]', '', re.sub(r'(?<![A-Za-z])[a-z](?![A-Za-z])', '', lb))[:40]] += 1
                    ftot[form] += 1
                    if c == F400:
                        f400[form] += 1
                    elif c in (ERR, OTHER, F429):
                        errs[s[:40]] += 1
            prm = meta.get('params') or {}
            runs.append({'p': p, 'name': name[:15], 'n': len(T) - n0, 'pause': prm.get('stage_pause'), 'slow': bool(prm.get('ip_pause')), 'base': base})
    A = {'T': np.array(T), 'E': np.array(E, dtype=np.float32), 'I': np.array(I, dtype=np.int16), 'C': np.array(C, dtype=np.int8), 'R': np.array(R, dtype=np.int16),
         'G': np.array(G, dtype=np.int32)}
    o = np.lexsort((A['T'], A['I']))
    return {k: v[o] for k, v in A.items()}, runs, {v: k for k, v in stages.items()}, f400, ftot, errs


def part_a(A, runs):
    print('A. ФОРМА ПРЕДЕЛА', flush=True)
    ev, clean = [], {w: [] for w in WINS}
    lev_rates = (0.5, 1, 1.5, 2, 2.5, 3, 3.5, 4, 4.25, 4.5, 5, 6)
    lev_clean, lev_ev = {r: [] for r in lev_rates}, {r: [] for r in lev_rates}
    for ip in range(50):
        m = A['I'] == ip
        T, C = A['T'][m], A['C'][m]
        if not len(T):
            continue
        idx = np.arange(len(T))
        bad = np.where((C == F403) | (C == F429))[0]
        nxt = np.full(len(T), np.inf); prv = np.full(len(T), -np.inf)                      # ближайший 403 после и до запроса
        if len(bad):
            k = np.searchsorted(bad, idx); has = k < len(bad); nxt[has] = T[bad[k[has]]]
            k2 = np.searchsorted(bad, idx, side='right') - 1; h2 = k2 >= 0; prv[h2] = T[bad[k2[h2]]]
        firsts = [b for j, b in enumerate(bad) if j == 0 or T[b] - T[bad[j - 1]] > 1800]   # первый 403 после получаса без отказов
        cnt = {w: idx - np.searchsorted(T, T - w, side='left') + 1 for w in WINS}
        lev = {}
        for r in lev_rates:
            y = idx - r * (T - T[0]); lev[r] = y + 1 - np.minimum.accumulate(y)
        for b in firsts:
            after = C[b + 1:b + 21]
            hard = float(np.mean(after == F403)) if len(after) else 0.0
            ev.append({'ip': ip, 'hard': hard, 'c': {w: int(cnt[w][b]) for w in WINS}, 'rps': cnt[60][b] / 60, 'run': int(A['R'][m][b]), 't': T[b]})
            for r in lev_rates:
                lev_ev[r].append((hard, float(lev[r][b])))
        for w in WINS:
            good = (nxt - T > 60) & (T - prv > w) & (T - prv > 1800)
            clean[w].append(int(cnt[w][good].max()) if good.any() else 0)
        for r in lev_rates:
            good = (nxt - T > 60) & (T - prv > 1800)
            lev_clean[r].append(float(lev[r][good].max()) if good.any() else 0.0)
    hard = [e for e in ev if e['hard'] >= 0.5]; soft = [e for e in ev if e['hard'] < 0.5]
    print(f"  событий «первый 403 после получаса без отказов»: {len(ev)}; дальше сплошные отказы (блокировка адреса) — {len(hard)}, дальше адрес работал — {len(soft)}", flush=True)
    print('  окно, с | без отказа прошёл адрес, запросов в окне: медиана по адресам / 90% / максимум | к блокировке в окне было: минимум / 10% / медиана / максимум | блокировок ниже чистого максимума', flush=True)
    for w in WINS:
        c = np.array(clean[w]); h = np.array([e['c'][w] for e in hard]) if hard else np.array([0])
        print(f"  {w:5} | {np.median(c):6.0f} {pct(c, 90):6.0f} {c.max():6.0f} | {h.min():6.0f} {pct(h, 10):6.0f} {np.median(h):6.0f} {h.max():6.0f} | {np.mean(h <= c.max()):.0%}", flush=True)
    print('  ведро с утечкой: утечка запр./с | чистый максимум уровня: медиана / максимум | уровень к блокировке: минимум / 10% / медиана / максимум | блокировок ниже чистого максимума', flush=True)
    for r in lev_rates:
        c = np.array(lev_clean[r]); h = np.array([v for q, v in lev_ev[r] if q >= 0.5]) if hard else np.array([0])
        print(f"  {r:5} | {np.median(c):6.0f} {c.max():6.0f} | {h.min():6.0f} {pct(h, 10):6.0f} {np.median(h):6.0f} {h.max():6.0f} | {np.mean(h <= c.max()):.0%}", flush=True)
    by = collections.defaultdict(list)
    for e in hard:
        by[e['run']].append(e)
    print('  блокировки по прогонам: прогон | адресов | темп адреса к блокировке, запр./с | запросов с начала прогона или за час | через сколько секунд от начала прогона', flush=True)
    for ri, es in sorted(by.items(), key=lambda kv: runs[kv[0]]['base']):
        r = runs[ri]; rp = [e['rps'] for e in es]; n3 = [e['c'][3600] for e in es]; dt = [e['t'] - r['base'] for e in es]
        print(f"    {r['p']} {r['name']} пауза {r['pause']} медленные {'да' if r['slow'] else 'нет'} | {len(es)} (чувствительных {sum(('ip%02d' % (e['ip'] + 1)) in SLOW for e in es)}) | {min(rp):.1f}–{np.median(rp):.1f}–{max(rp):.1f} | "
              f"{min(n3)}–{np.median(n3):.0f}–{max(n3)} | {min(dt):.0f}–{np.median(dt):.0f}–{max(dt):.0f}", flush=True)
    # самый быстрый чистый ход за 20 секунд и за минуту
    for w in (10, 20, 60):
        c = sorted(clean[w], reverse=True)
        print(f"  чистый максимум за {w} с по адресам (сверху вниз): {c[:12]} … медиана {np.median(c):.0f}, минимум {c[-1]}", flush=True)
    return ev


def part_b(A, runs, stages):
    print('B. ПРЕДЕЛ ОДНОГО СОЕДИНЕНИЯ (прогоны без смены соединений — до 06.12.2026 09:00; соединение = этап × адрес)', flush=True)
    lim = calendar.timegm((2026, 12, 6, 9, 0, 0)); rows = []
    for ip in range(50):
        m = A['I'] == ip
        T, C, G, R = A['T'][m], A['C'][m], A['G'][m], A['R'][m]
        bad = T[C == F403]
        for g in np.unique(G):
            s = np.where(G == g)[0]
            if runs[int(R[s[0]])]['base'] >= lim:
                continue
            c = C[s]; b = np.where(c == F403)[0]
            t0 = T[s[0]]; k = np.searchsorted(bad, t0) - 1
            since = (t0 - bad[k]) if k >= 0 else np.inf
            rows.append({'run': int(R[s[0]]), 'n': len(s), 'first': int(b[0]) if len(b) else None, 'since': since, 'dur': T[s[-1]] - t0,
                         'okafter': float(np.mean(c[b[0]:] == OK)) if len(b) else None})
    for nm, f in (('адрес без 403 за последние 3 часа', lambda r: r['since'] > 10800), ('адрес получал 403 за последние 3 часа', lambda r: r['since'] <= 10800)):
        q = [r for r in rows if f(r)]
        big = [r for r in q if r['n'] >= 460]
        cl = [r for r in big if r['first'] is None]
        fi = [r['first'] for r in q if r['first'] is not None]
        near = [x for x in fi if 440 <= x <= 620]
        print(f"  {nm}: соединений {len(q)}; длиннее 460 запросов {len(big)}, из них без 403 — {len(cl)} (самое длинное чистое {max([r['n'] for r in cl], default=0)}); "
              f"первый 403 в соединении: всего {len(fi)}, на 440–620-м запросе {len(near)}; раньше 440: {sum(x < 440 for x in fi)}, позже 620: {sum(x > 620 for x in fi)}", flush=True)
    by = collections.defaultdict(list)
    for r in rows:
        by[r['run']].append(r)
    for ri, q in sorted(by.items(), key=lambda kv: runs[kv[0]]['base']):
        fi = [r['first'] for r in q if r['first'] is not None]
        print(f"    {runs[ri]['p']} {runs[ri]['name']}: соединений {len(q)}, медиана длины {np.median([r['n'] for r in q]):.0f}, с 403 {len(fi)}, на 440–620-м {sum(440 <= x <= 620 for x in fi)}; "
              f"недавно блокированных {sum(r['since'] <= 10800 for r in q)}", flush=True)


def part_c(A, runs):
    print('C. ВОССТАНОВЛЕНИЕ', flush=True)
    seen = 0
    for p, (env, nm) in RUNS_ENV.items():
        for d in dict.fromkeys(x for x in (os.getenv(env), os.path.join('/var/data', nm)) if x and os.path.isdir(x)):
            for path in sorted(glob.glob(os.path.join(d, '_batch-*.json'))):
                try:
                    b = json.load(open(path, encoding='utf-8'))
                except Exception:                                                         # noqa: BLE001
                    continue
                its = b.get('items') or []
                its = list(its.values()) if isinstance(its, dict) else its
                for it in its:
                    pr = (it or {}).get('pool_probes') or []
                    if not any((x.get('blocked') or 0) for x in pr):
                        continue
                    try:
                        ts = [calendar.timegm(time.strptime(x['at'][:19], '%Y-%m-%dT%H:%M:%S')) for x in pr]
                    except Exception:                                                     # noqa: BLE001
                        continue
                    ends = [r['base'] for r in runs if r['base'] <= ts[0]]
                    seen += 1
                    print(f"  {p} {os.path.basename(path)[7:22]}: проба через … мин (заблокировано): " + ', '.join(f"{(t - ts[0]) / 60:.0f}:{x.get('blocked')}" for t, x in zip(ts, pr)) +
                          (f"; последний прогон начат за {(ts[0] - max(ends)) / 60:.0f} мин до первой пробы" if ends else ''), flush=True)
    print(f"  очередей с заблокированным пулом: {seen}", flush=True)
    rec = []
    for ip in range(50):
        m = A['I'] == ip
        T, C = A['T'][m], A['C'][m]
        bad = np.where(C == F403)[0]
        for j, b in enumerate(bad):
            if j + 1 < len(bad) and T[bad[j + 1]] - T[b] < 1800 and not np.any(C[b + 1:bad[j + 1]] == OK):
                continue
            run = 0; k = b
            while k >= 0 and C[k] == F403:
                run += 1; k -= 1
            if run < 5:
                continue
            nx = np.where(C[b + 1:] == OK)[0]
            if len(nx):
                rec.append((T[b + 1 + nx[0]] - T[b]) / 60)
    if rec:
        r = np.array(rec)
        print(f"  после пяти и более 403 подряд: случаев {len(r)}; до первого ответа, мин: минимум {r.min():.1f}, 10% {pct(r, 10):.1f}, 25% {pct(r, 25):.1f}, медиана {np.median(r):.1f}, 75% {pct(r, 75):.1f} (верхняя граница: между прогонами адрес не спрашивали)", flush=True)


def part_d(A, runs):
    print('D. ЧУВСТВИТЕЛЬНЫЕ И ВЫНОСЛИВЫЕ АДРЕСА', flush=True)
    good = A['C'] == OK
    rows = []
    for ip in range(50):
        m = (A['I'] == ip) & good
        e = A['E'][m]
        if len(e):
            rows.append((f'ip{ip + 1:02d}', float(np.median(e)), pct(e, 10), pct(e, 90), pct(e, 99), float(e.mean()), len(e)))
    s = [r for r in rows if r[0] in SLOW]; w = [r for r in rows if r[0] not in SLOW]
    for nm, q in (('чувствительные', s), ('выносливые', w)):
        v = np.array([r[1] for r in q]) * 1000
        print(f"  {nm} ({len(q)}): медиана ответа адреса — от {v.min():.0f} до {v.max():.0f} мс, в середине {np.median(v):.0f} мс", flush=True)
    vs, vw = np.array([r[1] for r in s]), np.array([r[1] for r in w])
    best = min(((np.sum(vs > t) + np.sum(vw <= t)), t) for t in np.unique(np.concatenate([vs, vw])))
    print(f"  граница по времени ответа {best[1] * 1000:.0f} мс делит две группы с {best[0]} ошибками из {len(rows)}", flush=True)
    print('  адреса: метка медиана/90%/99%/среднее, мс: ' + '; '.join(f"{r[0]}{'*' if r[0] in SLOW else ''} {r[1] * 1000:.0f}/{r[3] * 1000:.0f}/{r[4] * 1000:.0f}/{r[5] * 1000:.0f}" for r in rows), flush=True)
    # темп за 15 минут в прогоне, по которому собран список чувствительных
    for ri, r in enumerate(runs):
        if r['p'] == 'suffix' and r['name'].startswith(('20261205-230657', '20261206-125816', '20261205-190714')):
            q = {}
            for ip in range(50):
                m = (A['I'] == ip) & (A['R'] == ri)
                T = A['T'][m]
                if len(T) > 10:
                    k = np.arange(len(T)) - np.searchsorted(T, T - 900) + 1
                    q[f'ip{ip + 1:02d}'] = int(k.max())
            a = np.array([v for k, v in q.items() if k in SLOW]); b = np.array([v for k, v in q.items() if k not in SLOW])
            if len(a) and len(b):
                print(f"  прогон {r['name']} (пауза {r['pause']}): наибольшее число запросов адреса за 15 минут — чувствительные {a.min()}–{np.median(a):.0f}–{a.max()}, выносливые {b.min()}–{np.median(b):.0f}–{b.max()}", flush=True)


def part_e(f400, ftot):
    n = sum(f400.values())
    print(f"E. ОШИБКА 400: всего {n} из {sum(ftot.values())} ({n / max(1, sum(ftot.values())):.2%})", flush=True)
    for f, c in f400.most_common(16):
        print(f"  {'/'.join(f)}: {c} из {ftot[f]} ({c / ftot[f]:.0%})", flush=True)
    ag = collections.Counter(); at = collections.Counter()
    for f, c in f400.items():
        ag[f[1]] += c
    for f, c in ftot.items():
        at[f[1]] += c
    print('  по агентам: ' + ', '.join(f"{a} {ag[a]} из {at[a]}" for a, _ in at.most_common(10)), flush=True)


def part_f(A, errs):
    print('F. ВРЕМЯ ОТВЕТА И СБОИ СЕТИ', flush=True)
    e = A['E'][A['C'] == OK]
    print('  ответ, мс: ' + ', '.join(f"{p}% {pct(e, p) * 1000:.0f}" for p in (10, 25, 50, 75, 90, 95, 98, 99, 99.5, 99.9, 99.95, 99.99)), flush=True)
    print('  дольше порога: ' + ', '.join(f"{t} с — {int(np.sum(e > t))} ({np.mean(e > t):.3%})" for t in (0.5, 0.75, 1, 1.5, 2, 3, 4, 5, 7, 9)), flush=True)
    print('  сбои сети: ' + (', '.join(f"{k} {v}" for k, v in errs.most_common(12)) or 'нет'), flush=True)
    x = A['E'][A['C'] == ERR]
    if len(x):
        print(f"  сколько ждали до сбоя сети, с: медиана {np.median(x):.2f}, 90% {pct(x, 90):.2f}, максимум {x.max():.2f}; дольше 9 с — {int(np.sum(x > 9))}", flush=True)
    sl = (A['C'] == OK) & (A['E'] > 1)
    c = np.bincount(A['I'][sl], minlength=50); o = np.argsort(-c)
    print(f"  ответы дольше 1 с: на пять худших адресов приходится {c[o[:5]].sum() / max(1, c.sum()):.0%} (метки: {', '.join('ip%02d' % (i + 1) for i in o[:5])})", flush=True)


def part_g(A, runs, stages):
    print('G. ПЕРЕКЛЮЧЕНИЕ ЭТАПОВ (прогоны с паузой 0,35)', flush=True)
    o = np.argsort(A['T'], kind='stable'); T, E, G, I = A['T'][o], A['E'][o], A['G'][o], A['I'][o]
    seg = collections.defaultdict(list)
    for g, (ri, nm) in stages.items():
        seg[ri].append(g)
    first_i = {}; res = {'gap': [], 'tail': [], 'lost': [], 'first': [], 'n': []}
    og = np.argsort(G, kind='stable'); cuts = np.searchsorted(G[og], np.arange(len(stages) + 1))
    for ri, gs in seg.items():
        if not runs[ri]['pause'] or float(runs[ri]['pause'][0]) != 0.35:
            continue
        info = []
        for g in gs:
            s = og[cuts[g]:cuts[g + 1]]
            if len(s) < 300:
                continue
            t, e, ip = T[s], E[s], I[s]
            a, b, last = t[0], float((t + e).max()), t[-1]
            lo, hi = a + 0.2 * (last - a), a + 0.8 * (last - a)
            rate = np.sum((t >= lo) & (t < hi)) / max(1e-9, hi - lo)
            _, fi = np.unique(ip, return_index=True)
            info.append((a, b, last, rate, len(s), float(np.median(e[fi]))))
        info.sort()
        for k, (a, b, last, rate, n, f) in enumerate(info):
            res['tail'].append(b - last); res['lost'].append((b - a) - n / max(1e-9, rate)); res['first'].append(f); res['n'].append(n)
            if k and -5 < a - info[k - 1][1] < 60:
                res['gap'].append(a - info[k - 1][1])
    for k, nm in (('gap', 'простой между этапами'), ('tail', 'хвост: от последнего отправленного запроса до конца этапа'), ('lost', 'потеря внутри этапа против ровного хода'), ('first', 'первый запрос на новом соединении')):
        v = np.array(res[k])
        if len(v):
            print(f"  {nm}, с: 10% {pct(v, 10):.2f}, медиана {np.median(v):.2f}, 90% {pct(v, 90):.2f}, максимум {v.max():.2f} (этапов {len(v)})", flush=True)


def blocks_of(A, runs):
    """Блокировки адреса (не соединения): первый 403 после получаса без отказов, дальше отказы идут подряд, счёт за 15 минут не меньше 1500."""
    out = []
    for ip in range(50):
        m = A['I'] == ip
        T, C, R = A['T'][m], A['C'][m], A['R'][m]
        bad = np.where(C == F403)[0]
        for j, b in enumerate(bad):
            if j and T[b] - T[bad[j - 1]] <= 1800:
                continue
            after = C[b:b + 6]
            if len(after) < 5 or np.mean(after == F403) < 0.6:
                continue
            c900 = b - int(np.searchsorted(T, T[b] - 900)) + 1
            if c900 >= 1500:
                out.append({'ip': ip, 't': float(T[b]), 'k': int(b), 'run': int(R[b]), 'c900': c900})
    return out


def part_h(A, runs):
    print('H. ОКНО СЧЁТА, УТОЧНЕНИЕ (только блокировки адреса, без предела соединения)', flush=True)
    bl = blocks_of(A, runs)
    print(f"  блокировок адреса {len(bl)}; запросов за 15 минут к блокировке: минимум {min(b['c900'] for b in bl)}, 5% {pct([b['c900'] for b in bl], 5):.0f}, медиана {np.median([b['c900'] for b in bl]):.0f}, максимум {max(b['c900'] for b in bl)}", flush=True)
    res = []
    per = {}
    for ip in range(50):
        m = A['I'] == ip
        T, C = A['T'][m], A['C'][m]
        bad = np.where(C == F403)[0]
        idx = np.arange(len(T)); nxt = np.full(len(T), np.inf); prv = np.full(len(T), -np.inf)
        if len(bad):
            k = np.searchsorted(bad, idx); has = k < len(bad); nxt[has] = T[bad[k[has]]]
            k2 = np.searchsorted(bad, idx, side='right') - 1; h2 = k2 >= 0; prv[h2] = T[bad[k2[h2]]]
        per[ip] = (T, idx, (nxt - T > 60) & (T - prv > 5400))
    for w in list(range(300, 800, 100)) + list(range(800, 1101, 20)) + [1200, 1500, 1800]:
        cl = {}
        for ip, (T, idx, good) in per.items():
            c = idx - np.searchsorted(T, T - w) + 1
            cl[ip] = int(c[good].max()) if good.any() else 0
        bc = [(b['ip'], b['k'] - int(np.searchsorted(per[b['ip']][0], b['t'] - w)) + 1) for b in bl]
        v = np.array([c for _, c in bc]); mx = max(cl.values())
        own = np.mean([c <= cl[i] for i, c in bc])                                        # блокировка при счёте не выше чистого максимума ЭТОГО ЖЕ адреса
        res.append((w, np.median(list(cl.values())), mx, v.min(), pct(v, 5), np.median(v), np.mean(v <= mx), own))
    print('  окно, с | чистый максимум адреса: медиана / наибольший | к блокировке: минимум / 5% / медиана | блокировок ниже наибольшего чистого | ниже чистого максимума того же адреса', flush=True)
    for r in res:
        print(f"  {r[0]:5} | {r[1]:6.0f} {r[2]:6} | {r[3]:6} {r[4]:6.0f} {r[5]:6.0f} | {r[6]:4.0%} | {r[7]:4.0%}", flush=True)
    by = collections.defaultdict(list)
    for b in bl:
        by[b['run']].append(b)
    for ri, q in sorted(by.items(), key=lambda kv: runs[kv[0]]['base']):
        c = [b['c900'] for b in q]; dt = [b['t'] - runs[ri]['base'] for b in q]
        print(f"    {runs[ri]['p']} {runs[ri]['name']} пауза {runs[ri]['pause']}: блокировок {len(q)}; за 15 минут {min(c)}–{np.median(c):.0f}–{max(c)}; на {min(dt):.0f}–{np.median(dt):.0f}–{max(dt):.0f}-й секунде", flush=True)
    # чистые верхи: сколько адресо-прогонов прошло 15-минутный счёт выше ступеней
    tops = []
    for ip, (T, idx, good) in per.items():
        c = idx - np.searchsorted(T, T - 900) + 1; R = A['R'][A['I'] == ip]
        for ri in np.unique(R):
            g = good & (R == ri)
            if g.any():
                tops.append(int(c[g].max()))
    tops = np.array(tops)
    print('  адресо-прогонов без блокировки со счётом за 15 минут не ниже: ' + ', '.join(f"{x} — {int(np.sum(tops >= x))}" for x in (2500, 3000, 3200, 3400, 3500, 3600, 3700, 3800, 3900)) + f" (всего {len(tops)})", flush=True)
    print('  блокировок со счётом за 15 минут не выше: ' + ', '.join(f"{x} — {sum(b['c900'] <= x for b in bl)}" for x in (2500, 3000, 3200, 3400, 3500, 3600, 3700, 3800, 3900)) + f" (всего {len(bl)})", flush=True)
    return bl


def part_i(A, runs):
    print('I. ПЕРВЫЕ СЕКУНДЫ БЫСТРЫХ ПРОГОНОВ (весь пул)', flush=True)
    print('  прогон, пауза | запросов за первые 10 / 20 / 30 / 60 с | 403 за первые 20 / 60 / 300 с | отдых адресов до прогона, мин (медиана)', flush=True)
    o = np.argsort(A['T'], kind='stable'); T, C, R = A['T'][o], A['C'][o], A['R'][o]
    for ri, r in sorted(enumerate(runs), key=lambda kv: kv[1]['base']):
        ps = r['pause']; fast = (not ps) or float(ps[0]) < 0.34
        if not fast or r['n'] < 3000:
            continue
        s = np.where(R == ri)[0]; t, c = T[s], C[s]; t0 = t[0]
        prev = T[:s[0]]; rest = (t0 - prev[-1]) / 60 if len(prev) else np.inf
        n = lambda w: int(np.sum(t < t0 + w)); f = lambda w: int(np.sum((t < t0 + w) & (c == F403)))
        print(f"    {r['p']} {r['name']} {ps if ps else '0,15 (до v0.9)'} | {n(10)} / {n(20)} / {n(30)} / {n(60)} | {f(20)} / {f(60)} / {f(300)} | {rest:.0f}", flush=True)
    # все прогоны: быстрейшие 20 секунд прогона
    best = []
    for ri, r in enumerate(runs):
        s = np.where(R == ri)[0]
        if len(s) < 3000:
            continue
        t = T[s]; k = np.arange(len(t)) - np.searchsorted(t, t - 20) + 1; j = int(k.argmax()); best.append((int(k[j]), r['name'], r['pause'], int(np.sum(C[s][max(0, j - k[j]):j + 1] == F403))))
    best.sort(reverse=True)
    print('  самые быстрые 20 секунд по прогонам: ' + '; '.join(f"{n} запросов (403 в них {f}; {nm[:8]}, пауза {p})" for n, nm, p, f in best[:8]), flush=True)


def part_j(A, runs, bl):
    print('J. ВОССТАНОВЛЕНИЕ ОТ МОМЕНТА БЛОКИРОВКИ (пробы пула из очередей раз в 5 минут)', flush=True)
    lo_all, hi_all = [], []
    for p, (env, nm) in RUNS_ENV.items():
        for d in dict.fromkeys(x for x in (os.getenv(env), os.path.join('/var/data', nm)) if x and os.path.isdir(x)):
            for path in sorted(glob.glob(os.path.join(d, '_batch-*.json'))):
                try:
                    b = json.load(open(path, encoding='utf-8')); its = b.get('items') or []
                except Exception:                                                         # noqa: BLE001
                    continue
                for it in (list(its.values()) if isinstance(its, dict) else its):
                    pr = (it or {}).get('pool_probes') or []
                    try:
                        ts = [calendar.timegm(time.strptime(x['at'][:19], '%Y-%m-%dT%H:%M:%S')) for x in pr]
                    except Exception:                                                     # noqa: BLE001
                        continue
                    bb = [i for i, x in enumerate(pr) if (x.get('blocked') or 0)]
                    if not bb or bb[-1] + 1 >= len(pr) or (pr[bb[-1] + 1].get('blocked') or 0):
                        continue
                    lastb, free = ts[bb[-1]], ts[bb[-1] + 1]
                    q = [x['t'] for x in bl if 0 < lastb - x['t'] < 3 * 3600]
                    if not q:
                        continue
                    q.sort(); near = [x for x in q if q[-1] - x < 1500]
                    lo, hi = (lastb - max(near)) / 60, (free - min(near)) / 60
                    lo2 = (lastb - np.median(near)) / 60; hi2 = (free - np.median(near)) / 60
                    lo_all.append(lo2); hi_all.append(hi2)
                    print(f"    {p} {os.path.basename(path)[7:22]}: блокировок перед пробами {len(near)}; ещё заблокирован через {lo2:.0f} мин после блокировки, свободен через {hi2:.0f} мин (крайние {lo:.0f}–{hi:.0f})", flush=True)
    if lo_all:
        print(f"  восстановление: не раньше {np.median(lo_all):.0f} мин и не позже {np.median(hi_all):.0f} мин (медианы), случаев {len(lo_all)}", flush=True)


def part_l(A, runs, bl):
    print('L. ДРУГИЕ СЧЁТЧИКИ: час, сутки, подсеть (предложения консилиума)', flush=True)
    day = {}
    for ip in range(50):
        m = A['I'] == ip
        T, C = A['T'][m], A['C'][m]
        bad = T[C == F403]
        for w in (3600, 6 * 3600, 24 * 3600):
            idx = np.arange(len(T)); c = idx - np.searchsorted(T, T - w) + 1
            nb = np.searchsorted(bad, T, side='right') - np.searchsorted(bad, T - w)       # 403 внутри окна
            k = np.searchsorted(bad, T); nx = np.where(k < len(bad), bad[np.minimum(k, max(0, len(bad) - 1))] if len(bad) else np.inf, np.inf)
            good = (nb == 0) & (nx - T > 300)
            day.setdefault(w, []).append(int(c[good].max()) if good.any() else 0)
    for w, v in day.items():
        print(f"  за {w // 3600} ч без единого 403 адрес проходил: медиана по адресам {np.median(v):.0f}, наибольшее {max(v)}, наименьшее {min(v)}", flush=True)
    print('  одна подсеть /24 (метки): сколько запросов за 15 минут прошла вся группа без 403 у её адресов', flush=True)
    for grp in ((14, 26, 38), (5, 6), (8, 33), (10, 23)):
        m = np.isin(A['I'], [g - 1 for g in grp]); o = np.argsort(A['T'][m], kind='stable'); T, C = A['T'][m][o], A['C'][m][o]
        bad = T[C == F403]; idx = np.arange(len(T)); c = idx - np.searchsorted(T, T - 900) + 1
        k = np.searchsorted(bad, T); k0 = np.searchsorted(bad, T - 900)
        nx = np.where(k < len(bad), bad[np.minimum(k, max(0, len(bad) - 1))] if len(bad) else np.inf, np.inf)
        good = (k == k0) & (nx - T > 120)
        own = [(b['ip'] + 1, b['c900'], runs[b['run']]['name'][:8]) for b in bl if b['ip'] + 1 in grp]
        print(f"    {', '.join('ip%02d' % g for g in grp)}: {int(c[good].max()) if good.any() else 0}; собственный счёт адресов к их блокировкам: {', '.join(f'ip{a:02d} {n}' for a, n, _ in own) or 'блокировок не было'}", flush=True)
    by = collections.defaultdict(list)
    for b in bl:
        by[b['run']].append(b['t'])
    for ri, ts in by.items():
        if len(ts) > 4:
            ts = sorted(ts); print(f"    {runs[ri]['name']}: {len(ts)} адресов блокировались не разом, а в течение {ts[-1] - ts[0]:.0f} с", flush=True)
    # доля блокировок и чистых адресо-прогонов ниже ступеней: выбор потолка
    print('  потолок за 15 минут → блокировок ниже него: ' + ', '.join(f"{x} — {sum(b['c900'] <= x for b in bl)}" for x in (2000, 2200, 2400, 2600, 2800, 3000, 3100)) + f" (всего {len(bl)})", flush=True)
    e = A['E'][A['C'] == ERR]
    print(f"  сбоев сети на миллион запросов: {len(e) / len(A['T']) * 1e6:.0f}; ждали в сумме {e.sum():.0f} с", flush=True)
    ce = np.bincount(A['I'][A['C'] == ERR], minlength=50); o = np.argsort(-ce)[:8]
    print('  сбои сети по адресам: ' + ', '.join(f"ip{i + 1:02d} {ce[i]}" for i in o) + f" (всего {ce.sum()})", flush=True)
    # подряд ли идут сбои одного адреса
    runs5 = 0
    for ip in range(50):
        c = (A['C'][A['I'] == ip] == ERR).astype(int); k = 0
        for v in c[np.maximum(0, np.where(c)[0])] if False else c.tolist():
            k = k + 1 if v else 0
            if k == 5:
                runs5 += 1
    print(f"  случаев «пять сбоев сети подряд на адресе»: {runs5}", flush=True)


def part_m(A, runs):
    print('M. ОТКАЗ НА 440–620-М ЗАПРОСЕ: ВОЗРАСТ КЛИЕНТА ИЛИ ЧИСЛО ЗАПРОСОВ (прогоны без смены клиента, один клиент = этап × адрес)', flush=True)
    lim = calendar.timegm((2026, 12, 6, 9, 0, 0)); R = []
    for ip in range(50):
        m = A['I'] == ip
        T, C, G, Q = A['T'][m], A['C'][m], A['G'][m], A['R'][m]
        for g in np.unique(G):
            s = np.where(G == g)[0]
            if runs[int(Q[s[0]])]['base'] >= lim or len(s) < 100:
                continue
            c = C[s]; b = np.where(c == F403)[0]; t0 = T[s[0]]
            full = b[0] - int(np.searchsorted(T, T[s[b[0]]] - 900)) + s[0] if len(b) else 0
            c900 = int(s[b[0]] - np.searchsorted(T, T[s[b[0]]] - 900) + 1) if len(b) else 0
            R.append({'ip': ip, 'fast': ('ip%02d' % (ip + 1)) in SLOW, 'run': int(Q[s[0]]), 'n': int(b[0]) + 1 if len(b) else len(s), 'age': float(T[s[b[0]]] - t0) if len(b) else float(T[s[-1]] - t0),
                      'hit': bool(len(b)), 'c900': c900, 'rps': len(s) / max(1.0, float(T[s[-1]] - t0))})
    hit = [r for r in R if r['hit'] and r['c900'] < 2800]                                  # отказ не из-за счёта за 15 минут
    for nm, f in (('быстрые (европейские)', True), ('медленные (американские)', False)):
        h = [r for r in hit if r['fast'] is f]; ok = [r for r in R if not r['hit'] and r['fast'] is f]
        if h:
            print(f"  {nm}: отказов {len(h)}; возраст клиента к отказу, с: 5% {pct([r['age'] for r in h], 5):.0f}, медиана {np.median([r['age'] for r in h]):.0f}, 95% {pct([r['age'] for r in h], 95):.0f}; "
                  f"номер запроса: 5% {pct([r['n'] for r in h], 5):.0f}, медиана {np.median([r['n'] for r in h]):.0f}, 95% {pct([r['n'] for r in h], 95):.0f}", flush=True)
        else:
            print(f"  {nm}: отказов нет", flush=True)
        print(f"    без отказа: клиентов {len(ok)}, из них старше 150 с — {sum(r['age'] > 150 for r in ok)}, старше 180 с — {sum(r['age'] > 180 for r in ok)}, старше 200 с — {sum(r['age'] > 200 for r in ok)}; больше 500 запросов — {sum(r['n'] > 500 for r in ok)}", flush=True)
    by = collections.defaultdict(list)
    for r in R:
        by[r['run']].append(r)
    for ri, q in sorted(by.items(), key=lambda kv: runs[kv[0]]['base']):
        h = [r for r in q if r['hit'] and r['c900'] < 2800]
        print(f"    {runs[ri]['name']} пауза {runs[ri]['pause']}: клиентов {len(q)}, отказов {len(h)}" + (f"; возраст {pct([r['age'] for r in h], 10):.0f}–{np.median([r['age'] for r in h]):.0f}–{pct([r['age'] for r in h], 90):.0f} с, запрос № {pct([r['n'] for r in h], 10):.0f}–{np.median([r['n'] for r in h]):.0f}–{pct([r['n'] for r in h], 90):.0f}, "
              f"темп {np.median([r['rps'] for r in h]):.1f}/с, быстрых адресов {sum(r['fast'] for r in h)}" if h else ''), flush=True)


def part_k():
    print('K. ОШИБКА 400 У SAFARI И GWS-WIZ: есть ли в метке запроса ds', flush=True)
    for ag in ('safari', 'gws-wiz'):
        for tag in ('ds_it', 'ds_sh', 'ds', 'без ds'):
            a, b = LAB[(ag, tag, True)], LAB[(ag, tag, False)]
            if a + b:
                print(f"  {ag} {tag}: 400 — {a}, остальные — {b}", flush=True)
    print('  частые метки с 400: ' + ', '.join(f"{k} {v}" for k, v in LABX.most_common(12)), flush=True)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--parts', default='hijk'); pa = ap.parse_args(argv)
    t0 = time.time()
    A, runs, stages, f400, ftot, errs = load()
    print(f"{NET_LIMITS_EN_BUILD}; прогонов с журналом {len(runs)}, запросов {len(A['T'])}; чтение {time.time() - t0:.0f} с", flush=True)
    if 'h' in pa.parts:                                                                   # v0.2: уточнения; разделы A–G — по --parts all
        bl = []
        try:
            bl = part_h(A, runs)
        except Exception as e:                                                            # noqa: BLE001
            print(f"  раздел H: ошибка {type(e).__name__}: {str(e)[:160]}", flush=True)
        for fn, args in (((part_m, (A, runs)),) if 'm' in pa.parts else ((part_l, (A, runs, bl)),) if 'l' in pa.parts else ((part_i, (A, runs)), (part_j, (A, runs, bl)), (part_k, ()))):   # v0.3: --parts hl — только раздел L
            try:
                fn(*args)
            except Exception as e:                                                        # noqa: BLE001
                print(f"  раздел {fn.__name__}: ошибка {type(e).__name__}: {str(e)[:160]}", flush=True)
        print(f"ИТОГ: {time.time() - t0:.0f} с", flush=True)
        return 0
    for fn, args in ((part_a, (A, runs)), (part_b, (A, runs, stages)), (part_c, (A, runs)), (part_d, (A, runs)), (part_e, (f400, ftot)), (part_f, (A, errs)), (part_g, (A, runs, stages))):
        try:
            fn(*args)
        except Exception as e:                                                            # noqa: BLE001
            print(f"  раздел {fn.__name__}: ошибка {type(e).__name__}: {str(e)[:160]}", flush=True)
    print(f"ИТОГ: {time.time() - t0:.0f} с", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
