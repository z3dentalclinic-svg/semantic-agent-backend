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

NET_LIMITS_EN_BUILD = 'net_limits_en_0.1'
SLOW = set(json.load(open(os.path.join(ROOT, 'ops', 'pace_stats_en_job.json'), encoding='utf-8'))['slow_ips'])   # = MISSED_SLOW_IPS
WINS = (1, 2, 5, 10, 20, 30, 60, 120, 300, 600, 750, 900, 1050, 1200, 1500, 1800, 2700, 3600)
OK, F403, F429, F400, ERR, OTHER = 0, 1, 2, 3, 4, 5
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


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.parse_args(argv)
    t0 = time.time()
    A, runs, stages, f400, ftot, errs = load()
    print(f"{NET_LIMITS_EN_BUILD}; прогонов с журналом {len(runs)}, запросов {len(A['T'])}; чтение {time.time() - t0:.0f} с", flush=True)
    for fn, args in ((part_a, (A, runs)), (part_b, (A, runs, stages)), (part_c, (A, runs)), (part_d, (A, runs)), (part_e, (f400, ftot)), (part_f, (A, errs)), (part_g, (A, runs, stages))):
        try:
            fn(*args)
        except Exception as e:                                                            # noqa: BLE001
            print(f"  раздел {fn.__name__}: ошибка {type(e).__name__}: {str(e)[:160]}", flush=True)
    print(f"ИТОГ: {time.time() - t0:.0f} с", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
