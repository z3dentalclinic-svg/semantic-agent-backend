"""
Net Capacity EN v0.1 — сколько запросов адрес держит часами без остановок: по журналам уже сделанных прогонов
(вопрос Andrew 31.12.2026 18:44: «пользователи будут грузить парсер всё время и у него не будет остановок, откуда цифра 2500»).
ТОЛЬКО ЧИТАЕТ журналы запросов (через parser/net_limits_en.load). Ничего не шлёт, не пишет и не меняет.
  A  все блокировки: адрес, прогон, счёт за 15 минут и за час, сколько минут адрес работал без перерыва
  B  нынешний темп (ip_pause, с 6 декабря): непрерывные отрезки работы пула, их длина, запросов в секунду, счёт адреса за 15 минут, 403
  C  по адресам: наибольший счёт за 15 минут без блокировки и сколько получасов адрес простоял выше 2 500 / 2 800 / 3 000 / 3 200 / 3 400
  D  при каком счёте доля блокировок: сколько четвертей часа со счётом в полосе прошли чисто и сколько кончились блокировкой
На экран — только числа и метки ip01…ip50.
"""
import argparse
import collections
import time

import numpy as np

from parser.net_limits_en import F403, SLOW, blocks_of, load

NET_CAPACITY_EN_BUILD = 'net_capacity_en_0.1'
pct = lambda a, p: float(np.percentile(a, p)) if len(a) else 0.0
lb = lambda ip: 'ip%02d%s' % (ip + 1, '*' if 'ip%02d' % (ip + 1) in SLOW else '')
day = lambda t: time.strftime('%d.%m %H:%M', time.gmtime(t))


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.parse_args(argv)
    t0 = time.time(); A, runs, *_ = load(); bl = blocks_of(A, runs)
    print(f"{NET_CAPACITY_EN_BUILD}; прогонов {len(runs)}, запросов {len(A['T'])}; чтение {time.time() - t0:.0f} с", flush=True)
    per = {ip: (A['T'][A['I'] == ip], A['C'][A['I'] == ip], A['R'][A['I'] == ip]) for ip in range(50)}
    cnt = {}
    for ip, (T, C, R) in per.items():
        cnt[ip] = np.arange(len(T)) - np.searchsorted(T, T - 900) + 1

    print('A. БЛОКИРОВКИ: адрес | прогон | счёт за 15 мин / за час | минут без перерыва дольше 2 мин | в секунду за последнюю минуту | наибольший чистый счёт этого адреса в другие дни', flush=True)
    bt = collections.defaultdict(list)
    for b in bl:
        bt[b['ip']].append(b['t'])
    for b in sorted(bl, key=lambda b: b['c900']):
        T, C, R = per[b['ip']]; k = b['k']; g = np.where(np.diff(T[:k + 1]) > 120)[0]; s = T[g[-1] + 1] if len(g) else T[0]
        cl = np.ones(len(T), bool)
        for x in bt[b['ip']]:
            cl &= ~((T > x - 900) & (T < x + 4200))
        print(f"  {lb(b['ip'])} | {runs[b['run']]['name']} {runs[b['run']]['pause']}{' по адресам' if runs[b['run']]['slow'] else ''} | {b['c900']} / {k - int(np.searchsorted(T, T[k] - 3600)) + 1} | {(T[k] - s) / 60:.0f} | {(k - int(np.searchsorted(T, T[k] - 60)) + 1) / 60:.1f} | {int(cnt[b['ip']][cl].max()) if cl.any() else 0}", flush=True)

    print('B. НЫНЕШНИЙ ТЕМП (пауза по адресам): непрерывные отрезки пула (перерыв не дольше 2 минут), от 20 минут', flush=True)
    cur = {i for i, r in enumerate(runs) if r['slow']}
    o = np.argsort(A['T'], kind='stable'); T, C, R, I = A['T'][o], A['C'][o], A['R'][o], A['I'][o]
    m = np.isin(R, list(cur)); T, C, I = T[m], C[m], I[m]
    cut = np.where(np.diff(T) > 120)[0]; st = np.r_[0, cut + 1]; en = np.r_[cut, len(T) - 1]; seg = []
    for a, e in zip(st, en):
        d = T[e] - T[a]
        if d >= 1200:
            seg.append((d, a, e))
    tot = sum(d for d, *_ in seg)
    print(f"  отрезков {len(seg)}, всего {tot / 3600:.1f} ч, запросов {sum(e - a + 1 for _, a, e in seg)}; прогонов на этом темпе {len(cur)}", flush=True)
    for d, a, e in sorted(seg, reverse=True)[:12]:
        q = I[a:e + 1]; n = np.bincount(q, minlength=50); r = n / d * 900
        f = [r[i] for i in range(50) if 'ip%02d' % (i + 1) in SLOW and n[i] > 100]; h = [r[i] for i in range(50) if 'ip%02d' % (i + 1) not in SLOW and n[i] > 100]
        print(f"    {day(T[a])}, {d / 60:.0f} мин: {(e - a + 1) / d:.0f} запр./с; в среднем за 15 минут с адреса: быстрые {pct(f, 5):.0f}–{pct(f, 50):.0f}–{pct(f, 95):.0f}, остальные {pct(h, 5):.0f}–{pct(h, 50):.0f}–{pct(h, 95):.0f}; 403: {int(np.sum(C[a:e + 1] == F403))}", flush=True)

    print('C. ПО АДРЕСАМ, нынешний темп: наибольший счёт за 15 минут без блокировки; четвертей часа со счётом не ниже 2500/2800/3000/3200/3400', flush=True)
    rows = []
    for ip, (T, C, R) in per.items():
        m = np.isin(R, list(cur)); t, c = T[m], cnt[ip][m]
        if not len(t):
            continue
        q = np.floor(t / 900).astype(np.int64); mx = {}
        order = np.argsort(q, kind='stable'); qs, cs = q[order], c[order]; b = np.r_[0, np.where(np.diff(qs))[0] + 1]; v = np.maximum.reduceat(cs, b)
        rows.append((ip, int(c.max()), [int(np.sum(v >= x)) for x in (2500, 2800, 3000, 3200, 3400)]))
    print('  ' + '; '.join(f"{lb(ip)} {mx} ({'/'.join(map(str, v))})" for ip, mx, v in rows), flush=True)
    for nm, f in (('быстрые', True), ('остальные', False)):
        g = [x for x in rows if (lb(x[0]).endswith('*')) is f]
        print(f"  {nm}: наибольший счёт адреса {min(x[1] for x in g)}–{int(np.median([x[1] for x in g]))}–{max(x[1] for x in g)}; четвертей часа всего {[sum(x[2][i] for x in g) for i in range(5)]}", flush=True)

    print('D. ЧЕТВЕРТИ ЧАСА ПО ПОЛОСАМ СЧЁТА (все темпы): прошли чисто / кончились блокировкой', flush=True)
    edges = [2000, 2250, 2500, 2750, 3000, 3100, 3200, 3300, 3400, 3500, 3600, 3700, 3800, 3900, 4000, 4300]
    ok, bad = collections.Counter(), collections.Counter()
    for ip, (T, C, R) in per.items():
        c = cnt[ip]; q = np.floor(T / 900).astype(np.int64); use = np.ones(len(T), bool)
        for x in bt[ip]:
            use &= ~((T >= x - 900) & (T < x + 4200))
        if not use.any():
            continue
        qs, cs = q[use], c[use]; b = np.r_[0, np.where(np.diff(qs))[0] + 1]; v = np.maximum.reduceat(cs, b)
        f = lb(ip).endswith('*')
        for x in v:
            j = int(np.searchsorted(edges, x, 'right')) - 1
            if j >= 0:
                ok[(f, j)] += 1
    for x in bl:
        j = int(np.searchsorted(edges, x['c900'], 'right')) - 1
        bad[(lb(x['ip']).endswith('*'), j)] += 1
    for nm, f in (('быстрые', True), ('остальные', False)):
        print(f"  {nm}: " + '; '.join(f"{edges[j]}–{edges[j + 1] if j + 1 < len(edges) else '…'}: {ok[(f, j)]} / {bad[(f, j)]}" for j in range(len(edges)) if ok[(f, j)] or bad[(f, j)]), flush=True)
    print(f"ИТОГ: {time.time() - t0:.0f} с", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
