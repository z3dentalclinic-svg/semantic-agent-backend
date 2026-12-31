"""
Pace Stats EN v0.1 — на что уходит время прогона (вопрос Andrew 31.12.2026, 06:29: «а что насчёт батчей и прочего?» — можно ли
ускорить парсинг, не меняя темп на адрес).
ТОЛЬКО ЧИТАЕТ журналы запросов уже сделанных прогонов (request_log.jsonl.gz, meta.json). Ничего не шлёт, не пишет и не меняет.
По каждому прогону задания:
  этапы        число запросов, длительность, запросов в секунду; простой между этапами; сколько секунд от начала этапа до момента,
               когда работает половина адресов;
  запрос       время ответа: медиана, 90%, 99%; первый запрос нового этапа на адресе против обычного (цена нового соединения);
               сколько запросов дольше 2 и 5 секунд, сколько ушло в таймаут;
  адреса       запросов в секунду на адрес в середине этапа: выносливые и чувствительные; разброс между адресами.
На экран — только числа.
"""
import argparse
import collections
import gzip
import json
import os
import statistics as st
import time

from parser.deep_prefix_en import ROOT
from parser.raw_count_en import RUNS_ENV, run_dirs, slug_of

PACE_STATS_EN_BUILD = 'pace_stats_en_0.1'
q = lambda xs, p: (sorted(xs)[min(len(xs) - 1, int(p * len(xs)))] if xs else 0)


def read_log(d):
    rows = []
    p = os.path.join(d, 'request_log.jsonl.gz')
    if not os.path.isfile(p):
        return rows
    with gzip.open(p, 'rt', encoding='utf-8') as f:
        for line in f:
            try:
                r = json.loads(line)
            except ValueError:
                continue
            if 't_start' in r and 't_end' in r:
                rows.append((float(r['t_start']), float(r['t_end']), str(r.get('client_id') or ''), str(r.get('agent') or ''), str(r.get('status') or ''),
                             str(r.get('suffix_type') or '')))
    rows.sort()
    return rows


def segments(rows, gap=0.0):
    """Этапы по журналу: подряд идущие запросы одного агента (биграммы — отдельный этап того же агента по типу X_BG)."""
    segs, cur, key = [], [], None
    for r in rows:
        k = (r[3], r[5] == 'X_BG')
        if k != key and cur:
            segs.append((key, cur)); cur = []
        key = k; cur.append(r)
    if cur:
        segs.append((key, cur))
    # короткие вкрапления (повторы с другого этапа) приклеиваются к соседям
    out = []
    for k, s in segs:
        if out and (len(s) < 20 or out[-1][0] == k):
            out[-1] = (out[-1][0], out[-1][1] + s)
        else:
            out.append((k, s))
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    ap.parse_args(argv)
    ld = lambda nm: json.load(open(os.path.join(ROOT, 'ops', nm), encoding='utf-8'))
    table, job, t0 = ld('chain_en_seeds.json')['seeds'], ld('pace_stats_en_job.json'), time.time()
    slow = set(job.get('slow_ips') or ())
    dirs = {p: run_dirs(p) for p in RUNS_ENV}
    print(f"{PACE_STATS_EN_BUILD}; сидов {len(job['seeds'])}; чувствительных адресов в задании {len(slow)}", flush=True)
    A = collections.defaultdict(list)                                                     # общие списки
    for seed in job['seeds']:
        for r in table[seed]:
            p, _, name = r.partition('=')
            d = dirs.get(p, {}).get(name)
            if not d:
                continue
            try:
                meta = json.load(open(os.path.join(d, 'meta.json'), encoding='utf-8'))
            except Exception:                                                             # noqa: BLE001
                meta = {}
            prm = meta.get('params') or {}
            rows = read_log(d)
            if not rows:
                continue
            ok = [x for x in rows if x[4] in ('ok', 'empty')]
            wall = max(x[1] for x in rows) - min(x[0] for x in rows)
            lat = [x[1] - x[0] for x in ok]
            segs = segments(rows)
            ips = {x[2] for x in rows}
            print(f"== {p} {slug_of(seed)} ({name[:15]}): запросов {len(rows)}, адресов {len(ips)}, {wall:.0f} с, {len(rows) / max(1e-9, wall):.0f} запр./с; пауза {prm.get('stage_pause')}; "
                  f"ответ: медиана {st.median(lat) * 1000:.0f} мс, 90% {q(lat, .9) * 1000:.0f}, 99% {q(lat, .99) * 1000:.0f}; дольше 2 с: {sum(v > 2 for v in lat)}, дольше 5 с: {sum(v > 5 for v in lat)}; "
                  f"не ok/empty: {len(rows) - len(ok)}", flush=True)
            prev_end = None
            for (agent, bg), s in segs:
                a, b = s[0][0], max(x[1] for x in s)
                dur = b - a
                gap = (a - prev_end) if prev_end is not None else 0.0
                first = {}
                for x in s:
                    first.setdefault(x[2], x)
                starts = sorted(v[0] - a for v in first.values())
                half = starts[len(starts) // 2] if starts else 0
                f_lat = [v[1] - v[0] for v in first.values() if v[4] in ('ok', 'empty')]
                o_lat = [x[1] - x[0] for x in s if x[4] in ('ok', 'empty') and first.get(x[2]) is not x]
                # ровная часть этапа: от 20% до 80% времени
                lo, hi = a + 0.2 * dur, a + 0.8 * dur
                mid = [x for x in s if lo <= x[0] < hi]
                rate = len(mid) / max(1e-9, hi - lo)
                per_ip = collections.Counter(x[2] for x in mid)
                rs = [per_ip[i] / max(1e-9, hi - lo) for i in per_ip if i not in slow]
                rw = [per_ip[i] / max(1e-9, hi - lo) for i in per_ip if i in slow]
                print(f"   этап {agent}{' (пары)' if bg else ''}: {len(s)} запр., {dur:.1f} с, {len(s) / max(1e-9, dur):.0f} запр./с (в середине этапа {rate:.0f}); простой перед этапом {gap:.1f} с; "
                      f"половина адресов начала через {half:.2f} с; первый запрос адреса {st.median(f_lat) * 1000 if f_lat else 0:.0f} мс против обычного {st.median(o_lat) * 1000 if o_lat else 0:.0f} мс; "
                      f"на адрес в секунду: выносливые {st.median(rs) if rs else 0:.2f} (от {min(rs) if rs else 0:.2f} до {max(rs) if rs else 0:.2f}), чувствительные {st.median(rw) if rw else 0:.2f}", flush=True)
                prev_end = b
                if len(s) >= 300:
                    A['overhead'].append(dur - len(s) / max(1e-9, rate)); A['gap'].append(gap); A['half'].append(half)
                    A['first'] += f_lat; A['other'] += o_lat; A['rs'] += rs; A['rw'] += rw
                    A['stage_n'].append(len(s)); A['stage_rate'].append(len(s) / max(1e-9, dur)); A['mid_rate'].append(rate)
            A['lat'] += lat
            A['fail'].append(len(rows) - len(ok)); A['n'].append(len(rows))
    if A['lat']:
        L = A['lat']
        print('ИТОГО ПО ПРОГОНАМ', flush=True)
        print(f"  запросов {sum(A['n'])}, не ok/empty {sum(A['fail'])} ({sum(A['fail']) / max(1, sum(A['n'])):.2%}); ответ: медиана {st.median(L) * 1000:.0f} мс, 90% {q(L, .9) * 1000:.0f}, 99% {q(L, .99) * 1000:.0f}, "
              f"99,9% {q(L, .999) * 1000:.0f}; дольше 2 с: {sum(v > 2 for v in L)}, дольше 5 с: {sum(v > 5 for v in L)}, дольше 9 с: {sum(v > 9 for v in L)}", flush=True)
        if A['stage_n']:
            print(f"  этапов (от 300 запросов) {len(A['stage_n'])}: скорость этапа целиком — медиана {st.median(A['stage_rate']):.0f} запр./с, в середине этапа {st.median(A['mid_rate']):.0f}; "
                  f"лишнее время этапа против ровного хода: медиана {st.median(A['overhead']):.1f} с (от {min(A['overhead']):.1f} до {max(A['overhead']):.1f}); "
                  f"простой между этапами: медиана {st.median(A['gap']):.1f} с; половина адресов начинает через {st.median(A['half']):.2f} с", flush=True)
            print(f"  первый запрос адреса в этапе: медиана {st.median(A['first']) * 1000:.0f} мс, 90% {q(A['first'], .9) * 1000:.0f}; обычный: медиана {st.median(A['other']) * 1000:.0f} мс", flush=True)
            if A['rs']:
                print(f"  запросов на адрес в секунду (середина этапа): выносливые — медиана {st.median(A['rs']):.2f}, 10% {q(A['rs'], .1):.2f}, 90% {q(A['rs'], .9):.2f}; "
                      f"чувствительные — медиана {st.median(A['rw']) if A['rw'] else 0:.2f}, 10% {q(A['rw'], .1):.2f}, 90% {q(A['rw'], .9):.2f}", flush=True)
    print(f"ИТОГ: {time.time() - t0:.0f} с", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
