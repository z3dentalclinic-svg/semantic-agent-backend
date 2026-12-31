"""
IP Block Stats EN v0.1 — к вопросу Andrew 31.12.2026, 08:14: поднимет ли предел запросов с адреса имитация нескольких устройств
(разные агенты, свои соединения) за одним адресом.
ТОЛЬКО ЧИТАЕТ журналы запросов сделанных прогонов. Ничего не шлёт, не пишет и не меняет.
В прогонах агенты шли по очереди на одних и тех же адресах: у каждого агента свой User-Agent и новые соединения. По журналу видно,
на каком по счёту запросе адреса и на каком по счёту агенте адрес получил первый отказ (403 / 429) — то есть сбрасывает ли смена
агента счёт запросов адреса.
На экран — только числа.
"""
import argparse
import collections
import gzip
import json
import os
import statistics as st

from parser.deep_prefix_en import ROOT
from parser.raw_count_en import RUNS_ENV, run_dirs

# IP_BLOCK_STATS_EN_BUILD = 'ip_block_stats_en_0.1'
# BLOCK = lambda s: s == 'rate_limit' or s.startswith('http_4')
IP_BLOCK_STATS_EN_BUILD = 'ip_block_stats_en_0.2'   # v0.2: отказ — только 403 и 429 (http_400 — ошибка формы запроса, не блокировка адреса)
BLOCK = lambda s: s in ('rate_limit', 'http_403', 'http_429')


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'ip_block_stats_en_job.json'), encoding='utf-8'))
    dirs = {p: run_dirs(p) for p in RUNS_ENV}
    print(f"{IP_BLOCK_STATS_EN_BUILD}; прогонов в задании {len(job['runs'])}", flush=True)
    for r in job['runs']:
        p, _, name = r.partition('=')
        d = dirs.get(p, {}).get(name)
        if not d or not os.path.isfile(os.path.join(d, 'request_log.jsonl.gz')):
            print(f"== {r}: нет журнала"); continue
        try:
            prm = (json.load(open(os.path.join(d, 'meta.json'), encoding='utf-8')).get('params') or {})
        except Exception:                                                                 # noqa: BLE001
            prm = {}
        per = collections.defaultdict(list)
        stc = collections.Counter()
        with gzip.open(os.path.join(d, 'request_log.jsonl.gz'), 'rt', encoding='utf-8') as f:
            for line in f:
                try:
                    x = json.loads(line)
                except ValueError:
                    continue
                s = str(x.get('status') or '')
                per[str(x.get('client_id') or '')].append((float(x.get('t_start') or 0), str(x.get('agent') or ''), s))
                stc[s if (s in ('ok', 'empty', 'http_400') or BLOCK(s)) else 'другое'] += 1
        first, agents_before, after_ok, after_n, clean = [], [], [], [], 0
        ag_at = collections.Counter()
        for ip, rows in per.items():
            rows.sort()
            idx = next((i for i, x in enumerate(rows) if BLOCK(x[2])), None)
            if idx is None:
                clean += 1; continue
            seen = []
            for x in rows[:idx + 1]:
                if not seen or seen[-1] != x[1]:
                    seen.append(x[1])
            first.append(idx); agents_before.append(len(seen)); ag_at[len(seen)] += 1
            rest = rows[idx + 1:]
            after_n.append(len(rest)); after_ok.append(sum(1 for x in rest if x[2] in ('ok', 'empty')))
        tot = sum(len(v) for v in per.values())
        print(f"== {r}: пауза {prm.get('stage_pause')}; запросов {tot}, адресов {len(per)}; статусы {dict(stc)}", flush=True)
        if first:
            print(f"   адресов с отказом {len(first)}, без единого отказа {clean}; первый отказ на запросе адреса №: от {min(first)} до {max(first)}, медиана {st.median(first):.0f}; "
                  f"к этому моменту через адрес прошло агентов: медиана {st.median(agents_before):.0f}, раскладка {dict(sorted(ag_at.items()))}; "
                  f"после первого отказа адрес отправил ещё запросов: медиана {st.median(after_n):.0f}, из них успешных {sum(after_ok)} из {sum(after_n)} ({sum(after_ok) / max(1, sum(after_n)):.0%})", flush=True)
        else:
            print(f"   отказов нет ни у одного адреса", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
