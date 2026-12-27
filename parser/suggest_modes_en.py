"""
Suggest Modes EN v0.1 — ОТДЕЛЬНЫЙ ночной опыт (Andrew 27.12.2026, 03:39: «думать в направлении источников»).
  focus  подсказки без набора: пустой запрос, pq = каждый живой ключ сида (client=gws-wiz-serp) — уточнения к предыдущему запросу
  geo    все пары букв перед сидом с другими странами (gl) и языками интерфейса (hl)
  churn  те же пары букв, что в прогоне префикса 07.12.2026 (Ирландия): сколько ключей появилось и исчезло за 20 дней
Отправка — MissedParserEN без изменений (пул, темп, остановка по сбоям), подменяется только карта. На экран — числа, ключи —
зашифрованной выгрузкой.
"""
import argparse
import asyncio
import collections
import gzip
import hashlib
import json
import os
import random
import time

from parser.deep_prefix_en import ROOT, MapGen, busy, norm, raw_keys, rows_of
from parser.deep_triple_en import words
from parser.export_en import WIDTH, seal
from parser.missed_generator_en import MissedQueryEN
from parser.missed_parser_en import MissedParserEN

two = lambda k: 'solicitor' in k and 'london' in k


def q_(query, typed, form, cp, client=None, params=None):
    return MissedQueryEN(query=query, suffix_val=typed, suffix_label=f"dp|{form}|{typed}", suffix_type="DP", priority=1, markers=["suggest_modes"],
                         cp_override=cp, variant=form, agents=("chrome",), seed_variant=form, morph_kind=form, client_override=client,
                         extra_params=params, side="pfx", variant_text="", cp_tag=f"start+{cp}")


async def send(seed, qs, country, language, tempo):
    p = MissedParserEN(); p.generator = MapGen(seed, qs)
    return await p.parse(seed, country=country, language=language, city=None, include_experiments=False, include_human=False, include_mobile=False,
                         include_extra_agents=False, **tempo)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'suggest_modes_en_job.json'), encoding='utf-8'))
    if busy():
        print('идёт прогон EN-парсеров — останов'); return 1
    from parser.missed_endpoint_en import _proven_tempo
    tempo, t0, raw = _proven_tempo(), time.time(), raw_keys(job['runs'])
    known, seeds = set(), set()
    with gzip.open(os.path.join(a.out_base, job['trace']), 'rt', encoding='utf-8') as f:
        for line in f:
            r = json.loads(line)
            ks = {norm(x) for x in r['res']}
            known |= ks; seeds |= {k for k in ks if two(k)}
    print(f"сырьё {len(raw)}, ключей трёх букв {len(known)}, из них с обоими словами {len(seeds)}", flush=True)
    found, pairs, stat = {}, [t for d in (1, 2) for t in words(d)], {}

    def take(mode, pr, n):
        rows = rows_of(pr); ks = set()
        for r in rows:
            for k in r['res']:
                k = norm(k); ks.add(k); found.setdefault(k, set()).add(mode)
        b = {k for k in ks if two(k)}
        stop = ((pr.health or {}).get('sequential') or {}).get('aborted')
        stat[mode] = {'q': n, 'sent': len(rows), 'st': dict(collections.Counter(r['st'] for r in rows)), 'stop': stop}
        print(f"{mode}: запросов {n}, отправлено {len(rows)}, {stat[mode]['st']}, ключей {len(ks)}, с обоими словами {len(b)}, "
              f"из них нет ни в сырье, ни в трёх буквах {len(b - known - set(raw))}, остановка {stop}; {time.time() - t0:.0f} с", flush=True)
        return stop

    limit = job.get('limit')
    pq = sorted(seeds); random.Random(5).shuffle(pq); pq = pq[:limit or job['focus']]
    for wave in range(1, job['focus_waves'] + 1):
        if not pq:
            break
        before = set(found)
        if take(f'focus{wave}', asyncio.run(send('solicitors london', [q_('', k, 'focus', 0, 'gws-wiz-serp', {'pq': k}) for k in pq], 'gb', 'en', tempo)), len(pq)):
            return 1
        pq = sorted(k for k in set(found) - before - known - set(raw) if two(k))[:job['focus']]
    for country, lang in job['geo']:
        for s in ('solicitors london', 'solicitor london'):
            qs = [q_(f'{t} {s}', t, 'geo', len(t)) for t in pairs[:limit]]
            if take(f'geo {country}/{lang} {s.split()[0]}', asyncio.run(send(s, qs, country, lang, tempo)), len(qs)):
                return 1
    # churn: те же запросы, что 07.12
    old = collections.defaultdict(set)
    run = [r.split('=', 1)[1] for r in job['runs'] if r.startswith('prefix=')][0]
    with gzip.open(os.path.join(os.environ['PREFIX_EN_RUNS_DIR'], run, 'trace.jsonl.gz'), 'rt', encoding='utf-8') as f:
        for line in f:
            if '"PBG"' not in line or '"agent": "chrome"' not in line:
                continue
            t = json.loads(line)
            if t.get('suffix_type') == 'PBG' and t.get('agent') == 'chrome' and t.get('status') in ('ok', 'empty'):
                old[t['suffix_val']] |= {norm(x) for x in t.get('results') or []}
    qs = [q_(f'{t} solicitors london', t, 'churn', len(t)) for t in sorted(old)[:limit]]
    pr = asyncio.run(send('solicitors london', qs, 'ie', 'en', tempo))
    now = {r['typed']: {norm(x) for x in r['res']} for r in rows_of(pr) if r['st'] in ('ok', 'empty')}
    take('churn', pr, len(qs))
    A, B = {k for p in now for k in old[p]}, {k for v in now.values() for k in v}
    A2, B2 = {k for k in A if two(k)}, {k for k in B if two(k)}
    print(f"churn: пар {len(now)}; было {len(A)}, стало {len(B)}, ушло {len(A - B)}, пришло {len(B - A)}; с обоими словами было {len(A2)}, стало {len(B2)}, "
          f"ушло {len(A2 - B2)}, пришло {len(B2 - A2)}, из пришедших нет во всём сырье {len(B2 - A2 - set(raw))}", flush=True)
    data = gzip.compress(json.dumps({'stat': stat, 'churn_old': sorted(A2), 'churn_new': sorted(B2),
                                     'keys': [[k, sorted(m), int(k in raw), int(k in known)] for k, m in sorted(found.items()) if 'solicitor' in k]}, ensure_ascii=False).encode('utf-8'), 9)
    z, name = seal(data, os.path.join(ROOT, 'ops', 'export_pub_deep_prefix.pem')), f"suggest-modes-{job['tag']}"
    print(f"#EK {name} {hashlib.sha256(data).hexdigest()} {len(data)} {z['key']}")
    for i in range(0, len(z['data']), WIDTH):
        print(f"#ED {name} {z['data'][i:i + WIDTH]}")
    print(f"#EE {name} {time.time() - t0:.0f} с", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
