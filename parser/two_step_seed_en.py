"""
Two Step Seed EN v0.2 — ОТДЕЛЬНЫЙ ночной опыт (Andrew 27.12.2026, 03:39): подача в два шага на другом сиде.
  A  три буквы перед полным сидом (точка сравнения)
  B  три буквы перед ядром сида («car hire») — сбор реальных фраз
  D  (по желанию) те же фразы у Bing, без ключей Semrush
  C  фраза из B без последней буквы + остаток сида: «cheap airpor| car hire no deposit»
Засчитывается только то, что вернул Google. Сравнение — с сырьём всех прогонов этого сида.
"""
import argparse
import asyncio
import collections
import glob
import gzip
import json
import os
import re
import time

from parser.deep_prefix_en import ROOT, RUNS_ENV, busy, norm, rows_of
from parser.deep_triple_en import words
from parser.planner_deep_en import export
from parser.suggest_modes_en import q_, send


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'two_step_seed_en_job.json'), encoding='utf-8'))
    if busy():
        print('идёт прогон EN-парсеров — останов'); return 1
    from parser.missed_endpoint_en import _proven_tempo
    tempo, t0, seed, core = _proven_tempo(), time.time(), job['seed'], job['core']
    ok = lambda k: all(re.search(r'\b(?:%s)\b' % w, k) for w in job['need'])
    raw, runs = set(), []
    for env in sorted(set(RUNS_ENV.values())):
        for f in glob.glob(os.path.join(os.environ.get(env, ''), '*' + job['slug'], 'keywords.jsonl.gz')):
            runs.append(os.path.basename(os.path.dirname(f)))
            with gzip.open(f, 'rt', encoding='utf-8') as h:
                for line in h:
                    m = re.match(r'\{"keyword": ("(?:[^"\\]|\\.)*")', line)
                    k = norm(json.loads(m[1]) if m else json.loads(line)['keyword'])
                    if ok(k):
                        raw.add(k)
    print(f"сид {seed}, прогонов в сырье {len(runs)}, ключей со словами сида {len(raw)}", flush=True)
    lim, got, allk = job.get('limit'), {}, {}

    def go(name, tail, asks):
        keys, every, st = {}, set(), collections.Counter()
        for i in range(0, len(asks), 18000):
            pr = asyncio.run(send(seed, [q_(f'{t} {tail}', t, name, len(t)) for t in asks[i:i + 18000]], job['country'], 'en', tempo)); rows = rows_of(pr)
            stop = ((pr.health or {}).get('sequential') or {}).get('aborted')
            for r in rows:
                st[r['st']] += 1
                for n, k in enumerate(map(norm, r['res'])):
                    every.add(k)
                    if ok(k):
                        keys.setdefault(k, set()).add('.'.join(str(x) for x in (r['sub'][n] if n < len(r['sub']) else [])))
            del pr, rows
            if stop:
                print('остановка', stop); break
        got[name], allk[name] = keys, every
        print(f"{name}: запросов {len(asks)}, {dict(st)}, ключей со словами сида {len(keys)}, нет в сырье {len(set(keys) - raw)}; {time.time() - t0:.0f} с", flush=True)

    tri = [t for d in (1, 2, 3) for t in words(d)][:lim]
    go('A', seed, tri); go('B', core, tri)
    pat = re.compile(r"([a-z0-9&' .-]{3,55}) " + re.escape(core))
    go('C', seed, sorted({m[1][:-1].rstrip() for m in map(pat.fullmatch, allk['B']) if m})[:lim])
    if job.get('bing'):
        from parser.exists_other_en import ask
        try:
            from utils.proxy_pool import ProxyPool
        except ImportError:
            from proxy_pool import ProxyPool
        tail = seed[:len(core) + job['bing']]                 # «car hire no d»
        qs = sorted({f"{m[1]} {tail}" for m in map(pat.fullmatch, allk['B']) if m})[:lim]
        out, st = asyncio.run(ask('bing', qs, list(dict.fromkeys(ProxyPool.get_all_proxies())), 0.6))
        D = {k for v in out.values() for k in v if ok(k)}; got['D'] = {k: ['bing'] for k in D}
        print(f"D Bing: запросов {len(qs)}, {st}, ключей со словами сида {len(D)}, нет в сырье {len(D - raw)}, нет ни в сырье, ни у Google этой ночью {len(D - raw - set(got['A']) - set(got['B']) - set(got['C']))}; {time.time() - t0:.0f} с", flush=True)
    A, C = set(got['A']) | set(got['B']), set(got['C'])
    print(f"два шага: всего {len(C)}, из них нет ни в сырье, ни в трёх буквах {len(C - raw - A)}; три буквы: {len(A)}, накрыто двумя шагами {len(A & C)}", flush=True)
    export('two-step-seed-' + job['tag'], {n: {k: sorted(v) for k, v in x.items()} for n, x in got.items()} | {'new': sorted(C - raw - A), 'raw_n': len(raw)})
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
