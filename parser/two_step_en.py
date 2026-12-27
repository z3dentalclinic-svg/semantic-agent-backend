"""
Two Step EN v0.3 — ОТДЕЛЬНЫЙ ночной опыт (Andrew 27.12.2026, 03:39). Подача в два шага, без склейки:
  шаг 1 (уже собран) — реальные запросы без города: «breach of contract solicitors»;
  шаг 2 — та же фраза задаётся Google вместе с городом, без последней буквы фразы, курсор сразу после неё:
          «breach of contrac| solicitors london». Засчитывается только то, что Google вернул сам.
"""
import argparse
import asyncio
import collections
import gzip
import json
import os
import random
import re
import time

from parser.deep_prefix_en import ROOT, busy, norm, raw_keys, rows_of
from parser.planner_deep_en import export, two, unbox
from parser.suggest_modes_en import q_, send

PAT = re.compile(r"([a-z&' .-]+) (solicitors?)")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'two_step_en_job.json'), encoding='utf-8'))
    if busy():
        print('идёт прогон EN-парсеров — останов'); return 1
    from parser.missed_endpoint_en import _proven_tempo
    tempo, t0 = _proven_tempo(), time.time()
    known, pre = {k for k in map(norm, raw_keys(job['runs'])) if two(k)}, set()
    for v in ('with', 'without'):
        with gzip.open(os.path.join(a.out_base, f"deep-triple-{job['src']}-{v}.trace.jsonl.gz"), 'rt', encoding='utf-8') as f:
            for line in f:
                for k in map(norm, json.loads(line)['res']):
                    if two(k):
                        known.add(k)
                    elif v == 'without':
                        pre.add(k)
    if job.get('inbox'):
        pre |= set(unbox(os.path.join(a.out_base, 'planner_deep', 'inbox.pem'), os.path.join(ROOT, job['inbox']))['pre'])
    cut = lambda t: t[:-1].rstrip() if len(t) > 3 else t      # основа фразы без последней буквы
    vol = set()                                               # основы, у которых есть частота без города (замер planner_deep)
    if job.get('mark_volume'):
        for k in json.load(open(os.path.join(a.out_base, 'planner_deep', 'gb1.state.json'), encoding='utf-8'))['serv']:
            m = PAT.fullmatch(k)
            if m:
                vol.add(cut(m[1]))
    ask = set()
    for k in pre:
        m = PAT.fullmatch(k)
        if m and len(m[1]) >= 3 and len(m[1]) <= 55:
            ask.add(m[1][:-1].rstrip() if len(m[1]) > 3 else m[1])
    stems = sorted(ask); random.Random(2).shuffle(stems); stems = stems[:job.get('limit')]
    ask = [(p, f) for f in job['forms'] for p in stems]
    print(f"основ с частотой {sum(p in vol for p in stems)} из {len(stems)}", flush=True)
    print(f"запросов без города {len(pre)}, вопросов {len(ask)}, известных ключей с городом {len(known)}", flush=True)
    found, st, i = {}, collections.Counter(), 0
    for i in range(0, len(ask), 18000):
        if time.time() - t0 > job['limit_s']:
            print('время вышло'); break
        qs = [q_(f'{p} {f}', p, f.replace(' ', '_') + ('+v' if p in vol else ''), len(p)) for p, f in ask[i:i + 18000]]
        pr = asyncio.run(send('solicitors london', qs, job['country'], 'en', tempo)); rows = rows_of(pr)
        stop = ((pr.health or {}).get('sequential') or {}).get('aborted')
        for r in rows:
            st[r['st']] += 1
            for n, k in enumerate(map(norm, r['res'])):
                if two(k):
                    o = found.setdefault(k, [0, set(), set()]); o[0] += 1; o[1].add(r['form'])
                    o[2].add('.'.join(str(x) for x in (r['sub'][n] if n < len(r['sub']) else [])))
        print(f"{time.time() - t0:.0f} с: отправлено {sum(st.values())}, {dict(st)}, ключей с обоими словами {len(found)}, новых {sum(k not in known for k in found)}", flush=True)
        del pr, rows
        if stop:
            print('остановка', stop); break
    export(f"two-step-{job['tag']}", {'keys': {k: [o[0], sorted(o[1]), sorted(o[2])] for k, o in found.items()}, 'asked': sum(st.values()), 'stems': len(stems)})
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
