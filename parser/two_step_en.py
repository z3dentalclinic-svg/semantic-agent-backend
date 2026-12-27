"""
Two Step EN v0.1 — ОТДЕЛЬНЫЙ ночной опыт (Andrew 27.12.2026, 03:39). Подача в два шага, без склейки:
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
    pre |= set(unbox(os.path.join(a.out_base, 'planner_deep', 'inbox.pem'), os.path.join(ROOT, job['inbox']))['pre'])
    ask = set()
    for k in pre:
        m = PAT.fullmatch(k)
        if m and len(m[1]) >= 3 and len(m[1]) <= 55:
            ask.add((m[1][:-1].rstrip() if len(m[1]) > 3 else m[1], m[2]))
    ask = sorted(ask); random.Random(2).shuffle(ask); ask = ask[:job.get('limit')]
    print(f"запросов без города {len(pre)}, вопросов {len(ask)}, известных ключей с городом {len(known)}", flush=True)
    found, st, i = {}, collections.Counter(), 0
    for i in range(0, len(ask), 18000):
        if time.time() - t0 > job['limit_s']:
            print('время вышло'); break
        qs = [q_(f'{p} {s} london', p, 'two', len(p)) for p, s in ask[i:i + 18000]]
        pr = asyncio.run(send('solicitors london', qs, job['country'], 'en', tempo)); rows = rows_of(pr)
        stop = ((pr.health or {}).get('sequential') or {}).get('aborted')
        for r in rows:
            st[r['st']] += 1
            for k in map(norm, r['res']):
                if two(k):
                    found[k] = found.get(k, 0) + 1
        print(f"{time.time() - t0:.0f} с: отправлено {sum(st.values())}, {dict(st)}, ключей с обоими словами {len(found)}, новых {sum(k not in known for k in found)}", flush=True)
        del pr, rows
        if stop:
            print('остановка', stop); break
    export(f"two-step-{job['tag']}", {'keys': found, 'asked': min(i + 18000, len(ask))})
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
