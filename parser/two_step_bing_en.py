"""
Two Step Bing EN v0.2 — ОТДЕЛЬНЫЙ ночной опыт (Andrew 27.12.2026, 03:39). Реальные запросы без города (собраны у Google) задаются
подсказкам Bing вместе с началом города: «breach of contract solicitors l». Засчитывается только то, что вернул Bing. Ключей Semrush здесь нет.
"""
import argparse
import asyncio
import collections
import gzip
import json
import os
import random
import time

from parser.deep_prefix_en import ROOT, norm, raw_keys
from parser.exists_other_en import ask
from parser.planner_deep_en import export, two, unbox
from parser.two_step_en import PAT


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'two_step_bing_en_job.json'), encoding='utf-8'))
    try:
        from utils.proxy_pool import ProxyPool
    except ImportError:
        from proxy_pool import ProxyPool
    proxies = list(dict.fromkeys(ProxyPool.get_all_proxies()))
    known, pre = {k for k in map(norm, raw_keys(job['runs'])) if two(k)}, set()
    with gzip.open(os.path.join(a.out_base, f"deep-triple-{job['src']}-without.trace.jsonl.gz"), 'rt', encoding='utf-8') as f:
        for line in f:
            pre |= {k for k in map(norm, json.loads(line)['res']) if not two(k)}
    if job.get('inbox'):
        pre |= set(unbox(os.path.join(a.out_base, 'planner_deep', 'inbox.pem'), os.path.join(ROOT, job['inbox']))['pre'])
    qs = sorted({f"{m[1]} solicitors l" for m in map(PAT.fullmatch, pre) if m and 2 < len(m[1]) <= 55})
    random.Random(2).shuffle(qs); t0, found, st = time.time(), collections.Counter(), collections.Counter()
    print(f"адресов {len(proxies)}, вопросов {len(qs)}", flush=True)
    for i in range(0, len(qs), 5000):
        if time.time() - t0 > job['limit_s']:
            print('время вышло'); break
        out, s = asyncio.run(ask('bing', qs[i:i + 5000], proxies, job['pause'])); st.update(s)
        for v in out.values():
            found.update(x for x in v if two(x))
        print(f"{time.time() - t0:.0f} с: {dict(st)}, ключей с обоими словами {len(found)}, нет в сырье {sum(k not in known for k in found)}", flush=True)
        if len(out) < 0.5 * len(qs[i:i + 5000]):
            print('много сбоев — остановка'); break
    export('two-step-bing-' + job['tag'], dict(found))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
