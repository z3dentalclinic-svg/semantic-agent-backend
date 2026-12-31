"""
Test Parser EN v0.1 — тестовый английский парсер: карта на 3 000 запросов + общая отправка
(Andrew 31.12.2026, 22:28: «делаем копию ресерч парсеров и называем их тестовые английские парсеры… с оптимизацией по скорости
и по карте»; 22:53, п. 4: «делай как правильно»).

Почему это один файл, а не четыре копии парсеров. Карта держит свой процент ключей, только когда запросы всех четырёх парсеров
(suffix, prefix, infix, missed) идут через ОДНУ очередь: она смотрит на ответы Google и каждый раз выбирает, что слать дальше
(parser/request_queue_en.py). Раздельные очереди теряют 3–6 пунктов. Поэтому здесь один общий запуск поверх четырёх генераторов.

Что откуда берётся (ничего из этого здесь не меняется):
  • запросы — те же генераторы исследовательских парсеров, через переходник parser/generators_en.py; связки карты — parser/map_en;
  • проба мест инфикса — те же запросы и то же правило «место живое», что в этапе «0. Проба» parser/infix_parser_en.py;
  • сам запрос к Google — SuffixParserEN.fetch_suggestions_ex (те же заголовки и параметры, что у исследовательских парсеров);
  • темп, счётчик адресов, повторы, смена клиентов — parser/send_pool_en.py (SendRun.attach_source: запрос берётся у очереди карты
    прямо перед отправкой).
Агенты chrome, firefox, safari идут вперемешку; пары букв после сида — через chrome. Лимит (по умолчанию 3 000) включает пробу мест;
повторы сбойных запросов идут сверх лимита.

Исследовательские парсеры, генераторы, фильтры и сервис не трогаются. Итог прогона — в своей папке <out-base>/test-parser/<прогон>:
found.jsonl.gz (подсказки: какой запрос первым принёс), trace.jsonl.gz (каждый запрос), summary.json (числа). На экран — только числа.

    python -m parser.test_parser_en --out-base ПАПКА --seeds "delivery service|dental implants" --country gb --city London
"""
import argparse
import asyncio
import collections
import csv
import gzip
import json
import os
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
_extra = os.environ.get('EN_EXTRA_SITE')                    # как в parser/chain_run_en.py: дополнительные библиотеки отдельной папкой
if _extra and os.path.isdir(_extra) and _extra not in sys.path:
    sys.path.append(_extra)

from parser.generators_en import drop_dead_gaps, probe_requests, requests_from_generators      # noqa: E402
from parser.infix_generator_en import InfixGeneratorEN                                           # noqa: E402
from parser.infix_parser_en import FAIL_OK_STATUSES, _insertion_between, _tokens                  # noqa: E402
from parser.request_queue_en import MapTables, RequestQueue, load_rules                           # noqa: E402
from parser.send_pool_en import BLOCK_STATUSES, SEND_POOL_EN_BUILD, get_sender                    # noqa: E402
from parser.suffix_parser_en import SuffixParserEN, _resolve_geo                                  # noqa: E402

TEST_PARSER_EN_BUILD = 'test_parser_en_0.1'
MAP_DIR = os.path.join(ROOT, 'parser', 'map_en')
LIMIT = 3000
FAIL_SHARE = 0.05                         # сбоев больше этой доли лимита — прогон останавливается
slug_of = lambda seed: ''.join(ch if ch.isalnum() else '-' for ch in seed.lower())[:40]

_MAP = {}


def map_data():
    """Таблицы карты читаются один раз на процесс."""
    if not _MAP:
        rows = list(csv.DictReader(open(os.path.join(MAP_DIR, 'map_links_en.csv'), encoding='utf-8-sig')))
        _MAP.update(links=[r['link'] for r in rows if r['role'] == 'map'], tables=MapTables.load(MAP_DIR),
                    rules=load_rules(os.path.join(MAP_DIR, 'map_rules_en.json')))
    return _MAP


def live_gaps_of(seed: str, probes, answers) -> dict:
    """Какие места вставки живые — то же правило, что в infix_parser_en.py: хотя бы один агент вернул хотя бы одну вставку;
    место без единого ответа остаётся живым."""
    a = InfixGeneratorEN('en').analyze_seed(seed)
    words, rows = set(a.words), {g.index: {'gap': g.index, 'requests': 0, 'answered': 0, 'insertions': 0, 'g': g} for g in a.gaps}
    for r in probes:
        row = rows.get(getattr(r.source, 'gap_index', None))
        if row is None:
            continue
        st, texts = answers.get(id(r), ('error:unsent', []))
        row['requests'] += 1
        row['answered'] += st in FAIL_OK_STATUSES
        lw, rw, qt = row['g'].left.split()[-1], row['g'].right.split()[0], _tokens(r.source.query)
        row['insertions'] += sum(1 for t in texts if _tokens(t) != qt and _insertion_between(t, lw, rw, words))
    live = {k for k, r in rows.items() if r['insertions'] or not r['answered']}
    return {'live': live, 'dead': sorted(k for k in rows if k not in live),
            'rows': [{k: v for k, v in r.items() if k != 'g'} for r in rows.values()]}


async def run_seed(seed: str, country: str = 'gb', language: str = 'en', city: str = 'London', limit: int = LIMIT, prio: int = 0,
                   out_dir: str = None, parser: SuffixParserEN = None) -> dict:
    """Один сид: проба мест + сборка списка → очередь карты → отправка до лимита → summary (числа)."""
    t0 = time.time()
    seed = ' '.join(seed.lower().split())
    P, M = parser or SuffixParserEN(lang=language), map_data()
    _city, uule, _canon = _resolve_geo(country, city)
    sender = get_sender()
    S = {'inflight': 0, 'samples': [], 'statuses': collections.Counter(), 'by_parser': collections.Counter(),
         'by_agent': collections.Counter(), 'by_ip': collections.Counter(), 'lost': 0, 'new': 0}
    found, trace, probe_ans, lost_seen = {}, [], {}, set()
    Q = {'q': None}

    def lose(r):
        q = Q['q']
        if q is not None and r.i >= 0 and r.i in q.debt and id(r) not in lost_seen:
            lost_seen.add(id(r))
            q.on_lost(r)
            S['lost'] += 1

    async def fetch(r, client, agent, last, label):
        sq, probe = r.source, r.block == 'IPROBE' and Q['q'] is None
        S['inflight'] += 1
        if not probe:
            S['samples'].append(S['inflight'])
        t = time.time()
        try:
            results, st, _http = await P.fetch_suggestions_ex(sq.query, country, language, client, agent, sq.cp_override, uule=uule,
                                                              extra_params=getattr(sq, 'extra_params', None))
        finally:
            S['inflight'] -= 1
        texts = [str(x) for x in (results or [])]
        ok = st in FAIL_OK_STATUSES
        retry = (st in BLOCK_STATUSES or st.startswith('error:')) and not last      # так решает отправитель (send_pool_en._after)
        if retry:
            return st
        y = None
        if probe:
            probe_ans[id(r)] = (st, texts)
        elif ok:
            y = Q['q'].on_response(r, texts)
            S['new'] += y
        else:
            lose(r)
        S['statuses'][st] += 1
        S['by_parser'][r.parser] += 1
        S['by_agent'][agent] += 1
        S['by_ip'][label] += 1
        n = len(trace) + 1
        for x in texts:
            if x not in found:
                found[x] = (n, r.parser, agent, r.block, r.link, r.text)
        trace.append({'n': n, 'parser': r.parser, 'agent': agent, 'block': r.block, 'link': r.link, 'q': sq.query, 'cp': r.cursor,
                      'extra': r.extra, 'status': st, 'got': len(texts), 'new': y, 'ip': label, 'ms': round((time.time() - t) * 1000),
                      't': round(time.time() - t0, 3)})
        return st

    def unsent(r, agent, status):
        if r.block == 'IPROBE' and Q['q'] is None:
            probe_ans.setdefault(id(r), (status, []))
        else:
            lose(r)
        S['statuses'][status] += 1

    run = sender.open_run(fetch, unsent, name=f'test: {seed}'[:60], prio=prio, fail_share=FAIL_SHARE, planned=lambda: limit)
    try:
        # 0. проба мест инфикса и одновременно сборка списка запросов (в отдельном потоке: отправка пробы не ждёт)
        probes = probe_requests(ROOT, seed)
        by_agent = collections.defaultdict(list)
        for r in probes:
            by_agent[r.agent].append(r)
        stages = [run.submit(a, plan, f'probe_{a}') for a, plan in by_agent.items()]
        build = asyncio.create_task(asyncio.to_thread(requests_from_generators, ROOT, seed, M['links']))
        for s in stages:
            await s.wait()
        t_probe = time.time() - t0
        requests = await build
        t_build = time.time() - t0
        gaps = live_gaps_of(seed, probes, probe_ans) if probes else {'live': set(), 'dead': [], 'rows': []}
        built = len(requests)
        if probes:
            requests = drop_dead_gaps(requests, gaps['live'])
        # 1. очередь карты: проба входит в лимит
        q = RequestQueue(seed, requests, M['tables'], M['rules'], limit)
        for r in probes:
            st, texts = probe_ans.get(id(r), ('error:unsent', []))
            q.already_sent(r, texts if st in FAIL_OK_STATUSES else [])
        Q['q'] = q
        t_queue = time.time() - t0
        # 2. отправка: следующий запрос очередь выбирает прямо перед отправкой
        stage = run.attach_source(lambda: [(r, r.agent) for r in q.next_batch()], name='map', agent='mix',
                                  remaining=lambda: max(0, limit - len(q.order)))
        await stage.wait()
    finally:
        run.close()
    sec = time.time() - t0
    z = sorted(S['samples'])
    summary = {
        'build': TEST_PARSER_EN_BUILD, 'send_pool': SEND_POOL_EN_BUILD, 'seed': seed, 'region': [country, city], 'limit': limit,
        'seconds': round(sec, 1), 'probe_s': round(t_probe, 1), 'build_s': round(t_build, 1), 'queue_ready_s': round(t_queue, 1),
        'sent_by_queue': len(q.order), 'sent_total': run.sent, 'retried': run.retried, 'lost': S['lost'], 'aborted': run.aborted,
        'statuses': dict(S['statuses']), 'by_parser': dict(S['by_parser']), 'by_agent': dict(S['by_agent']),
        'candidates': len(q.R), 'built': built, 'probe_requests': len(probes), 'gaps_live': sorted(gaps['live']), 'gaps_dead': gaps['dead'],
        'suggestions': len(found), 'new_counted': S['new'],
        'in_flight': {'median': z[len(z) // 2] if z else 0, 'p90': z[int(len(z) * 0.9)] if z else 0, 'max': z[-1] if z else 0},
        'ips_used': len(S['by_ip']), 'ip_max': max(S['by_ip'].values()) if S['by_ip'] else 0,
        'stages': [s.log_row() for s in run.stages], 'at': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(t0)),
    }
    if out_dir:
        d = os.path.join(out_dir, time.strftime('%Y%m%d-%H%M%S', time.gmtime(t0)) + '-' + slug_of(seed))
        os.makedirs(d, exist_ok=True)
        with gzip.open(os.path.join(d, 'found.jsonl.gz'), 'wt', encoding='utf-8') as f:
            for k, (n, p, a, b, link, text) in found.items():
                f.write(json.dumps({'keyword': k, 'n': n, 'parser': p, 'agent': a, 'block': b, 'link': link, 'query': text}, ensure_ascii=False) + '\n')
        with gzip.open(os.path.join(d, 'trace.jsonl.gz'), 'wt', encoding='utf-8') as f:
            for row in trace:
                f.write(json.dumps(row, ensure_ascii=False) + '\n')
        json.dump(summary, open(os.path.join(d, 'summary.json'), 'w', encoding='utf-8'), ensure_ascii=False, indent=1)
        summary['dir'] = os.path.basename(d)
    return summary


async def run_seeds(seeds, out_dir, country, language, city, limit, pause):
    P, out = SuffixParserEN(lang=language), []
    for i, seed in enumerate(seeds):
        if i and pause:
            await asyncio.sleep(pause)
        s = await run_seed(seed, country, language, city, limit, 0, out_dir, P)
        out.append(s)
        ok = sum(v for k, v in s['statuses'].items() if k in FAIL_OK_STATUSES)
        print(f"{s['seed'][:41]:41} {s['seconds']:5.1f} с (проба {s['probe_s']}, список {s['build_s']}); запросов {s['sent_by_queue']} + повторов {s['retried']}, "
              f"ответов {ok}, потеряно {s['lost']}; подсказок {s['suggestions']}; в пути обычно {s['in_flight']['median']}, до {s['in_flight']['max']}; "
              f"адресов {s['ips_used']}, с адреса до {s['ip_max']}; статусы {s['statuses']}; остановлен {s['aborted']}", flush=True)
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description='Тестовый английский парсер: карта на 3 000 запросов + общая отправка')
    ap.add_argument('--out-base', required=True)
    ap.add_argument('--seeds', required=True, help='сиды через вертикальную черту')
    ap.add_argument('--country', default='gb')
    ap.add_argument('--language', default='en')
    ap.add_argument('--city', default='London')
    ap.add_argument('--limit', type=int, default=LIMIT)
    ap.add_argument('--pause', type=float, default=0.0, help='пауза между сидами, с (0 — подряд, как пользователь без остановок)')
    a = ap.parse_args(argv)
    seeds = [' '.join(x.split()) for x in a.seeds.split('|') if x.strip()]
    out_dir = os.path.join(a.out_base, 'test-parser')
    os.makedirs(out_dir, exist_ok=True)
    print(f'{TEST_PARSER_EN_BUILD}, {SEND_POOL_EN_BUILD}: сидов {len(seeds)}, регион {a.country} / {a.city}, лимит {a.limit}', flush=True)
    res = asyncio.run(run_seeds(seeds, out_dir, a.country, a.language, a.city, a.limit, a.pause))
    print(f"ВСЁ: сидов {len(res)}; время на сид от {min(r['seconds'] for r in res)} до {max(r['seconds'] for r in res)} с", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
