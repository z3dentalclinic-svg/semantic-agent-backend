"""
Map Check EN v0.1 — ЖИВЫЕ ЗАПРОСЫ: итоговая проверка новой карты на сидах, которых в её сборке не было (передача «пересборка карты EN без подгонки», 01.01.2027).

Одни и те же сиды подряд идут двумя картами: прежняя (parser/map_en, очередь request_queue_en) и новая (parser/map_en2, очередь map_queue_en). Прогон тот же, что у тестового
парсера (parser/test_parser_en.py): те же генераторы, отправка, лимит 3 000. Карта, генераторы, парсеры, фильтры и сервис не меняются и не перезапускаются.
Запускается только после «да» Andrew. Ждёт свободного пула. Платных запросов нет. Ответы — зашифрованными; на экран — только числа.

    python -m parser.map_check_en --out-base ПАПКА --wait-hours 12        задание — ops/map_check_en_job.json
"""
import argparse
import asyncio
import csv
import gzip
import json
import os
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
_extra = os.environ.get('EN_EXTRA_SITE')
if _extra and os.path.isdir(_extra) and _extra not in sys.path:
    sys.path.append(_extra)

from parser.limit_live_en import active, place_of, pool_free, slug_of                    # noqa: E402
from parser.map_crawl_en import marked, pack9, with_marks                                # noqa: E402
from parser.map_data_en import write                                                     # noqa: E402
from parser.map_queue_en import MAP_QUEUE_EN_BUILD, MapQueue                             # noqa: E402
from parser.request_queue_en import MapTables, RequestQueue, load_rules                  # noqa: E402

# MAP_CHECK_EN_BUILD = 'map_check_en_0.1'
# MAP_CHECK_EN_BUILD = 'map_check_en_0.2'        # у прогона могут быть свои настройки очереди (поле queue)
# MAP_CHECK_EN_BUILD = 'map_check_en_0.3'        # judge: 'stored' (буквы фильтров из готового итога сида) или 'layers' (живые слои); free: таблица «свободных мест» без этого сида
MAP_CHECK_EN_BUILD = 'map_check_en_0.4'          # настройки очереди 0.4 (cuts, hope) — в поле queue прогона; у прогона может быть свой лимит
DIRS = {'старая': 'map_en', 'новая': 'map_en2'}


def extras(it, out_base):
    """Настройки версий 0.2 и 0.3 для одного прогона: кто отвечает за слова сида и таблица «свободных мест» (обе — без проверяемого сида)."""
    from parser.map_words_en import Layers, Stored, letters_table
    o, slug = {}, slug_of(it['seed'])
    if it.get('judge') == 'stored':
        f = next((x for x in (os.path.join(out_base, f'{t}-{slug}', 'result.jsonl.gz') for t in ('n0', 'w9', 'w8')) if os.path.isfile(x)), None)
        o['judge'] = Stored(it['seed'], f, letters_table(slug)) if f else None
    elif it.get('judge') == 'layers':
        o['judge'] = Layers(it['seed'], quals=it.get('quals'), table=letters_table(slug))
    if it.get('free'):
        d = json.load(open(os.path.join(ROOT, 'parser', 'map_en2', 'map_free_en.json'), encoding='utf-8'))
        o['free'] = {'edges': d['edges'], **((d.get('without') or {}).get(slug) or {'raw': d['raw'], 'vol': d['vol']})}
    return o


def load_map(name, out_base=None):
    """name: «старая», «новая» или «без:СИД» — карта 21 сида, собранная без этого сида (ops/map_loo_en.tar.xz): так на 21 сиде видно, чего ждать на новом."""
    if name.startswith('без:'):
        base = os.path.join(out_base, 'map-check', 'loo'); d = os.path.join(base, name[4:])
        if not os.path.isdir(d):
            import tarfile
            os.makedirs(base, exist_ok=True)
            with tarfile.open(os.path.join(ROOT, 'ops', 'map_loo_en.tar.xz')) as x:
                x.extractall(base, filter='data')
    else:
        d = os.path.join(ROOT, 'parser', DIRS[name])
    rows = list(csv.DictReader(open(os.path.join(d, 'map_links_en.csv'), encoding='utf-8-sig')))
    return {'links': [r['link'] for r in rows if r['role'] == 'map'], 'tables': MapTables.load(d), 'rules': load_rules(os.path.join(d, 'map_rules_en.json'))}


async def work(job, out_base, seal_out=True):
    import parser.test_parser_en as T
    plain, keep = T.RequestQueue, dict(T.map_data())
    for r in job['runs']:
        r['mp'] = f"без:{slug_of(r['seed'])}" if r.get('loo') else r['map']                     # какая карта на самом деле
    maps = {m: load_map(m, out_base) for m in sorted({r['mp'] for r in job['runs']})}
    base = os.path.join(out_base, 'map-check', job['tag'])
    os.makedirs(base, exist_ok=True)
    for n, it in enumerate(job['runs']):
        seed, m, lim = it['seed'], it['map'], int(it.get('limit') or job['limit'])
        d = os.path.join(base, f"{n:02d}-{'new' if m == 'новая' else 'old'}-{slug_of(seed)}")
        f = os.path.join(d, 'answers.jsonl.gz')
        if os.path.isfile(f):
            print(f'{n:02d} {m} «{seed}»: уже есть', flush=True); continue
        os.makedirs(d, exist_ok=True)
        if n and job.get('pause'):
            await asyncio.sleep(job['pause'])
        last, rows, P, at, cpu = {}, [], T.SuffixParserEN(lang=job['language']), {}, [0., 0.]                 # cpu: секунд счёта очереди — выбор запросов, разбор ответов
        # cls = type('Q', (MapQueue,), {'opts': maps[m]['rules'].get('queue') or {}}) if m == 'новая' else RequestQueue        (0.1)
        cls = type('Q', (MapQueue,), {'opts': {**(maps[it['mp']]['rules'].get('queue') or {}), **(it.get('queue') or {}), **extras(it, out_base)}}) if m == 'новая' else RequestQueue
        Q = marked(cls, rows, with_marks(P))
        T._MAP.clear(); T._MAP.update(maps[it['mp']])

        class Timed(Q):                                                   # на какой секунде пришёл ответ номер 3 000 (и каждая тысяча)
            def next_batch(self, *a, **k):
                c0 = time.perf_counter()
                y = super().next_batch(*a, **k)
                cpu[0] += time.perf_counter() - c0
                return y

            def on_response(self, *a, **k):
                c0 = time.perf_counter()
                y = super().on_response(*a, **k)
                cpu[1] += time.perf_counter() - c0
                n_ = len(rows)
                if n_ % 1000 == 0 and n_ not in at:
                    at[n_] = round(time.time() - t0, 1)
                return y
        T.RequestQueue = lambda *a, _Q=Timed, **k: last.setdefault('q', _Q(*a, **k))
        t0 = time.time()
        try:
            s = await T.run_seed(seed, it['country'], job['language'], it.get('city'), lim, 0, d, P)
        finally:
            T.RequestQueue = plain
            T._MAP.clear(); T._MAP.update(keep)
        q = last.get('q')
        used = dict(getattr(q, 'used', {})) if q is not None else {}
        with gzip.open(f + '.tmp', 'wt', encoding='utf-8') as g:
            g.write(json.dumps({'seed': seed, 'map': m, 'loo': bool(it.get('loo')), 'region': [it['country'], it.get('city')], 'limit': lim, 'name': it.get('name') or '', 'seconds': s['seconds'], 'at': at, 'used': used, 'aborted': s['aborted'],
                                'accept': [[list(c), round(v, 3)] for c, v in sorted((getattr(q, 'accept', None) or {}).items())], 'judge_sec': getattr(getattr(q, 'o', {}).get('judge'), 'sec', None), 'tops': getattr(q, 'tops', None), 'cpu': [round(x, 2) for x in cpu],
                                'echo': [[list(g[0]), g[1], q.echo_m[g], n_] for g, n_ in getattr(q, 'echo_n', {}).items()]}, ensure_ascii=False) + '\n')
            for r in rows:
                g.write(json.dumps(r, ensure_ascii=False) + '\n')
        os.replace(f + '.tmp', f if not s['aborted'] else f + '.partial')
        ok = sum(v for k, v in s['statuses'].items() if k in ('ok', 'empty'))
        print(f"{n:02d} {m:6} {it.get('name') or ''}{' (карта без этого сида)' if it.get('loo') else ''} «{seed}», {it['country']}, лимит {lim}: {s['seconds']} с (список готов на {s['queue_ready_s']} с; по тысячам: {at}); запросов {s['sent_by_queue']}, сверх карты {used}; "
              f"ответов {ok}, повторов {s['retried']}, потеряно {s['lost']}; подсказок {s['suggestions']}; с адреса до {s['ip_max']}; остановлен {s['aborted']}; счёт очереди {cpu[0]:.1f}+{cpu[1]:.1f} с; слои фильтров {getattr(getattr(q, 'o', {}).get('judge'), 'sec', None)} {getattr(getattr(q, 'o', {}).get('judge'), 'err', '') or ''}", flush=True)
        if s['aborted']:
            return 1
        if seal_out:
            o = os.path.join(out_base, 'map-rebuild'); os.makedirs(o, exist_ok=True)
            write(o, f"check-{job['tag']}-{n:02d}-{'new' if m == 'новая' else 'old'}-{slug_of(seed)}", pack9(f), time.time())
    print('ВСЁ', flush=True)
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--wait-hours', type=float, default=0); ap.add_argument('--job', default='map_check_en_job.json')
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', a.job), encoding='utf-8'))
    t0, said, free_since, need = time.time(), '', None, float(job.get('cool_sec', 300))
    while True:
        why = pool_free(a.out_base) or next((f'идёт живой прогон ({u})' for u in ('fgs-limit-mix', 'fgs-limit-live', 'fgs-map-crawl') if active(u)), '')
        if why:
            free_since = None
            if why != said:
                print(f"{time.strftime('%H:%M:%S')} жду: {why}", flush=True); said = why
        else:
            free_since = free_since or time.time()
            if time.time() - free_since >= need:
                break
        if time.time() - t0 > a.wait_hours * 3600:
            print('не дождался свободного пула — не запущено', flush=True); return 1
        time.sleep(20)
    print(f"{time.strftime('%H:%M:%S')} старт: {MAP_CHECK_EN_BUILD}, {MAP_QUEUE_EN_BUILD}; прогонов {len(job['runs'])}, лимит {job['limit']}", flush=True)
    try:
        return asyncio.run(work(job, a.out_base))
    except Exception as e:                                    # noqa: BLE001 — текст ошибки может содержать подсказку
        print(f'ошибка {place_of(e)}', flush=True); return 1


if __name__ == '__main__':
    raise SystemExit(main())
