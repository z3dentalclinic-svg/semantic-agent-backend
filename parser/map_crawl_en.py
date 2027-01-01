"""
Map Crawl EN v0.1 — ЖИВЫЕ ЗАПРОСЫ: обучающие ответы Google для пересборки карты EN (передача «пересборка карты EN без подгонки», 01.01.2027).

Зачем. На прежних и на новых сидах потерянные ключи прячутся за полными ответами: у 94% потерянных ключей «после сида» ответ на первые две буквы полный.
Достать их можно только делением полного ответа следующей буквой, а таких ответов в архиве нет: исследование дальше пар не шло. Здесь один раз собираются глубокие
ответы по обучающим сидам — потом любые правила карты считаются без сети.

Что делает. Тот же тестовый парсер, что и карта на 3 000 (parser/test_parser_en.py), с опытной очередью «карта + деление полных ответов» (parser/limit_mix_en.py,
режим deep), но с большим лимитом. Карта, генераторы, парсеры, фильтры и сервис не меняются. Темп — общая отправка send_pool_en: не больше 2 900 запросов с адреса
за 15 минут. Ждёт, пока пул свободен; готовый сид второй раз не спрашивает. Платных запросов нет. На экран — только числа.

    python -m parser.map_crawl_en --out-base ПАПКА --wait-hours 14        задание — ops/map_crawl_en_job.json
"""
import argparse
import asyncio
import glob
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
from parser.limit_mix_en import LIMIT_MIX_EN_BUILD, pack, recorded                       # noqa: E402
from parser.map_crawl_queue_en import MAP_CRAWL_QUEUE_EN_BUILD, CrawlQueue               # noqa: E402
from parser.map_data_en import write                                                     # noqa: E402

# MAP_CRAWL_EN_BUILD = 'map_crawl_en_0.1'
MAP_CRAWL_EN_BUILD = 'map_crawl_en_0.2'          # 0.2: очередь map_crawl_queue_en — ещё другая форма сида и замер «сид без одного слова»; лимит тот же


def ready(d):
    """Готовая попытка сида: файл ответов дописан до конца (переименован после записи)."""
    f = glob.glob(os.path.join(d, 'answers.jsonl.gz'))
    return f[0] if f else ''


async def work(job, out_base, seal_out=True):
    import parser.test_parser_en as T
    plain, base = T.RequestQueue, os.path.join(out_base, 'map-crawl', job['tag'])
    os.makedirs(base, exist_ok=True)
    P, bad = T.SuffixParserEN(lang=job['language']), 0
    for n, it in enumerate(job['runs']):
        seed, lim = it['seed'], int(it.get('limit') or job['limit'])
        d = os.path.join(base, f"{slug_of(seed)}-{it['country']}-{lim}")
        if ready(d):
            print(f'{n:02d} «{seed}»: уже есть', flush=True); continue
        os.makedirs(d, exist_ok=True)
        last, rows = {}, []
        # Q = recorded(type('Q', (MixQueue,), {'opts': job.get('opts') or {}}), rows)          (0.1)
        Q = recorded(type('Q', (CrawlQueue,), {'opts': job.get('opts') or {}}), rows)
        T.RequestQueue = lambda *a, _Q=Q, **k: last.setdefault('q', _Q(*a, **k))
        try:
            s = await T.run_seed(seed, it['country'], job['language'], it.get('city'), lim, 1, d, P)
        finally:
            T.RequestQueue = plain
        q = last.get('q')
        used = dict(getattr(q, 'used', {})) if q is not None else {}
        f = os.path.join(d, 'answers.jsonl.gz')
        with gzip.open(f + '.tmp', 'wt', encoding='utf-8') as g:
            g.write(json.dumps({'seed': seed, 'region': [it['country'], it.get('city')], 'mode': 'deep', 'limit': lim, 'seconds': s['seconds'], 'used': used, 'aborted': s['aborted'],
                                'left': len(getattr(q, 'cand', ()) or ()), 'forms': getattr(q, 'forms', None)}, ensure_ascii=False) + '\n')
            for r in rows:
                g.write(json.dumps(r, ensure_ascii=False) + '\n')
        ok = sum(v for k, v in s['statuses'].items() if k in ('ok', 'empty'))
        print(f"{n:02d} «{seed}», {it['country']}, лимит {lim}: {s['seconds']} с; запросов {s['sent_by_queue']}, из них деление {used}, осталось неспрошенных делений {len(getattr(q, 'cand', ()) or ())}, других форм сида {len(getattr(q, 'forms', None) or ())}; "
              f"ответов {ok}, повторов {s['retried']}, потеряно {s['lost']}; подсказок {s['suggestions']}; с адреса до {s['ip_max']}; остановлен {s['aborted']}", flush=True)
        if s['aborted']:                                                                 # сбои или блокировка: неполную попытку не считаем готовой, адресам даём отдохнуть
            os.replace(f + '.tmp', f + '.partial'); bad += 1
            if bad >= 2:
                print('две остановки — прекращаю', flush=True); return 1
            await asyncio.sleep(float(job.get('rest_sec') or 900)); continue
        os.replace(f + '.tmp', f)
        if seal_out:
            o = os.path.join(out_base, 'map-rebuild'); os.makedirs(o, exist_ok=True)
            write(o, f"crawl-{job['tag']}-{slug_of(seed)}", pack(f), time.time())
        if job.get('pause'):
            await asyncio.sleep(job['pause'])
    print('ВСЁ', flush=True)
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--wait-hours', type=float, default=0); ap.add_argument('--job', default='map_crawl_en_job.json')
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', a.job), encoding='utf-8'))
    t0, said, free_since, need = time.time(), '', None, float(job.get('cool_sec', 300))
    while True:
        why = pool_free(a.out_base) or next((f'идёт живой прогон соседнего чата ({u})' for u in ('fgs-limit-mix', 'fgs-limit-live') if active(u)), '')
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
    print(f"{time.strftime('%H:%M:%S')} старт: {MAP_CRAWL_EN_BUILD}, {MAP_CRAWL_QUEUE_EN_BUILD}, {LIMIT_MIX_EN_BUILD}; сидов {len(job['runs'])}, лимит {job['limit']}", flush=True)
    try:
        return asyncio.run(work(job, a.out_base))
    except Exception as e:                                    # noqa: BLE001 — текст ошибки может содержать подсказку
        print(f'ошибка {place_of(e)}', flush=True); return 1


if __name__ == '__main__':
    raise SystemExit(main())
