"""
planner_en.py — частота ключей по планировщику Google для итога английской цепочки (Andrew, 23.12.2026: «частотные они или нет?»).

Берёт из итогов прогона (ops/planner_en_job.json: тег, сиды) ключи, которых коснулась правка L2.5 0.8: судья поставил «нет»
(оценка ≤ 10) при оценке парсинга ниже 0,70. Для сравнения — ровная выборка остальных годных ключей тех же сидов.
Частоту даёт модуль сервиса utils/keyword_planner.py (planner_metrics); он только читается, сервис не трогается.
Запросы к Google бесплатны. На экран — числа; ключи с частотой — зашифрованной выгрузкой, как в parser/export_en.py.
"""
import argparse
import asyncio
import gzip
import hashlib
import importlib.util
import json
import os
import re
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from parser.export_en import WIDTH, seal                                                  # noqa: E402
from parser.raw_count_en import slug_of                                                   # noqa: E402

# PLANNER_EN_BUILD = 'planner_en_0.1'                     # только частота списка ключей
# PLANNER_EN_BUILD = 'planner_en_0.2'                     # + режим «ideas»: приходят ли ключи в ответ планировщика на сам сид
# PLANNER_EN_BUILD = 'planner_en_0.3'                     # ответ планировщика сохраняется на сервере (для цепочки); режим «volume» — частота всех ключей сида
# PLANNER_EN_BUILD = 'planner_en_0.4'                     # по фразе «iphone repair» Google данных не даёт (ни идей, ни частоты), по «iphone repairs» — даёт:
#                                                           job["instead"] — какой формой спросить идеи, job["swap"] — какое слово заменить в ключе для частоты
PLANNER_EN_BUILD = 'planner_en_0.5'                       # 02.01.2027: в режиме «ideas» job["countries"] — только эти страны (новые сиды — Великобритания)
NO_MAX, WEAK = 10, 0.70                                   # граница правки L2.5 0.8 (см. filters/l2_5_filter_en.py)
MAX_WORDS, MAX_CHARS = 10, 80                             # пределы Google Ads на один ключ
BAD = re.compile(r"[^\w\s&'’$#+\-/.]", re.U)              # знаки, которые Google Ads не принимает


def clean(k):
    return ' '.join(BAD.sub(' ', k).split())


def fits(k):
    return bool(k) and len(k) <= MAX_CHARS and len(k.split()) <= MAX_WORDS


async def ask(mod, keys, country, depth=0):
    """Замер пачки; если Google отверг пачку из-за ключа, она делится пополам, пока не найдётся виновный."""
    r = await mod.planner_metrics(keys, country, 'en')
    if r.get('skipped'):
        raise SystemExit('планировщик на сервере выключен')
    if r.get('error') and len(keys) > 1 and depth < 9 and re.search(r'INVALID|KEYWORD', r['error']):
        a, sa, ba = await ask(mod, keys[:len(keys) // 2], country, depth + 1)
        b, sb, bb = await ask(mod, keys[len(keys) // 2:], country, depth + 1)
        a.update(b)
        return a, sa or sb, ba + bb
    if r.get('error'):
        return r.get('metrics') or {}, r.get('stats') or {}, [re.sub(r'\d[\d-]{5,}', '…', r['error'])[:160]]
    return r['metrics'], r['stats'], []


COUNTRIES = (('мир', ''), ('Ирландия', 'ie'), ('Великобритания', 'gb'), ('США', 'us'))


def send(pack):
    data = gzip.compress(json.dumps(pack, ensure_ascii=False).encode('utf-8'), 9)
    z = seal(data, os.path.join(ROOT, 'ops', 'export_pub.pem'))
    print(f"#EK planner {hashlib.sha256(data).hexdigest()} {len(data)} {z['key']}")
    for i in range(0, len(z['data']), WIDTH):
        print(f"#ED planner {z['data'][i:i + WIDTH]}")


async def ideas(a, job, mod):
    """Режим «ideas»: каждый сид — в планировщик, как делает сервис (planner_ideas), только без предела в 3 страницы;
    ответ выгружается целиком (зашифрованно, с порядком и частотой), сверка с ключами — уже на месте."""
    mod.IDEAS_MAX_PAGES = job.get('pages', 12)
    t0, out, stats = time.time(), {}, {}
    if job.get('probe'):                                  # фразы, написанные вручную: отвечает ли планировщик на саму тему
        m, _st, bad = await ask(mod, job['probe'], '')
        for q in job['probe']:
            r = await mod.planner_ideas(q, '', 'en')
            print(f"проба «{q}»: частота {(m.get(q) or {}).get('volume')}, идей {len(r.get('ideas') or [])}, страниц {(r.get('stats') or {}).get('pages')}{'; ошибка ' + str(r.get('error'))[:120] if r.get('error') else ''}", flush=True)
    # for name, code in COUNTRIES:                        (0.4)
    for name, code in [c for c in COUNTRIES if c[0] in (job.get('countries') or [n for n, _ in COUNTRIES])]:    # 0.5
        for seed in job['seeds']:
            if time.time() - t0 > job.get('limit_s', 330):
                print(f'!! не успел: {name}, сид {job["seeds"].index(seed) + 1} из {len(job["seeds"])}')
                continue
            r = await mod.planner_ideas((job.get('instead') or {}).get(seed) or seed, code, 'en')
            if r.get('skipped'):
                raise SystemExit('планировщик на сервере выключен')
            st = r.get('stats') or {}
            out.setdefault(seed, {})[name] = [[i['keyword'], i.get('volume')] for i in r.get('ideas') or []]
            stats.setdefault(seed, {})[name] = {**{k: st.get(k) for k in ('ideas', 'pages', 'geo', 'language', 'api_version')}, 'error': r.get('error')}
            err = re.sub(r'\d[\d-]{5,}', '…', r.get('error') or '')[:160]
            print(f"{name}, сид {job['seeds'].index(seed) + 1}: идей {len(out[seed][name])}, страниц {st.get('pages')}, {st.get('wall')} с{'; ошибка ' + err if err else ''}", flush=True)
    if job.get('save'):                                   # 0.3: закрытый файл на сервере — вход для цепочки фильтров (chain_run_en, "extra": "planner")
        d = os.path.join(a.out_base, 'planner')
        os.makedirs(d, exist_ok=True)
        for seed, by in out.items():
            f = os.path.join(d, slug_of(seed) + '.json.gz')
            with gzip.open(f + '.tmp', 'wt', encoding='utf-8') as g:
                json.dump({'seed': seed, 'asked': (job.get('instead') or {}).get(seed) or seed, 'when': time.strftime('%Y-%m-%d %H:%M'), 'build': PLANNER_EN_BUILD, 'ideas': by}, g, ensure_ascii=False)
            os.replace(f + '.tmp', f)
        print(f"сохранено на сервере: {len(out)} сидов, разных ключей {sum(len({k for v in by.values() for k, _ in v}) for by in out.values())}")
    send({'keys': [], 'raw_union': 0, 'records': 0, 'ideas': out, 'stats': stats})
    return 0


async def volume(a, job, mod):
    """Режим «volume»: частота всех годных и спорных ключей сида (итог прогона job['tag']) и ключей, которых в нём нет, но они нужны
    (job['want'] — отпечатки: мусор, отложенные, снятые первой чисткой). На экран — числа, ключи — зашифрованной выгрузкой."""
    names = job.get('countries') or [n for n, _ in COUNTRIES]
    want, rows, orig = set(job.get('want') or []), {}, {}
    hh = lambda s, k: hashlib.sha256(f'want|{s}|{k}'.encode('utf-8')).hexdigest()[:12]
    for seed in job['seeds']:
        base = os.path.join(a.out_base, f"{job['tag']}-{slug_of(seed)}")
        got = set()
        with gzip.open(os.path.join(base, 'result.jsonl.gz'), 'rt', encoding='utf-8') as f:
            for x in f:
                o = json.loads(x)
                if o['label'] in ('VALID', 'GREY') or hh(seed, o['keyword']) in want:
                    got.add(o['keyword'])
        with gzip.open(os.path.join(base, 'glue.jsonl.gz'), 'rt', encoding='utf-8') as f:
            got |= {k for x in f for k in [json.loads(x)['keyword']] if hh(seed, k) in want}
        rows[seed] = {k: {} for k in sorted(got)}
        for k in got:
            q = clean(k)
            if seed in (job.get('swap') or {}):               # 0.4: число слова меняет только запрос к Google; близкие формы он считает одной строкой
                a_, b_ = job['swap'][seed]
                if a_ not in q.split():
                    continue
                q = ' '.join(b_ if w == a_ else w for w in q.split())
            if fits(q):
                orig.setdefault(q, []).append((seed, k))
    keys = sorted(orig)
    print(f"сидов {len(rows)}, ключей {sum(map(len, rows.values()))}, к запросу разных {len(keys)}", flush=True)
    n_asked = {s: 0 for s in rows}
    for q, L in orig.items():
        for s, _k in L:
            n_asked[s] += 1
    for name in names:
        code, t0 = dict(COUNTRIES)[name], time.time()
        m, st, bad = await ask(mod, keys, code)
        for q, x in m.items():
            for s, k in orig.get(q, ()):
                rows[s][k][name] = x.get('volume') or 0
        print(f"{name}: ответ по {len(m)} из {len(keys)}, с частотой {sum(1 for x in m.values() if x.get('volume'))}; ошибки {bad or 'нет'}; {time.time() - t0:.0f} с", flush=True)
    order = [n for n, _ in COUNTRIES if n in names]
    pack = {s: {k: [v.get(n) for n in order] for k, v in d.items()} for s, d in rows.items()}
    send({'keys': [], 'raw_union': 0, 'records': 0, 'countries': order, 'volume': pack, 'asked': n_asked})
    return 0


async def work(a):
    job = json.load(open(os.path.join(ROOT, 'ops', 'planner_en_job.json'), encoding='utf-8'))
    sp = importlib.util.spec_from_file_location('kp', os.path.join(a.app, 'utils', 'keyword_planner.py'))
    mod = importlib.util.module_from_spec(sp)
    sys.modules['kp'] = mod
    sp.loader.exec_module(mod)
    print(f"{PLANNER_EN_BUILD}: модуль планировщика {mod.BUILD}, настроен: {'да' if mod.is_configured() else 'нет'}")
    if job.get('mode') == 'ideas':
        return await ideas(a, job, mod)
    if job.get('mode') == 'volume':
        return await volume(a, job, mod)
    rows, skipped = [], 0
    for seed in job['seeds']:
        with gzip.open(os.path.join(a.out_base, f"{job['tag']}-{slug_of(seed)}", 'result.jsonl.gz'), 'rt', encoding='utf-8') as f:
            R = [json.loads(x) for x in f]
        hit = [o for o in R if o.get('l25_score') is not None and o['l25_score'] <= NO_MAX and (o.get('f') or 0) < WEAK]
        ids = {o['keyword'] for o in hit}
        rest = sorted((o for o in R if o['label'] == 'VALID' and o['keyword'] not in ids), key=lambda o: hashlib.sha1(o['keyword'].encode()).hexdigest())
        for g, part in (('правка', hit), ('выборка', rest[:job.get('sample', 100)])):
            for o in part:
                q = clean(o['keyword'])
                rows.append([o['keyword'], g, seed, o['label'], q if fits(q) else None, {}])
                skipped += not fits(q)
    keys = sorted({r[4] for r in rows if r[4]})
    print(f'ключей {len(rows)}, к запросу {len(keys)}, длиннее 10 слов или 80 знаков (Google Ads таких не принимает) {skipped}')
    stats = {}
    for name, code in COUNTRIES:
        t0 = time.time()
        m, st, bad = await ask(mod, keys, code)
        stats[name] = {k: st.get(k) for k in ('requested', 'returned', 'with_volume', 'merged_rows', 'currency', 'geo', 'language', 'api_version')}
        for r in rows:
            x = m.get(r[4]) if r[4] else None
            if x:
                r[5][name] = [x.get('volume'), len(x.get('merged_with') or []), x.get('competition'), x.get('cpc'), (x.get('merged_with') or [])[:6]]
        n = {}
        for g in ('правка', 'выборка'):
            v = [r[5].get(name, [None])[0] for r in rows if r[1] == g and r[3] == 'VALID' and r[4]]
            n[g] = f"годных спрошено {len(v)}, с частотой {sum(1 for x in v if x)}"
        print(f"{name}: ответ по {len(m)} из {len(keys)}; правка: {n['правка']}; выборка: {n['выборка']}; ошибки {bad or 'нет'}; {time.time() - t0:.0f} с", flush=True)
    send({'keys': rows, 'raw_union': 0, 'records': 0, 'stats': stats})
    return 0


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    ap.add_argument('--app', required=True)
    raise SystemExit(asyncio.run(work(ap.parse_args())))
