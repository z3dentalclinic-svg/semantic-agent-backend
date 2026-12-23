"""
translate_en.py — перевод годных английских ключей на русский (Andrew, 23.12.2026: «вторая колонка — его перевод на русский»).

Перевод нужен только для просмотра глазами: на фильтры и списки он не влияет. Ключи берутся из итогов на сервере (прогоны job['tags']),
готовые переводы сохраняются (paid/translate.jsonl) и второй раз не оплачиваются. На экран — числа, ключи с переводом — зашифрованной
выгрузкой. Модель — самая дешёвая из рабочих (GPT-6 Luna); режим "sample" — проба нескольких моделей на одних и тех же ключах.
"""
import argparse
import gzip
import hashlib
import json
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from parser.chain_run_en import Budget, PaidStore, _l3, sha, slug_of                      # noqa: E402
from parser.export_en import WIDTH, seal                                                  # noqa: E402

TRANSLATE_EN_BUILD = 'translate_en_0.1'
MODEL_SPEC = 'gpt-6-luna:low'
BATCH, THREADS = 50, 48
# тема запросов по-русски — чтобы одни и те же слова переводились одинаково
TOPICS = {
    'mobile tyre fitting near me': 'выездной шиномонтаж рядом со мной', 'car hire no deposit': 'аренда машины без залога', 'import car from uk': 'ввезти машину из великобритании',
    'solicitors london': 'юристы в лондоне', "best women's running shoes": 'лучшие женские беговые кроссовки', 'can you take ibuprofen': 'можно ли принимать ибупрофен',
    'rtx 3060 price': 'цена rtx 3060', 'what is a heat pump': 'что такое тепловой насос', 'is it worth getting solar panels': 'стоит ли ставить солнечные панели',
    'how much does it cost to replace a boiler': 'сколько стоит заменить котёл', 'epson et 2850 driver download': 'скачать драйвер epson et 2850',
    'samsung galaxy s21 screen repair': 'ремонт экрана samsung galaxy s21', 'iphone repair': 'ремонт iphone'}
SYSTEM = """Ты переводишь с английского на русский поисковые запросы людей. Перевод читает владелец проекта, который плохо знает английский: по нему он решает, подходит ли запрос.

Правила:
1. Передай смысл запроса целиком: все слова, отрицания, числа, места. Ничего не добавляй, не пропускай, не исправляй и не объясняй.
2. Пиши так, как это набрал бы человек по-русски: коротко, маленькими буквами, без кавычек и без точки в конце.
3. Марки, модели, сайты и названия фирм оставляй латиницей (iphone, rtx 3060, halfords). Известные города и страны пиши по-русски (london — лондон, ireland — ирландия), малоизвестные места оставляй латиницей.
4. Если запрос оборван, с ошибкой или с неправильным порядком слов, переведи по смыслу то, что в нём есть.

Ответ: ровно столько строк, сколько запросов, каждая в виде «номер|перевод», в том же порядке. Больше ничего не пиши."""


def parse(text: str, n: int):
    out = {}
    for line in text.splitlines():
        m = re.match(r'\s*(\d+)\s*[|.)\t]\s*(.+?)\s*$', line)
        if m and 1 <= int(m[1]) <= n and m[2].strip(' |'):
            out.setdefault(int(m[1]), m[2].strip(' |«»"').rstrip('.'))
    return [out[i] for i in range(1, n + 1)] if len(out) == n else None


def ask(spec, seed, part, cfg, retries=4):
    model, _, level = spec.partition(':')
    call = _l3._call_gemini if model.startswith('gemini') else _l3._call_openai
    pin, pout = _l3.PRICES[model]
    user = f"Тема запросов: «{seed}» — {TOPICS.get(seed, '')}\nЗапросов: {len(part)}\n\n" + '\n'.join(f'{i}|{k}' for i, k in enumerate(part, 1))
    cost, err = 0.0, ''
    for a in range(retries):
        try:
            text, u = call(model, _l3._key_for(model, cfg), SYSTEM, user, level or 'low', 180)
            cost += (u['in'] * pin + u['out'] * pout) / 1e6
            r = parse(text, len(part))
            if r:
                return r, cost, ''
            err = 'не то число строк'
        except _l3.RateLimited as e:
            err = str(e)
            time.sleep(min(40.0, (e.wait or 0) + 2 ** a))
            continue
        except Exception as e:                                # noqa: BLE001
            err = f'{type(e).__name__}: {e}'[:120]
        time.sleep(min(15, 1.5 * 2 ** a))
    if len(part) > 5:                                         # пачка не разобралась — пополам
        h = len(part) // 2
        a, ca, ea = ask(spec, seed, part[:h], cfg, 3)
        b, cb, eb = ask(spec, seed, part[h:], cfg, 3)
        return (a or [None] * h) + (b or [None] * (len(part) - h)), cost + ca + cb, ea or eb
    return None, cost, err


def keys_of(base, job, seed):
    out, skip = [], set(job.get('skip') or [])
    hh = lambda k: hashlib.sha256(f'want|{seed}|{k}'.encode('utf-8')).hexdigest()[:12]
    want = set(job.get('want') or [])
    for tag in job['tags']:
        d = os.path.join(base, f'{tag}-{slug_of(seed)}')
        for name in ('result.jsonl.gz', 'glue.jsonl.gz'):
            f = os.path.join(d, name)
            if not os.path.isfile(f):
                continue
            with gzip.open(f, 'rt', encoding='utf-8') as g:
                for x in g:
                    o = json.loads(x)
                    k = o['keyword']
                    if (o.get('label') in ('VALID', 'GREY') or hh(k) in want) and hh(k)[:8] not in skip:
                        out.append(k)
    return sorted(set(out))


def send(name, pack):
    data = gzip.compress(json.dumps(pack, ensure_ascii=False).encode('utf-8'), 9)
    z = seal(data, os.path.join(ROOT, 'ops', 'export_pub.pem'))
    print(f"#EK {name} {hashlib.sha256(data).hexdigest()} {len(data)} {z['key']}")
    for i in range(0, len(z['data']), WIDTH):
        print(f"#ED {name} {z['data'][i:i + WIDTH]}")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'translate_en_job.json'), encoding='utf-8'))
    cfg, budget = _l3.L3ConfigEN(), Budget(float(job.get('budget_usd') or 0.0))
    os.makedirs(os.path.join(a.out_base, 'paid'), exist_ok=True)
    t0 = time.time()
    if job.get('sample'):                                     # проба: одни и те же ключи у нескольких моделей
        rows = []
        for seed in job['seeds']:
            K = sorted(keys_of(a.out_base, job, seed), key=lambda k: hashlib.sha1(k.encode()).hexdigest())[:int(job['sample'])]
            rows += [[k, seed] + [None] * len(job['models']) for k in K]
        for m, spec in enumerate(job['models']):
            t, cost, bad = time.time(), 0.0, 0
            jobs = [(seed, [r for r in rows if r[1] == seed]) for seed in job['seeds']]
            with ThreadPoolExecutor(16) as ex:
                for (seed, R), (tr, c, e) in zip(jobs, ex.map(lambda j: ask(spec, j[0], [r[0] for r in j[1]], cfg), jobs)):
                    cost += c
                    for r, x in zip(R, tr or [None] * len(R)):
                        r[2 + m] = x
                        bad += x is None
            budget.add(cost, spec)
            print(f"{spec}: ключей {len(rows)}, без перевода {bad}; ${cost:.4f}, на 1 000 ключей ${1000 * cost / max(1, len(rows)):.4f}; {time.time() - t:.0f} с", flush=True)
        send('sample', {'keys': rows, 'raw_union': 0, 'records': 0, 'models': job['models']})
        return 0
    spec = job.get('model') or MODEL_SPEC
    store, ctx = PaidStore(os.path.join(a.out_base, 'paid', 'translate.jsonl')), 'tr:' + sha(spec, SYSTEM)[:12]
    rate = float(job.get('rate') or 0.03)
    try:
        for seed in job['seeds']:
            K = keys_of(a.out_base, job, seed)
            cx = f'{ctx}:{slug_of(seed)}'
            need = [k for k in K if store.get(cx, k) is None]
            budget.check(len(need) * rate / 1000.0, 'перевод')
            parts = [need[i:i + BATCH] for i in range(0, len(need), BATCH)]
            t, cost, errs = time.time(), 0.0, set()
            with ThreadPoolExecutor(THREADS) as ex:
                for p, (tr, c, e) in zip(parts, ex.map(lambda p: ask(spec, seed, p, cfg) if time.time() - t0 < job.get('limit_s', 300) else (None, 0.0, 'время вышло'), parts)):
                    cost += c
                    if e:
                        errs.add(e)
                    if tr:
                        store.put(cx, zip(p, tr))
            budget.add(cost, spec)
            got = {k: store.get(cx, k) for k in K}
            print(f"{slug_of(seed)}: ключей {len(K)}, переведено сейчас {sum(1 for k in need if store.get(cx, k))}, готовых {len(K) - len(need)}, без перевода {sum(v is None for v in got.values())}; "
                  f"${cost:.4f}; {time.time() - t:.0f} с; {sorted(errs)[:3] or ''}", flush=True)
            send(slug_of(seed), {'keys': [[k, v] for k, v in got.items()], 'raw_union': 0, 'records': 0, 'seed': seed})
    finally:
        print(f"РАСХОД: ${budget.spent:.4f}; {time.time() - t0:.0f} с")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
