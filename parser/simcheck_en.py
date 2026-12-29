"""
Simcheck EN v0.1 — ВРЕМЕННАЯ платная проверка (Andrew 29.12.2026, 00:15: «да» — проверить спорные ключи моделью GPT-6.1 Terra, по оценке до $0.5).
Вопрос Andrew (29.12.2026, 00:08): если карту ограничить связками, которые дают все ключи с частотой, часть ключей с нулевой частотой
теряется — у скольких из потерянных остаётся в карте ключ с тем же смыслом.
Что делает: для каждой пары «потерянный ключ — оставшийся ключ того же сида» спрашивает модель, значат ли запросы одно и то же (1 / 0).
Пары подобраны заранее (ближайшие оставшиеся ключи по словам и по буквам) и лежат в ops/simcheck_en_job.json отпечатками ключей —
самих ключей в задании нет. Тексты берутся на сервере из чистого набора (clean_keys из parser/clean_links_en.py), его размер сверяется
с отданным файлом (поле expect).
Ответы модели хранятся в out/simcheck/<сид>.json — повторный запуск за готовые пары не платит. Потолок расхода — budget_usd в задании.
Фильтры, цепочка, карты и сервис не меняются: вызов модели — _ask из filters/l3_filter_en.py со своей инструкцией (рабочая инструкция L3
не трогается и не подменяется). На экран — только числа; ответы — выгрузкой по отпечаткам.
"""
import argparse
import collections
import hashlib
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor

from filters import l3_filter_en as _l3
from parser.clean_links_en import clean_keys
from parser.merge_en import canon
from parser.planner_deep_en import export                                                 # выгрузка ключом опытов
from parser.raw_count_en import slug_of

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SIMCHECK_EN_BUILD = 'simcheck_en_0.1'
SIM1 = """Сравни пары поисковых запросов на английском. Для каждой пары реши, значат ли запросы A и B одно и то же: человек ищет одно и то же, и страница, которая отвечает на один запрос, так же точно отвечает на другой.

Ответь 1 (то же самое), если запросы отличаются только порядком слов, формой слова, написанием или опечаткой, синонимом, служебными словами, местоимением (i / you / my) или словом, которое ничего не уточняет.
Ответь 0 (разное), если в одном запросе есть уточнение, которого нет в другом, или оно другое: другая модель, число, доза, срок, возраст, город или район, фирма, препарат или болезнь, деталь, действие, вид услуги; если только в одном из двух спрашивают про цену, отзывы или «рядом».
Если сомневаешься — 0.

Ответь только цифрами через запятую: 1 или 0. Без пояснений и нумерации."""
PSHA = hashlib.sha256(SIM1.encode('utf-8')).hexdigest()[:12]
hh = lambda s, k: hashlib.sha256(f'sim|{s}|{k}'.encode('utf-8')).hexdigest()[:12]


def user_prompt(seed, pairs):
    lines = [f'Тема: "{seed}"', '', 'Пары запросов:']
    lines += [f"{i}. A: {a} | B: {b}" for i, (a, b) in enumerate(pairs, 1)]
    lines.append(f"\nОтветь {len(pairs)} цифрами через запятую (только 1 или 0):")
    return '\n'.join(lines)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'simcheck_en_job.json'), encoding='utf-8'))
    spec, cap, bs, threads = job['spec'], float(job['budget_usd']), int(job.get('batch') or 20), int(job.get('threads') or 16)
    model = spec.partition(':')[0]
    store_dir = os.path.join(a.out_base, 'simcheck'); os.makedirs(store_dir, exist_ok=True)
    t0, spent = time.time(), 0.0
    print(f"{SIMCHECK_EN_BUILD}; модель {spec}; инструкция {PSHA}; потолок ${cap:.2f}; цена модели за 1 млн токенов {_l3.PRICES.get(model)}", flush=True)
    cfg = _l3.L3ConfigEN(model_spec=spec, fallback_spec='', max_retries=3)
    todo, saved_all, texts, bad = [], {}, {}, 0
    for seed, want in job['pairs'].items():
        slug = slug_of(seed)
        kp, kd, _n, tag = clean_keys(a.out_base, seed)
        exp = (job.get('expect') or {}).get(seed)
        same = exp is None or [len(kp), len({canon(k) for k in kp}), len(kd)] == list(exp)
        H = {hh(seed, k): k for k in kp}
        need = {(lh, ch) for lh, cs in want.items() for ch in cs}
        miss = sum(1 for lh, ch in need if lh not in H or ch not in H)
        path = os.path.join(store_dir, slug + '.json')
        saved = json.load(open(path, encoding='utf-8')) if os.path.isfile(path) else {}
        saved_all[seed] = (path, saved)
        have = sum(1 for lh, ch in need if (saved.get(f'{lh}|{ch}') or {}).get('p') == PSHA and (saved.get(f'{lh}|{ch}') or {}).get('m') == spec
                   and saved[f'{lh}|{ch}'].get('a') is not None)
        print(f"== {slug} ({tag}): чистых ключей парсеров {len(kp)} — {'совпало с отданным файлом' if same else '!!! НЕ СОВПАЛО с отданным файлом'}; "
              f"потерянных ключей {len(want)}, пар {len(need)}, отпечатков не найдено {miss}, готовых ответов {have}", flush=True)
        if not same or miss:
            bad += 1
            continue
        texts[seed] = H
        for lh, ch in sorted(need, key=lambda p: hashlib.sha256(f'simord|{p[0]}|{p[1]}'.encode('utf-8')).hexdigest()):
            x = saved.get(f'{lh}|{ch}') or {}
            if not (x.get('p') == PSHA and x.get('m') == spec and x.get('a') is not None):
                todo.append((seed, lh, ch))
    if bad:
        print(f"сидов с расхождением {bad} — платный прогон не начат", flush=True)
        return 0
    batches = []
    for seed in job['pairs']:
        part = [t for t in todo if t[0] == seed]
        batches += [part[i:i + bs] for i in range(0, len(part), bs)]
    print(f"пар к вопросу {len(todo)}, пачек {len(batches)}", flush=True)

    def one(part):
        seed = part[0][0]
        H = texts[seed]
        return _l3._ask(spec, SIM1, user_prompt(seed, [(H[lh], H[ch]) for _s, lh, ch in part]), len(part), cfg, cfg.max_retries)

    def save(seed):
        path, saved = saved_all[seed]
        tmp = path + '.tmp'
        with open(tmp, 'w', encoding='utf-8') as f:
            json.dump(saved, f, ensure_ascii=False)
        os.replace(tmp, path)

    done, failed, errs, stopped, rate = 0, 0, [], '', None
    i, step = 0, 4                                            # первая порция малая — по ней меряется цена; дальше по 40 пачек
    while i < len(batches):
        chunk = batches[i:i + step]
        est = len(chunk) * (rate if rate is not None else 0.004)
        if spent + est * 1.15 > cap:
            stopped = f"потолок: потрачено ${spent:.4f} из ${cap:.2f}, следующая порция около ${est:.2f}"
            break
        with ThreadPoolExecutor(max_workers=max(1, min(threads, len(chunk)))) as ex:
            res = list(ex.map(one, chunk))
        got = 0
        for part, (ans, u) in zip(chunk, res):
            spent += float(u.get('cost') or 0)
            if ans is None:
                failed += 1; errs.append(str(u.get('err') or '')[:90])
                continue
            got += 1
            for (seed, lh, ch), v in zip(part, ans):
                saved_all[seed][1][f'{lh}|{ch}'] = {'a': v, 'm': spec, 'p': PSHA}
                done += 1
        for seed in {p[0][0] for p in chunk}:
            save(seed)
        cost_chunk = sum(float(u.get('cost') or 0) for _a, u in res)
        rate = max(rate or 0.0, cost_chunk / max(1, len(chunk)))
        print(f"   пачек {i + len(chunk)} из {len(batches)}: ответов {got} из {len(chunk)}; потрачено ${spent:.4f}; цена пачки ${rate:.4f}; {time.time() - t0:.0f} с", flush=True)
        if got * 2 < len(chunk):
            stopped = f"модель перестала отвечать: ответов {got} из {len(chunk)}"
            break
        i, step = i + len(chunk), 40
    out, tot = {}, collections.Counter()
    for seed, want in job['pairs'].items():
        saved = saved_all[seed][1]
        rows = {}
        for lh, cs in want.items():
            rows[lh] = {ch: (saved.get(f'{lh}|{ch}') or {}).get('a') if (saved.get(f'{lh}|{ch}') or {}).get('p') == PSHA else None for ch in cs}
            vals = list(rows[lh].values())
            tot['ключей'] += 1
            tot['есть ключ с тем же смыслом' if any(v == 1 for v in vals) else 'нет ответа' if any(v is None for v in vals) else 'такого ключа нет'] += 1
            tot['пар'] += len(vals); tot['пар: то же самое'] += sum(1 for v in vals if v == 1); tot['пар без ответа'] += sum(1 for v in vals if v is None)
        out[seed] = rows
    export('simcheck', {'model': spec, 'prompt': PSHA, 'seeds': out})
    print(f"ИТОГ: {dict(tot)}; спрошено пар {done}, пачек без ответа {failed} {sorted(set(errs))[:2]}; РАСХОД ${spent:.4f} из ${cap:.2f}; "
          f"{'ОСТАНОВЛЕНО — ' + stopped if stopped else 'все пары пройдены'}; {time.time() - t0:.0f} с", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
