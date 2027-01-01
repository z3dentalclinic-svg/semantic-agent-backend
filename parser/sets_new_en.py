"""
Sets New EN v0.1 — что дают на новых сидах наборы связок, отобранные на 13 старых сидах правилом от 29.12.2026: три агента (chrome, firefox,
safari; агент у каждой связки свой), без трёх букв и «двух букв + предлог», жадно по ключам с частотой. Полный набор — 794 связки, 41,0 тыс.
запросов на сид, 100% ключей с частотой тех сидов; урезанные уровни — 50…99%.
Andrew 01.01.2027, 22:34–22:40: «мы ожидали 71, а получаем 60, 50, 40 — это намного ниже, почему» → «да» на расчёт.

Набор отобран заново локально по архиву en_map_pack (совпал с журналом прежнего чата: 794 связки, 533 108 запросов, 13 382 ключа с частотой)
и лежит в ops/sets_new_en_job.json: имена связок (парсер, агент, блок, структура, курсор — как parser/links_en.coarse), текстов ключей там нет.

По каждому новому сиду читает трассы четырёх прогонов исследования и для каждого уровня считает: сколько связок набора есть на этом сиде,
сколько разных запросов они стоят и сколько годных ключей (итог цепочки, label VALID) и годных ключей с частотой Google они приносят.
Отдельно — тот же порядок связок, обрезанный по числу запросов на самом сиде (3 000 — как у нынешней карты, и больше).
Для сравнения: всё исследование, исследование на трёх агентах, то же без трёх букв и «двух букв + предлог», нынешняя карта (тестовый парсер).
Контроль имён и счёта: на старых сидах из job['control'] число связок и запросов должно совпасть с архивом.

Только читает трассы и готовые итоги; сети и платных запросов нет. Парсеры, карта, фильтры и сервис не меняются. На экран — только числа.
"""
import argparse
import collections
import glob
import gzip
import json
import os
import time

from parser.links_en import coarse
from parser.merge_en import canon
from parser.raw_count_en import run_dirs
from parser.test_compare_en import PARSERS, keywords, slug_of

SETS_NEW_EN_BUILD = 'sets_new_en_0.1'
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
THREE = ('chrome', 'firefox', 'safari')
DROP_BLOCKS = ('ITG', 'IBGC')                                  # три буквы; две буквы + предлог (инфикс)
DROP_STRUCT = 'conn_LL'                                        # две буквы + предлог (префикс)
pct = lambda a, b: f"{100.0 * a / b:.1f}%" if b else '—'


def read(files, pos, vid, memo):
    """files: [(парсер, файл трассы)]; pos: имя связки → место в порядке набора; vid: ключ (общая запись) → номер годного ключа.
    → по связкам набора: разные запросы, строк, номера годных ключей; справочные итоги; счётчики строк"""
    qs = [set() for _ in pos]
    rows = [0] * len(pos)
    keys = [set() for _ in pos]
    ref = {k: [0, set()] for k in ('all', 'three', 'mid')}
    n = collections.Counter()
    names = {}
    for p, f in files:
        with gzip.open(f, 'rt', encoding='utf-8') as g:
            for line in g:
                try:
                    t = json.loads(line)
                except ValueError:
                    n['битых строк'] += 1
                    continue
                n[p] += 1
                agent = str(t.get('agent') or '')
                blk = str(t.get('suffix_type') or '')
                raw = (p, agent, blk, str(t.get('structure') or ''), str(t.get('cp_tag') or ''))
                x = names.get(raw)
                if x is None:
                    name = coarse('\t'.join(raw))
                    three = agent in THREE
                    x = names[raw] = (pos.get(name, -1), three, three and blk not in DROP_BLOCKS and not name.split('\t')[3].startswith(DROP_STRUCT))
                i, three, mid = x
                ids = []
                for kw in t.get('results') or ():
                    k = memo.get(kw)
                    if k is None:
                        k = memo[kw] = vid.get(canon(kw), -1)
                    if k >= 0:
                        ids.append(k)
                ref['all'][0] += 1
                ref['all'][1].update(ids)
                if three:
                    ref['three'][0] += 1
                    ref['three'][1].update(ids)
                if mid:
                    ref['mid'][0] += 1
                    ref['mid'][1].update(ids)
                if i >= 0:
                    rows[i] += 1
                    qs[i].add((t.get('query_sent'), t.get('cp_override')))
                    keys[i].update(ids)
    return qs, rows, keys, ref, n


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    ap.add_argument('--tag', default='n0')
    ap.add_argument('--seeds', default='')                    # "a|b" — только эти сиды
    ap.add_argument('--no-control', action='store_true')
    a = ap.parse_args(argv)
    t0 = time.time()
    job = json.load(open(os.path.join(ROOT, 'ops', 'sets_new_en_job.json'), encoding='utf-8'))
    order, cuts = job['order'], job['cuts']
    pos = {name: i for i, name in enumerate(order)}
    levels = list(cuts)
    print(f"{SETS_NEW_EN_BUILD}: набор {len(order)} связок; уровни {', '.join(f'{lv} — {cuts[lv]} связок' for lv in levels)}", flush=True)

    if not a.no_control:                                      # контроль на старых сидах: имена связок и счёт запросов те же, что в архиве
        old = json.load(open(os.path.join(ROOT, 'ops', 'chain_en_seeds.json'), encoding='utf-8'))['seeds']
        dirs = {p: run_dirs(p) for p in PARSERS}
        for seed, want in (job.get('control') or {}).items():
            files = []
            for item in old.get(seed) or ():
                p, rid_ = item.split('=', 1)
                f = os.path.join(dirs.get(p, {}).get(rid_, ''), 'trace.jsonl.gz')
                if os.path.isfile(f):
                    files.append((p, f))
            if len(files) != len(old.get(seed) or ()):
                print(f"КОНТРОЛЬ {seed}: трасс {len(files)} из {len(old.get(seed) or ())} — пропущен")
                continue
            qs, rows, _keys, ref, n = read(files, pos, {}, {})
            bad = 0
            for lv in levels:
                k = cuts[lv]
                got = [sum(1 for i in range(k) if rows[i]), sum(len(qs[i]) for i in range(k))]
                bad += got != list(want[lv])
            lv = levels[-1]
            print(f"КОНТРОЛЬ {seed}: строк в трассах {dict(n)}; полный набор — связок на сиде {sum(1 for r in rows if r)} (в архиве {want[lv][0]}), "
                  f"разных запросов {sum(len(q) for q in qs)} (в архиве {want[lv][1]}), строк {sum(rows)}; уровней не совпало {bad} из {len(levels)}; {time.time() - t0:.0f} с", flush=True)

    st = json.load(open(os.path.join(a.out_base, 'research-new', 'state.json'), encoding='utf-8'))
    only = {s.strip() for s in a.seeds.split('|') if s.strip()}
    budgets = [int(b) for b in job.get('budgets') or (3000, 5000, 10000, 20000)]
    T = collections.defaultdict(lambda: [0, 0, 0, []])        # строка таблицы → [запросов, найдено с частотой, всего с частотой, доли по сидам]
    done = 0
    for seed in st['seeds']:
        if only and seed not in only:
            continue
        slug = slug_of(seed)
        res = os.path.join(a.out_base, f'{a.tag}-{slug}', 'result.jsonl.gz')
        vf = os.path.join(a.out_base, 'research-new', f'volume-{slug}.json.gz')
        files = []
        for p in PARSERS:
            r = (st['runs'].get(seed) or {}).get(p) or {}
            d = os.environ.get(f'{p.upper()}_EN_RUNS_DIR') or f'/var/data/{p}_en_runs'
            f = os.path.join(d, str(r.get('run_id')), 'trace.jsonl.gz')
            if r.get('ok') and os.path.isfile(f):
                files.append((p, f))
        if not (os.path.isfile(res) and os.path.isfile(vf) and len(files) == len(PARSERS)):
            print(f"{seed}: ещё не готов (итог фильтров {os.path.isfile(res)}, частота {os.path.isfile(vf)}, трасс {len(files)} из {len(PARSERS)})")
            continue
        vid = {}
        with gzip.open(res, 'rt', encoding='utf-8') as f:
            for line in f:
                o = json.loads(line)
                if o.get('label') == 'VALID':
                    vid.setdefault(canon(o['keyword']), len(vid))
        with gzip.open(vf, 'rt', encoding='utf-8') as g:
            gv = {h: max((x or 0) for x in v) for h, v in (json.load(g).get('volume') or {}).items()}
        vol = [0] * len(vid)
        for h, i in vid.items():
            vol[i] = gv.get(h) or 0
        wf = {i for i in range(len(vid)) if vol[i]}
        vsum = sum(vol) or 1
        qs, rows, keys, ref, n = read(files, pos, vid, {})
        tests = sorted(glob.glob(os.path.join(a.out_base, 'test-parser', f'*-{slug}', 'found.jsonl.gz')))
        found = {vid[c] for c in (canon(k) for k in keywords(tests[-1])) if c in vid} if tests else set()
        print(f"== {seed}: годных {len(vid)}, из них с частотой Google {len(wf)}; строк в трассах {dict(n)}; {time.time() - t0:.0f} с", flush=True)

        def line(title, req, ks, extra=''):
            w = ks & wf
            print(f"   {title}: запросов {req}{extra}; годных {len(ks)} = {pct(len(ks), len(vid))}; с частотой {len(w)} = {pct(len(w), len(wf))}; по сумме частоты {pct(sum(vol[i] for i in w), vsum)}")
            x = T[title.split(' (')[0]]
            x[0] += req
            x[1] += len(w)
            x[2] += len(wf)
            x[3].append(len(w) / max(len(wf), 1))

        cost = [len(q) for q in qs]
        for lv in levels:
            k = cuts[lv]
            ks = set().union(*keys[:k]) if k else set()
            byp = collections.Counter()
            for i in range(k):
                byp[order[i].split('\t')[0]] += cost[i]
            line(f"уровень {lv} ({k} связок)", sum(cost[:k]), ks, f" (связок на сиде {sum(1 for i in range(k) if rows[i])}; " + ', '.join(f"{p} {byp[p]}" for p in PARSERS) + ')')
        for b in budgets:                                     # тот же порядок связок, обрезанный по числу запросов на самом сиде
            k, s = 0, 0
            while k < len(order) and s + cost[k] <= b:
                s += cost[k]
                k += 1
            ks = set().union(*keys[:k]) if k else set()
            byp = collections.Counter()
            for i in range(k):
                byp[order[i].split('\t')[0]] += cost[i]
            line(f"порядок набора до {b} запросов ({k} связок)", s, ks, ' (' + ', '.join(f"{p} {byp[p]}" for p in PARSERS) + ')')
        line('исследование без трёх букв, три агента', ref['mid'][0], ref['mid'][1])
        line('исследование, три агента', ref['three'][0], ref['three'][1])
        line('всё исследование', ref['all'][0], ref['all'][1])
        if tests:
            line('нынешняя карта', 3000, found)
        done += 1

    if done:
        print(f"ИТОГ по {done} сидам (запросов на сид в среднем; ключей с частотой найдено; среднее по сидам; худший сид):")
        for title, (req, hit, tot, shares) in T.items():
            print(f"   {title}: запросов {req / done:.0f}; найдено {hit} из {tot} = {pct(hit, tot)}; среднее по сидам {100.0 * sum(shares) / len(shares):.1f}%; худший {100.0 * min(shares):.1f}%")
    print(f"готово за {time.time() - t0:.0f} с")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
