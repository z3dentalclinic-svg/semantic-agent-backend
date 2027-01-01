"""
Ext Compare EN v0.1 — сверка внешней выгрузки ключей (Andrew 01.01.2027, 02:43: «можешь сравнить эту выгрузку с нашим сырьем»)
с сырьём исследовательских парсеров, итогом фильтров и находками тестового парсера по одному сиду.
Выгрузка приходит закрытым списком (ops/ext_compare_en_inbox.json, зашифрован ключом сервера — как остальные *_inbox.json): открытых
ключей и их отпечатков в репозитории и журналах нет. Внутри — {сид: {ключ в общем виде: частота}}; общий вид — parser.merge_en.canon.
Только читает: состояние исследования новых сидов, ключи прогонов, итог цепочки, находки тестового парсера. К Google и моделям
не обращается. На экран — только числа.
"""
import argparse
import collections
import glob
import gzip
import json
import os

from parser.merge_en import canon
from parser.planner_deep_en import unbox
from parser.test_compare_en import PARSERS, keywords, slug_of

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# EXT_COMPARE_EN_BUILD = 'ext_compare_en_0.1'
EXT_COMPARE_EN_BUILD = 'ext_compare_en_0.2'          # Andrew 01.01.2027, 03:19: «к нашему сиду добавь выгрузку с планировщика» — ответ планировщика
                                                     # Google на сид (out/planner/<сид>.json.gz, parser/planner_en.py, режим ideas) считается вместе с сырьём
PLANNER_COUNTRY = 'Великобритания'
BUCKETS = ((0, 0, 'нет частоты'), (1, 10, '1–10'), (11, 50, '11–50'), (51, 100, '51–100'), (101, 1000, '101–1000'), (1001, 10 ** 9, 'от 1001'))
fp = lambda seed, k: k                                      # сравнение идёт по самим ключам в общем виде: они есть только в памяти процесса
pct = lambda a, b: f'{100.0 * a / b:.1f}%' if b else '—'


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    ap.add_argument('--tag', default='n0')
    a = ap.parse_args(argv)
    st = json.load(open(os.path.join(a.out_base, 'research-new', 'state.json'), encoding='utf-8'))
    job = json.load(open(os.path.join(ROOT, 'ops', 'ext_compare_en_job.json'), encoding='utf-8'))
    box = unbox(os.path.join(a.out_base, 'planner_deep', 'inbox.pem'), os.path.join(ROOT, job['inbox']))
    for seed in job['seeds']:
        slug = slug_of(seed)
        ext = {}
        for k, v in (box.get(seed) or {}).items():            # ключи в исходном написании; одинаковые в общем виде — одна строка, частота наибольшая
            c = canon(k)
            ext[c] = max(ext.get(c, 0), int(v or 0))
        print(f"{EXT_COMPARE_EN_BUILD}: сид «{seed}», выгрузка {job.get('source')}: ключей {len(ext)}, с частотой {sum(1 for v in ext.values() if v)}, "
              f"сумма частоты {sum(ext.values())}; итог фильтров — метка {a.tag}")
        raw, by = set(), collections.defaultdict(set)
        for p in PARSERS:
            r = (st['runs'].get(seed) or {}).get(p) or {}
            d = os.environ.get(f'{p.upper()}_EN_RUNS_DIR') or f'/var/data/{p}_en_runs'
            f = os.path.join(d, str(r.get('run_id')), 'keywords.jsonl.gz')
            if r.get('ok') and os.path.isfile(f):
                for k in keywords(f):
                    h = fp(seed, canon(k))
                    raw.add(h)
                    by[h].add(p)
        label, both = {}, {}                                  # both: ключ фильтров содержит оба слова выгрузки (deliver…, servic…)
        words = [w[:6] for w in seed.split()]
        res = os.path.join(a.out_base, f'{a.tag}-{slug}', 'result.jsonl.gz')
        if os.path.isfile(res):
            with gzip.open(res, 'rt', encoding='utf-8') as g:
                for line in g:
                    o = json.loads(line)
                    c = canon(o['keyword'])
                    h = fp(seed, c)
                    if label.get(h) != 'VALID':
                        label[h] = o.get('label')
                    both[h] = all(w in c for w in words)
        tests = sorted(glob.glob(os.path.join(a.out_base, 'test-parser', f'*-{slug}', 'found.jsonl.gz')))
        found = {fp(seed, canon(k)) for k in keywords(tests[-1])} if tests else set()
        valid = {h for h, v in label.items() if v == 'VALID'}
        plan, pwhen, pcnt = {}, None, {}                      # 0.2: ответ планировщика на сид; для сверки — страна выгрузки
        pf = os.path.join(a.out_base, 'planner', slug + '.json.gz')
        if os.path.isfile(pf):
            with gzip.open(pf, 'rt', encoding='utf-8') as g:
                d = json.load(g)
            pwhen = d.get('when')
            for name, rows in (d.get('ideas') or {}).items():
                m = {}
                for k, v in rows:
                    c = canon(k)
                    m[c] = max(m.get(c, 0), int(v or 0))
                pcnt[name] = len(m)
                if name == PLANNER_COUNTRY:
                    plan = m
        print(f"наше: сырых ключей исследования {len(raw)}, после пре-фильтра {len(label)}, годных {len(valid)}, метки {dict(collections.Counter(label.values()).most_common())}; "
              f"подсказок тестового парсера {len(found)}")
        E, V = set(ext), sum(ext.values())
        inraw, inval, infound = E & raw, E & valid, E & found
        print(f"ВЫГРУЗКА В НАШЕМ СЫРЬЕ: {len(inraw)} из {len(E)} = {pct(len(inraw), len(E))}; по частоте {pct(sum(ext[h] for h in inraw), V)}")
        print(f"ВЫГРУЗКА В НАШИХ ГОДНЫХ: {len(inval)} = {pct(len(inval), len(E))}; по частоте {pct(sum(ext[h] for h in inval), V)}")
        print(f"ВЫГРУЗКА У ТЕСТОВОГО ПАРСЕРА: {len(infound)} = {pct(len(infound), len(E))}; по частоте {pct(sum(ext[h] for h in infound), V)}")
        if plan:
            P, pv = set(plan), {h for h, v in plan.items() if v}
            pw = {h for h in P if all(w in h for w in words)}
            print(f"ПЛАНИРОВЩИК (ответ на сид, {pwhen}): идей по странам {pcnt}; {PLANNER_COUNTRY}: идей {len(P)}, с частотой {len(pv)}, с обоими словами сида {len(pw)}; "
                  f"есть в нашем сырье {len(P & raw)} = {pct(len(P & raw), len(P))}, новых {len(P - raw)} (из них с частотой {len(pv - raw)}); "
                  f"из найденных в сырье фильтры оставили годными {len(P & valid)}; есть у тестового парсера {len(P & found)}")
            both2 = raw | P
            wv0 = {h for h, v in ext.items() if v}
            print(f"ВЫГРУЗКУ ПОКРЫВАЕТ ПЛАНИРОВЩИК: {len(E & P)} из {len(E)} = {pct(len(E & P), len(E))}; с частотой {len(wv0 & P)} из {len(wv0)} = {pct(len(wv0 & P), len(wv0))}; "
                  f"по частоте {pct(sum(ext[h] for h in E & P), V)}")
            print(f"ВЫГРУЗКУ ПОКРЫВАЮТ СЫРЬЁ + ПЛАНИРОВЩИК: {len(E & both2)} из {len(E)} = {pct(len(E & both2), len(E))}; с частотой {len(wv0 & both2)} из {len(wv0)} = "
                  f"{pct(len(wv0 & both2), len(wv0))}; по частоте {pct(sum(ext[h] for h in E & both2), V)}; планировщик добавил к сырью {len((E & P) - raw)} ключей выгрузки, "
                  f"из них с частотой {len((wv0 & P) - raw)}")
            print(f"ВЫГРУЗКУ ПОКРЫВАЮТ ТЕСТОВЫЙ ПАРСЕР + ПЛАНИРОВЩИК: {len(E & (found | P))} = {pct(len(E & (found | P)), len(E))}; с частотой {len(wv0 & (found | P))} = "
                  f"{pct(len(wv0 & (found | P)), len(wv0))}; по частоте {pct(sum(ext[h] for h in E & (found | P)), V)}")
            for lo, hi, name in BUCKETS:
                b = {h for h, v in ext.items() if lo <= v <= hi}
                print(f"  частота {name}: ключей {len(b)}; планировщик {len(b & P)} = {pct(len(b & P), len(b))}; сырьё + планировщик {len(b & both2)} = {pct(len(b & both2), len(b))}; "
                      f"тестовый парсер + планировщик {len(b & (found | P))} = {pct(len(b & (found | P)), len(b))}")
            print(f"НАШЕ ВМЕСТЕ С ПЛАНИРОВЩИКОМ: сырых ключей {len(both2)} (было {len(raw)}); выгрузки нет у нас: {len(E - both2)} из {len(E)}, из них с частотой {len(wv0 - both2)}")
        for lo, hi, name in BUCKETS:
            b = {h for h, v in ext.items() if lo <= v <= hi}
            lab = collections.Counter((label.get(h) or 'срезан пре-фильтром') for h in b & raw)
            print(f"  частота {name}: ключей {len(b)}; в сырье {len(b & raw)} = {pct(len(b & raw), len(b))}; в годных {len(b & valid)} = {pct(len(b & valid), len(b))}; "
                  f"у тестового парсера {len(b & found)} = {pct(len(b & found), len(b))}; что сделали фильтры с найденными: {dict(lab.most_common())}")
        wv = {h for h, v in ext.items() if v}
        print(f"КЛЮЧИ ВЫГРУЗКИ С ЧАСТОТОЙ ({len(wv)}): в сырье {len(wv & raw)} = {pct(len(wv & raw), len(wv))}; в годных {len(wv & valid)} = {pct(len(wv & valid), len(wv))}; "
              f"у тестового парсера {len(wv & found)} = {pct(len(wv & found), len(wv))}; тестовый парсер от найденных исследованием: {pct(len(wv & found & raw), len(wv & raw))}; "
              f"тестовый парсер от годных: {pct(len(wv & found & valid), len(wv & valid))}")
        src = collections.Counter(('несколько парсеров' if len(by[h]) > 1 else next(iter(by[h]))) for h in wv & raw)
        print(f"  кто из парсеров исследования принёс ключи выгрузки с частотой: {dict(src.most_common())}; каждый парсер всего: "
              f"{ {p: sum(1 for h in wv & raw if p in by[h]) for p in PARSERS} }")
        vb = {h for h in valid if both.get(h)}
        print(f"ОБРАТНО: наших годных с обоими словами сида {len(vb)} из {len(valid)}; из них есть в выгрузке {len(vb & E)} = {pct(len(vb & E), len(vb))} "
              f"(в выгрузке не больше 10 000 строк — это верхняя часть списка); наших сырых ключей нет в выгрузке {len(raw - E)}")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
