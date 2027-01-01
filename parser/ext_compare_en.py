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
# EXT_COMPARE_EN_BUILD = 'ext_compare_en_0.2'
# EXT_COMPARE_EN_BUILD = 'ext_compare_en_0.3'
# EXT_COMPARE_EN_BUILD = 'ext_compare_en_0.4'
EXT_COMPARE_EN_BUILD = 'ext_compare_en_0.5'          # Andrew 01.01.2027, 04:18: сравнение по одной линейке — частота Google и у наших ключей, и у ключей выгрузки
# 0.4:                                                      # Andrew 01.01.2027, 04:05: «а если у нас ключи с частотой годные, которых нет у ахрефс» — частота Google
                                                     # по нашим годным (out/research-new/volume-<сид>.json.gz, parser/volume_new_en.py)
# 0.3:                                                      # Andrew 01.01.2027, 03:41: ключи выгрузки с частотой прошли фильтры (метка x1, parser/ext_chain_en.py) —
                                                     # сверка годных: наши (парсер + планировщик) против годных ключей выгрузки с частотой
# 0.2:                                                      # Andrew 01.01.2027, 03:19: «к нашему сиду добавь выгрузку с планировщика» — ответ планировщика
                                                     # Google на сид (out/planner/<сид>.json.gz, parser/planner_en.py, режим ideas) считается вместе с сырьём
PLANNER_COUNTRY = 'Великобритания'
BUCKETS = ((0, 0, 'нет частоты'), (1, 10, '1–10'), (11, 50, '11–50'), (51, 100, '51–100'), (101, 1000, '101–1000'), (1001, 10 ** 9, 'от 1001'))
fp = lambda seed, k: k                                      # сравнение идёт по самим ключам в общем виде: они есть только в памяти процесса
pct = lambda a, b: f'{100.0 * a / b:.1f}%' if b else '—'


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    ap.add_argument('--tag', default='n0')
    ap.add_argument('--ext-tag', default='x1')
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
        xres = os.path.join(a.out_base, f'{a.ext_tag}-{slug}', 'result.jsonl.gz')
        if os.path.isfile(xres):                              # 0.3: решения фильтров по внешним ключам (выгрузка с частотой + планировщик), которых нет в сырье
            xl = {}
            with gzip.open(xres, 'rt', encoding='utf-8') as g:
                for line in g:
                    o = json.loads(line)
                    c = canon(o['keyword'])
                    if xl.get(c) != 'VALID':
                        xl[c] = o.get('label')
            fin = lambda h: label.get(h) or xl.get(h) or ('срезан пре-фильтром' if h in raw else 'нет решения')
            wv1 = {h for h, v in ext.items() if v}
            A = {h for h in wv1 if fin(h) == 'VALID'}
            Pv = {h for h in plan if fin(h) == 'VALID'}
            ours = valid | Pv
            VA = sum(ext[h] for h in A)
            print(f"ФИЛЬТРЫ ПО ВНЕШНИМ КЛЮЧАМ (метка {a.ext_tag}): решений {len(xl)}, {dict(collections.Counter(xl.values()).most_common())}")
            print(f"КЛЮЧИ ВЫГРУЗКИ С ЧАСТОТОЙ ПОСЛЕ ФИЛЬТРОВ: всего {len(wv1)}; {dict(collections.Counter(fin(h) for h in wv1).most_common())}; годных {len(A)} = {pct(len(A), len(wv1))}, "
                  f"сумма их частоты {VA} из {sum(ext[h] for h in wv1)}; из годных есть в сырье парсеров {len(A & raw)}, нет {len(A - raw)}")
            print(f"ПЛАНИРОВЩИК ({PLANNER_COUNTRY}) ПОСЛЕ ФИЛЬТРОВ: ключей {len(plan)}; {dict(collections.Counter(fin(h) for h in plan).most_common())}; годных {len(Pv)}, из них нет у парсеров {len(Pv - valid)}")
            print(f"НАШИ ГОДНЫЕ (парсер + планировщик): {len(ours)} = парсер {len(valid)} + планировщик добавил {len(Pv - valid)}; "
                  f"из них с обоими словами сида {sum(1 for h in ours if all(w in h for w in words))}")
            print(f"ГОДНЫЕ ВЫГРУЗКИ С ЧАСТОТОЙ: {len(A)}; ИЗ НИХ ЕСТЬ У НАС: {len(A & ours)} = {pct(len(A & ours), len(A))}; по частоте {pct(sum(ext[h] for h in A & ours), VA)}; "
                  f"нет у нас {len(A - ours)}, сумма их частоты {sum(ext[h] for h in A - ours)}")
            print(f"  только парсер: {len(A & valid)} = {pct(len(A & valid), len(A))}; планировщик добавил {len((A & Pv) - valid)}; "
                  f"тестовый парсер (3000 запросов) + планировщик: {len(A & (found | Pv))} = {pct(len(A & (found | Pv)), len(A))}, по частоте {pct(sum(ext[h] for h in A & (found | Pv)), VA)}")
            for lo, hi, name in BUCKETS[1:]:
                b = {h for h in A if lo <= ext[h] <= hi}
                print(f"  годные выгрузки с частотой {name}: {len(b)}; есть у нас {len(b & ours)} = {pct(len(b & ours), len(b))}; у тестового парсера с планировщиком {len(b & (found | Pv))} = {pct(len(b & (found | Pv)), len(b))}")
            vf = os.path.join(a.out_base, 'research-new', f'volume-{slug}.json.gz')
            if os.path.isfile(vf):                            # 0.4: частота планировщика Google по нашим годным
                with gzip.open(vf, 'rt', encoding='utf-8') as g:
                    vd = json.load(g)
                gv = {h: max((x or 0) for x in v) for h, v in (vd.get('volume') or {}).items()}
                of = {h for h in ours if gv.get(h)}
                GS = lambda S: sum(gv.get(h) or 0 for h in S)
                print(f"ЧАСТОТА GOOGLE (планировщик, {vd.get('countries')}, {vd.get('when')}): наших годных {len(ours)}, ответ Google есть по {sum(1 for h in ours if h in gv)}, "
                      f"с частотой {len(of)} = {pct(len(of), len(ours))}; сумма частоты {GS(of)}")
                miss = of - wv1
                print(f"НАШИ ГОДНЫЕ С ЧАСТОТОЙ GOOGLE: {len(of)}; есть среди ключей выгрузки с частотой {len(of & wv1)}; НЕТ СРЕДИ НИХ {len(miss)} = {pct(len(miss), len(of))}, сумма их частоты Google {GS(miss)} "
                      f"из {GS(of)}; из этих {len(miss)}: есть в выгрузке без частоты {len(miss & E)}, в выгрузке нет вовсе {len(miss - E)}; "
                      f"с обоими словами сида {sum(1 for h in miss if all(w in h for w in words))}, без одного из слов {sum(1 for h in miss if not all(w in h for w in words))}")
                mb = {h for h in miss if all(w in h for w in words)}
                print(f"  из них с обоими словами сида (могли бы быть в таком отчёте выгрузки): {len(mb)}, сумма частоты Google {GS(mb)}; есть в выгрузке без частоты {len(mb & E)}, нет вовсе {len(mb - E)}")
                for lo, hi, name in BUCKETS[1:]:
                    b = {h for h in of if lo <= gv[h] <= hi}
                    print(f"  наши годные с частотой Google {name}: {len(b)}; есть среди ключей выгрузки с частотой {len(b & wv1)} = {pct(len(b & wv1), len(b))}; нет {len(b - wv1)}, "
                          f"из них с обоими словами сида {sum(1 for h in b - wv1 if all(w in h for w in words))}")
                print(f"ГОДНЫЕ ВЫГРУЗКИ С ЧАСТОТОЙ ({len(A)}): ответ Google есть по {sum(1 for h in A if h in gv)}, частота Google больше нуля у {sum(1 for h in A if gv.get(h))} = {pct(sum(1 for h in A if gv.get(h)), len(A))}")
                pf2 = {h for h in valid if gv.get(h)}
                print(f"КАРТА НА 3000 ЗАПРОСОВ: годных ключей парсеров с частотой Google {len(pf2)}; тестовый парсер нашёл {len(pf2 & found)} = {pct(len(pf2 & found), len(pf2))}; "
                      f"по сумме частоты Google {pct(GS(pf2 & found), GS(pf2))}; всего годных: с частотой и без — {len(valid & found)} из {len(valid)} = {pct(len(valid & found), len(valid))}")
                if any(h in gv for h in E - ours - wv1):      # 0.5: частота Google запрошена и по всей выгрузке
                    EG = {h for h in E if gv.get(h)}
                    print(f"ОДНА ЛИНЕЙКА — ЧАСТОТА GOOGLE. Выгрузка: ключей {len(E)}, ответ Google по {sum(1 for h in E if h in gv)}, с частотой Google {len(EG)} = {pct(len(EG), len(E))}; "
                          f"частота есть и в выгрузке, и у Google {len(EG & wv1)}; только в выгрузке {len(wv1 - EG)}; только у Google {len(EG - wv1)}; "
                          f"доля с частотой Google среди ключей выгрузки без её частоты {pct(len(EG - wv1), len(E - wv1))}")
                    fl = collections.Counter(fin(h) for h in EG)
                    AG = {h for h in EG if fin(h) == 'VALID'}
                    UN = {h for h in EG if fin(h) == 'нет решения'}
                    print(f"  ключи выгрузки с частотой Google: есть в нашем сырье {len(EG & raw)} = {pct(len(EG & raw), len(EG))}, по сумме частоты Google {pct(GS(EG & raw), GS(EG))}; "
                          f"у тестового парсера {len(EG & found)} = {pct(len(EG & found), len(EG))}; решения фильтров {dict(fl.most_common())}")
                    print(f"ГОДНЫЕ С ЧАСТОТОЙ GOOGLE: у нас {len(of)}; в выгрузке {len(AG)} (и ещё {len(UN)} ключей выгрузки с частотой Google фильтры не видели); "
                          f"общих {len(of & AG)}; только у нас {len(of - AG)}; только в выгрузке {len(AG - of)}; "
                          f"мы покрываем годные выгрузки на {pct(len(of & AG), len(AG))} (по сумме частоты Google {pct(GS(of & AG), GS(AG))}); выгрузка покрывает наши на {pct(len(of & AG), len(of))} "
                          f"(по сумме частоты Google {pct(GS(of & AG), GS(of))})")
                    for lo, hi, name in BUCKETS[1:]:
                        b1, b2 = {h for h in of if lo <= gv[h] <= hi}, {h for h in AG if lo <= gv[h] <= hi}
                        print(f"  частота Google {name}: годных у нас {len(b1)}, в выгрузке {len(b2)}, общих {len(b1 & b2)}; мы покрываем выгрузку на {pct(len(b1 & b2), len(b2))}; "
                              f"не видели фильтры {sum(1 for h in UN if lo <= gv[h] <= hi)}")
                    print(f"  карта на 3000 запросов: из годных выгрузки с частотой Google тестовый парсер нашёл {len(AG & found)} = {pct(len(AG & found), len(AG))}; полное исследование {len(AG & valid)} = {pct(len(AG & valid), len(AG))}")
                allf = of | {h for h in A}
                print(f"ВМЕСТЕ: годных ключей с частотой хотя бы по одному источнику {len(allf)}: только у нас {len(of - A)}, только в выгрузке {len(A - of - ours)}, "
                      f"годные выгрузки, которые у нас есть, но Google частоты не дал {len((A & ours) - of)}, общих {len(of & A)}")
            ob = {h for h in ours if all(w in h for w in words)}
            print(f"ОБРАТНО: наших годных с обоими словами сида {len(ob)}; из них есть среди ключей выгрузки с частотой {len(ob & wv1)} = {pct(len(ob & wv1), len(ob))}, "
                  f"нет {len(ob - wv1)} (из них есть в выгрузке без частоты {len((ob - wv1) & E)}; выгрузка без частоты неполная); "
                  f"наших годных без одного из слов сида {len(ours) - len(ob)}")
        vb = {h for h in valid if both.get(h)}
        print(f"ОБРАТНО: наших годных с обоими словами сида {len(vb)} из {len(valid)}; из них есть в выгрузке {len(vb & E)} = {pct(len(vb & E), len(vb))} "
              f"(в выгрузке не больше 10 000 строк — это верхняя часть списка); наших сырых ключей нет в выгрузке {len(raw - E)}")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
