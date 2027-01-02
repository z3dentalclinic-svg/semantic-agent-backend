"""
Groups EN v0.1 — сравнение с внешней выгрузкой по уникальным запросам, а не по формулировкам (Andrew 02.01.2027, 04:57: «если взять
не формулировки, а именно уникальные ключи по этой графе — что получим и у них, и у нас»).
Планировщик Google в одном обращении сам склеивает близкие формулировки: строка ответа относится к своему ключу и ко всем его близким
вариантам из того же списка (в модуле сервиса — поле merged_with). Все ключи с частотой — наши годные (парсеры, планировщик) и внешняя
выгрузка (закрытый список) — уходят ОДНИМ обращением (предел Google — 10 000 ключей), поэтому склейка действует на весь список сразу.
Группа склеенных формулировок = один уникальный запрос по Google; её частота — частота Google.
Считается на сервере; на экран — только числа. Состав групп уходит зашифрованным (открытый ключ ops/give_pub.pem) — для разбора у сверяющего.
Модуль сервиса utils/keyword_planner.py только читается; запрос к Google бесплатный (одно обращение на сид).
"""
import argparse
import asyncio
import collections
import gzip
import hashlib
import importlib.util
import json
import os
import sys
import time

from parser.export_en import WIDTH, seal
from parser.merge_en import canon
from parser.planner_deep_en import unbox
from parser.planner_en import ask, clean, fits
from parser.test_compare_en import slug_of

# GROUPS_EN_BUILD = 'groups_en_0.1'
GROUPS_EN_BUILD = 'groups_en_0.2'                # 02.01, 05:05: склейка Google по близким вариантам неполная — десятки отдельных строк несут одну и ту же
#                                                  статистику; вторая склейка — строки с одинаковым помесячным рядом за 12 месяцев (одна статистика Google = один запрос)
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BUCKETS = (('10', 1, 10), ('11–50', 11, 50), ('51–100', 51, 100), ('101–1000', 101, 1000), ('от 1001', 1001, 10 ** 12))
LIMIT = 10000


def valid_of(base, tag, slug):
    out = {}
    f = os.path.join(base, f'{tag}-{slug}', 'result.jsonl.gz')
    if os.path.isfile(f):
        with gzip.open(f, 'rt', encoding='utf-8') as g:
            for line in g:
                o = json.loads(line)
                if o.get('label') == 'VALID':
                    out.setdefault(canon(o['keyword']), o['keyword'])
    return out


def table(title, rows):
    """rows: [(частота, у внешней, у нас)] → строки таблицы по частоте"""
    print(title)
    print('   частота | у выгрузки | у нас | пересечение | только у нас | только у выгрузки')
    tot = [0] * 5
    for name, lo, hi in BUCKETS:
        x = [0] * 5
        for v, s, o in rows:
            if lo <= v <= hi:
                for i, f in enumerate((s, o, s and o, o and not s, s and not o)):
                    x[i] += bool(f)
        tot = [a + b for a, b in zip(tot, x)]
        print(f"   {name:9} | " + ' | '.join(f"{n:6}" for n in x))
    print('   всего     | ' + ' | '.join(f"{n:6}" for n in tot))


async def run(a, job, mod):
    box = unbox(os.path.join(a.out_base, 'planner_deep', 'inbox.pem'), os.path.join(ROOT, job['inbox']))
    name, code = job['country']
    for seed in job['seeds']:
        slug, t0 = slug_of(seed), time.time()
        own = valid_of(a.out_base, job['parser_tag'], slug)
        plan = {c: k for c, k in valid_of(a.out_base, job['planner_tag'], slug).items() if c not in own}
        ext = {}
        for k in (box.get(seed) or {}):
            ext.setdefault(canon(k), k)
        with gzip.open(os.path.join(a.out_base, 'research-new', f'volume-{slug}.json.gz'), 'rt', encoding='utf-8') as g:
            gv = {h: max((x or 0) for x in v) for h, v in (json.load(g).get('volume') or {}).items()}
        text = {**ext, **plan, **own}
        orig = {}
        for c, k in text.items():
            if gv.get(c, 0) > 0:
                q = clean(k)
                if fits(q):
                    orig.setdefault(q, set()).add(c)
        qs = sorted(orig)
        print(f"{GROUPS_EN_BUILD}: {seed}: годных ключей парсеров {len(own)}, только планировщика {len(plan)}, ключей выгрузки {len(ext)}; "
              f"с частотой Google (к запросу) {len(qs)}; предел одного обращения {LIMIT}", flush=True)
        if len(qs) > LIMIT:
            print('   ключей больше предела одного обращения — склейка была бы неполной; не запущено')
            continue
        mod.METRICS_BATCH = LIMIT
        m, st, bad = await ask(mod, qs, code)
        print(f"   {name}: ответ по {len(m)} из {len(qs)}; строк ответа со склейкой {st.get('merged_rows')}; ошибки {bad or 'нет'}; {time.time() - t0:.0f} с", flush=True)
        nk = mod.norm_key
        idx = {}
        for q in qs:
            idx.setdefault(nk(q), q)
        parent = {q: q for q in qs}

        def find(x):
            while parent[x] != x:
                parent[x] = parent[parent[x]]
                x = parent[x]
            return x

        for q, row in m.items():
            for o in row.get('merged_with') or ():
                b = idx.get(nk(o))
                if b is not None and q in parent:
                    ra, rb = find(q), find(b)
                    if ra != rb:
                        parent[rb] = ra
        groups = collections.defaultdict(list)
        for q in qs:
            if q in m:
                groups[find(q)].append(q)
        G, keyrows, FP = [], [], []
        for root, members in groups.items():
            v = max(int((m[q].get('volume') or 0)) for q in members)
            cs = sorted({c for q in members for c in orig[q]})
            s, o, p = any(c in ext for c in cs), any(c in own for c in cs), any(c in plan for c in cs)
            G.append((v, s, o, p, cs))
            r0 = m[members[0]]                                # 0.2: отпечаток статистики — помесячный ряд
            FP.append((v, tuple(x[2] for x in (r0.get('monthly') or ()))))
            for c in cs:
                keyrows.append((v, c in ext, c in own))
        FP = [f for g, f in zip(G, FP) if g[0] > 0]
        G = [g for g in G if g[0] > 0]
        keyrows = [r for r in keyrows if r[0] > 0]
        table(f"   ПО КЛЮЧАМ (формулировкам), частота из этого же обращения: ключей {len(keyrows)}", keyrows)
        table(f"   ПО УНИКАЛЬНЫМ ЗАПРОСАМ (группам Google): групп {len(G)}", [(v, s, o) for v, s, o, p, cs in G])
        table("   ПО УНИКАЛЬНЫМ ЗАПРОСАМ, у нас = парсеры + планировщик", [(v, s, o or p) for v, s, o, p, cs in G])
        same = collections.defaultdict(lambda: [0, False, False, False, 0])     # 0.2: одна статистика Google → [частота, у выгрузки, у нас, планировщик, групп]
        fid = {}
        for (v, s, o, p, cs), f in zip(G, FP):
            x = same[f]
            x[0], x[1], x[2], x[3], x[4] = v, x[1] or s, x[2] or o, x[3] or p, x[4] + 1
            fid.setdefault(f, len(fid))
        print(f"   строк ответа без помесячного ряда: {sum(1 for f in FP if not f[1])}; разных помесячных рядов {len(same)}; из них с частотой от 101: {sum(1 for x in same.values() if x[0] > 100)}")
        table(f"   ПО ЗАПРОСАМ С ОДНОЙ СТАТИСТИКОЙ GOOGLE (одинаковый помесячный ряд): {len(same)}; надёжно только для частоты от 101", [(x[0], x[1], x[2]) for x in same.values()])
        table("   ПО ЗАПРОСАМ С ОДНОЙ СТАТИСТИКОЙ GOOGLE, у нас = парсеры + планировщик", [(x[0], x[1], x[2] or x[3]) for x in same.values()])
        sizes = collections.Counter(min(len(cs), 6) for v, s, o, p, cs in G)
        print('   размер групп (формулировок в группе → групп): ' + ', '.join(f"{'6 и больше' if k == 6 else k} → {sizes[k]}" for k in sorted(sizes)))
        top = sorted((g for g in G if g[0] > 1000), key=lambda g: -len(g[4]))[:12]
        print('   самые большие группы с частотой от 1001 (частота: формулировок всего / у выгрузки / у нас): ' +
              '; '.join(f"{v}: {len(cs)} / {sum(1 for c in cs if c in ext)} / {sum(1 for c in cs if c in own)}" for v, s, o, p, cs in top))
        data = gzip.compress(json.dumps({'seed': seed, 'country': name, 'when': time.strftime('%Y-%m-%d %H:%M'), 'groups': [[v, cs, fid[f]] for (v, s, o, p, cs), f in zip(G, FP)]}, ensure_ascii=False).encode('utf-8'), 9)
        z = seal(data, os.path.join(ROOT, 'ops', 'give_pub.pem'))
        print(f"#GK {slug} {hashlib.sha256(data).hexdigest()} {len(data)} {z['key']}")
        for i in range(0, len(z['data']), WIDTH):
            print(f"#GD {slug} {z['data'][i:i + WIDTH]}")
    return 0


async def work(a):
    job = json.load(open(os.path.join(ROOT, 'ops', 'groups_en_job.json'), encoding='utf-8'))
    sp = importlib.util.spec_from_file_location('kp', os.path.join(a.app, 'utils', 'keyword_planner.py'))
    mod = importlib.util.module_from_spec(sp)
    sys.modules['kp'] = mod
    sp.loader.exec_module(mod)
    print(f"{GROUPS_EN_BUILD}: модуль планировщика {mod.BUILD}, настроен: {'да' if mod.is_configured() else 'нет'}", flush=True)
    return await run(a, job, mod)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    ap.add_argument('--app', required=True)
    return asyncio.run(work(ap.parse_args(argv)))


if __name__ == '__main__':
    raise SystemExit(main())
