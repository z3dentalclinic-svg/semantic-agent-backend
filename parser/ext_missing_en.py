"""
Ext Missing EN v0.1 — что за годные ключи с частотой Google есть во внешней выгрузке и нет у нас, и откуда они
(Andrew 01.01.2027, 04:40: «сделай анализ, что это за ключи, которых мы не видим, и откуда они приходят: недостающий источник или своя карта»).
  --mode shape   без сети: как устроены ключи трёх групп — только в выгрузке, общие, только у нас (порядок слов сида, куда добавлены слова,
                 число слов, формы слов сида).
  --mode exists  живая проверка, как в parser/exists_en.py (Andrew 27.12.2026): ключ набирается в подсказках Google без последней буквы,
                 курсор в конце, тот же регион, что у исследования. Подсказал Google сам ключ — он есть в нашем источнике, дело в карте;
                 не подсказал — источник другой. Контроль «должен найтись» — общие ключи (их дали наши парсеры); контроль «не должен» —
                 фразы с перемешанными добавленными словами. Запускается, только когда пул свободен (очередь парсеров не идёт).
Выгрузка — закрытый список (зашифрован ключом сервера). Парсеры, карта, фильтры и сервис не меняются. На экран — только числа;
ответы по ключам сохраняются на сервере (out/research-new/exists-<сид>.json.gz).
"""
import argparse
import asyncio
import collections
import gzip
import json
import os
import random
import time

from parser.merge_en import canon
from parser.planner_deep_en import unbox
from parser.test_compare_en import slug_of

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EXT_MISSING_EN_BUILD = 'ext_missing_en_0.1'
BUCKETS = ((1, 10, '10'), (11, 50, '11–50'), (51, 100, '51–100'), (101, 1000, '101–1000'), (1001, 10 ** 9, 'от 1001'))
pct = lambda a, b: f'{100.0 * a / b:.1f}%' if b else '—'


def shape(c, stems):
    """Как ключ устроен относительно сида из двух слов."""
    t = c.split()
    i = [n for n, w in enumerate(t) if w.startswith(stems[0])]
    j = [n for n, w in enumerate(t) if w.startswith(stems[-1])]
    if not i or not j:
        return 'нет одного из слов сида'
    adj = [a for a in i if a + 1 in j]
    if adj:
        before, after = adj[0] > 0, adj[0] + 2 < len(t)
        return 'слова перед сидом' if before and not after else 'слова после сида' if after and not before else 'слова с обеих сторон' if before else 'только сид'
    if any(a < b for a in i for b in j):
        return 'слова внутри сида'
    return 'обратный порядок слов сида'


def groups(a, job, seed):
    """→ (только в выгрузке, общие, только у нас, частота Google, исходное написание ключей выгрузки)."""
    slug = slug_of(seed)
    box = unbox(os.path.join(a.out_base, 'planner_deep', 'inbox.pem'), os.path.join(ROOT, job['inbox']))
    orig = {}
    for k in (box.get(seed) or {}):
        orig.setdefault(canon(k), ' '.join(str(k).lower().split()))
    lab = {}
    for tag in job['tags']:                                   # сначала решения по ключам парсеров, потом по внешним
        f = os.path.join(a.out_base, f'{tag}-{slug}', 'result.jsonl.gz')
        with gzip.open(f, 'rt', encoding='utf-8') as g:
            for line in g:
                o = json.loads(line)
                c = canon(o['keyword'])
                orig.setdefault(c, ' '.join(str(o['keyword']).lower().split()))
                if tag == job['tags'][0]:
                    if lab.get(c) != 'VALID':
                        lab[c] = o.get('label')
                elif c not in lab or lab[c] == 'x':
                    lab[c] = 'x' if o.get('label') != 'VALID' else 'XVALID'
    with gzip.open(os.path.join(a.out_base, 'research-new', f'volume-{slug}.json.gz'), 'rt', encoding='utf-8') as g:
        gv = {h: max((x or 0) for x in v) for h, v in (json.load(g).get('volume') or {}).items()}
    plan = set()
    pf = os.path.join(a.out_base, 'planner', slug + '.json.gz')
    if os.path.isfile(pf):
        with gzip.open(pf, 'rt', encoding='utf-8') as g:
            plan = {canon(k) for k, _v in ((json.load(g).get('ideas') or {}).get(job.get('planner_country') or 'Великобритания') or [])}
    ok = lambda h: lab.get(h) in ('VALID', 'XVALID')
    ours = {h for h, v in lab.items() if v == 'VALID' and gv.get(h)} | {h for h in plan if ok(h) and gv.get(h)}
    ext = {canon(k) for k in (box.get(seed) or {})}
    theirs = {h for h in ext if ok(h) and gv.get(h)}
    return theirs - ours, theirs & ours, ours - theirs, gv, orig


def do_shape(a, job):
    for seed in job['seeds']:
        only_ext, both, only_us, gv, _orig = groups(a, job, seed)
        stems = [w[:6] for w in seed.split()]
        sw = set(seed.split())
        print(f"{EXT_MISSING_EN_BUILD}, разбор по виду: сид «{seed}»; только в выгрузке {len(only_ext)}, общих {len(both)}, только у нас {len(only_us)}", flush=True)
        G = (('только в выгрузке', only_ext), ('общие', both), ('только у нас', only_us))
        for name, S in G:
            c = collections.Counter(shape(h, stems) for h in S)
            print(f"ВИД — {name} ({len(S)}): " + '; '.join(f"{k} {v} = {pct(v, len(S))}" for k, v in c.most_common()))
        for name, S in G:
            c = collections.Counter(min(len(h.split()), 8) for h in S)
            print(f"ЧИСЛО СЛОВ — {name}: " + '; '.join(f"{k}{'+' if k == 8 else ''}: {v} = {pct(v, len(S))}" for k, v in sorted(c.items())))
        for name, S in G:
            exact = sum(1 for h in S if sw <= set(h.split()))
            print(f"ФОРМЫ СЛОВ СИДА — {name}: слова сида в точной форме {exact} = {pct(exact, len(S))}, в другой форме (множественное число и т.п.) {len(S) - exact}")
        for lo, hi, bn in BUCKETS:
            b = {h for h in only_ext if lo <= gv.get(h, 0) <= hi}
            c = collections.Counter(shape(h, stems) for h in b)
            print(f"ТОЛЬКО В ВЫГРУЗКЕ, частота Google {bn} ({len(b)}): " + '; '.join(f"{k} {v}" for k, v in c.most_common()))
        # добавленные слова: встречается ли первое добавленное слово ключа «только в выгрузке» среди наших годных (мы эту область задевали)
        def added(h):
            return [w for w in h.split() if not any(w.startswith(s) for s in stems)]
        ourw = collections.Counter(w for h in (both | only_us) for w in set(added(h)))
        n1 = sum(1 for h in only_ext if added(h) and all(w in ourw for w in added(h)))
        n0 = sum(1 for h in only_ext if added(h) and not any(w in ourw for w in added(h)))
        print(f"ДОБАВЛЕННЫЕ СЛОВА в ключах «только в выгрузке»: все слова встречаются и в наших годных ключах — {n1} = {pct(n1, len(only_ext))}; "
              f"ни одно не встречается — {n0} = {pct(n0, len(only_ext))}; частично — {len(only_ext) - n1 - n0}")
    return 0


async def ask(seed, typed, job, slow):
    """Живые запросы: каждая строка typed — в подсказки, курсор в конце. → {typed: [подсказки] или None, если ответа нет}."""
    from parser.deep_prefix_en import MapGen, rows_of
    from parser.missed_endpoint_en import BATCH_MAX_FAIL_SHARE, BATCH_PACE_DEFAULT_LEVEL, BATCH_PACE_LADDER, BATCH_SLOW_IP_LEVEL
    from parser.missed_parser_en import MissedParserEN
    from parser.suggest_modes_en import q_
    p = MissedParserEN()
    p.generator = MapGen(seed, [q_(t, t, 'ex', len(t)) for t in typed])
    tempo = {'stage_pause': tuple(BATCH_PACE_LADDER[BATCH_PACE_DEFAULT_LEVEL]), 'ip_pause': {ip: tuple(BATCH_PACE_LADDER[BATCH_SLOW_IP_LEVEL]) for ip in slow},
             'abort_fail_share': BATCH_MAX_FAIL_SHARE}
    pr = await p.parse(seed, country=job['country'], language=job['language'], city=job.get('city'), include_experiments=False, include_human=False,
                       include_mobile=False, include_extra_agents=False, **tempo)
    out = {}
    for r in rows_of(pr):
        out[r['typed']] = [str(x) for x in r['res']] if r['st'] in ('ok', 'empty') else out.get(r['typed'])
    return out


def do_exists(a, job, ask_fn=None):
    from parser.deep_prefix_en import busy
    st = json.load(open(os.path.join(a.out_base, 'research-new', 'state.json'), encoding='utf-8'))
    slow = list(st.get('slow_ips') or [])
    for seed in job['seeds']:
        slug = slug_of(seed)
        only_ext, both, _only_us, gv, orig = groups(a, job, seed)
        stems = [w[:6] for w in seed.split()]
        rnd = random.Random(4)
        pos = set(rnd.sample(sorted(both), min(int(job['control_found']), len(both))))
        added = lambda h: [w for w in h.split() if not any(w.startswith(s) for s in stems)]
        pool_w = [w for h in sorted(only_ext) for w in added(h)]
        known, neg = set(orig) | set(gv), set()
        src = sorted(only_ext)
        for _ in range(int(job['control_fake']) * 20):
            if len(neg) >= int(job['control_fake']) or not pool_w:
                break
            h = rnd.choice(src)
            if len(added(h)) < 2:
                continue
            k = ' '.join(rnd.choice(pool_w) if not any(w.startswith(s) for s in stems) else w for w in h.split())
            if canon(k) not in known and k != h:
                neg.add(canon(k))
        text = lambda h: orig.get(h) or h
        typed = {}
        for grp, S in (('только в выгрузке', only_ext), ('контроль: общие ключи', pos), ('контроль: выдуманные фразы', neg)):
            for h in S:
                k = text(h)
                if len(k) > 3:
                    typed.setdefault(k[:-1], []).append((grp, h))
        print(f"{EXT_MISSING_EN_BUILD}, проверка в подсказках: сид «{seed}»; только в выгрузке {len(only_ext)}, контроль общих {len(pos)}, контроль выдуманных {len(neg)}; "
              f"запросов {len(typed)}; медленных адресов {len(slow)}", flush=True)
        if job.get('dry'):
            continue
        for i in range(int(job.get('wait_free_sec') or 0) // 10 + 1):
            b = busy()
            if not b:
                break
            if i == int(job.get('wait_free_sec') or 0) // 10:
                print(f'пул занят очередью парсеров {b} — не запущено'); return 1
            time.sleep(10)
        t0 = time.time()
        res = asyncio.run((ask_fn or ask)(seed, sorted(typed), job, slow))
        hit = {}
        for t, L in typed.items():
            sug = res.get(t)
            cs = None if sug is None else {canon(x) for x in sug}
            for grp, h in L:
                hit[h] = None if cs is None else ('сам ключ' if h in cs else 'продолжение' if any(x.startswith(h + ' ') for x in cs) else 'нет')
        print(f"ответов {sum(1 for v in res.values() if v is not None)} из {len(typed)}; {time.time() - t0:.0f} с", flush=True)
        f = os.path.join(a.out_base, 'research-new', f'exists-{slug}.json.gz')
        with gzip.open(f + '.tmp', 'wt', encoding='utf-8') as g:
            json.dump({'seed': seed, 'when': time.strftime('%Y-%m-%d %H:%M'), 'build': EXT_MISSING_EN_BUILD, 'hit': hit}, g, ensure_ascii=False)
        os.replace(f + '.tmp', f)

        def line(name, S):
            S = [h for h in S if hit.get(h) is not None]
            e, c = sum(1 for h in S if hit[h] == 'сам ключ'), sum(1 for h in S if hit[h] == 'продолжение')
            return f"{name}: проверено {len(S)}; Google подсказал сам ключ {e} = {pct(e, len(S))}; только продолжение ключа {c} = {pct(c, len(S))}; не знает {len(S) - e - c} = {pct(len(S) - e - c, len(S))}"
        print('ИТОГ ' + line('ТОЛЬКО В ВЫГРУЗКЕ', only_ext))
        print('ИТОГ ' + line('КОНТРОЛЬ — общие ключи (их нашли наши парсеры)', pos))
        print('ИТОГ ' + line('КОНТРОЛЬ — выдуманные фразы', neg))
        for lo, hi, bn in BUCKETS:
            print('  ' + line(f'только в выгрузке, частота Google {bn}', {h for h in only_ext if lo <= gv.get(h, 0) <= hi}))
        for sh in ('слова перед сидом', 'слова после сида', 'слова с обеих сторон', 'слова внутри сида', 'обратный порядок слов сида', 'только сид'):
            print('  ' + line(f'только в выгрузке, {sh}', {h for h in only_ext if shape(h, stems) == sh}))
        for n in range(2, 9):
            print('  ' + line(f"только в выгрузке, слов {n}{'+' if n == 8 else ''}", {h for h in only_ext if min(len(h.split()), 8) == n}))
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    ap.add_argument('--mode', required=True, choices=('shape', 'exists'))
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'ext_missing_en_job.json'), encoding='utf-8'))
    return do_shape(a, job) if a.mode == 'shape' else do_exists(a, job)


if __name__ == '__main__':
    raise SystemExit(main())
