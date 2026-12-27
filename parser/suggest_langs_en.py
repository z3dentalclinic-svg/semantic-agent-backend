"""
Suggest Langs EN v0.1 — ОТДЕЛЬНЫЙ ночной опыт (Andrew 27.12.2026, 03:39). Подсказки Великобритании с другим языком интерфейса (hl) дали ключи,
которых нет ни в сырье, ни в трёх буквах с hl=en. Здесь: 1) все пары букв × две записи сида × список языков; 2) жадный отбор языков по
приросту; 3) три буквы с отобранными языками; 4) те же пары с курсором в других местах строки. Отправка — MissedParserEN без изменений.
"""
import argparse
import asyncio
import collections
import gzip
import json
import os
import time

from parser.deep_prefix_en import ROOT, busy, norm, raw_keys, rows_of
from parser.deep_triple_en import export, words
from parser.suggest_modes_en import q_, send, two


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'suggest_langs_en_job.json'), encoding='utf-8'))
    if busy():
        print('идёт прогон EN-парсеров — останов'); return 1
    from parser.missed_endpoint_en import _proven_tempo
    tempo, t0, known = _proven_tempo(), time.time(), set(raw_keys(job['runs']))
    for tr in job['traces']:
        with gzip.open(os.path.join(a.out_base, tr), 'rt', encoding='utf-8') as f:
            for line in f:
                known |= {norm(x) for x in json.loads(line)['res']}
    known = {k for k in known if two(k)}
    print(f"известных ключей с обоими словами {len(known)}", flush=True)
    found, by, lim = {}, {}, job.get('limit')
    seeds = ('solicitors london', 'solicitor london')

    def go(mode, seed, lang, qs):
        pr = asyncio.run(send(seed, qs, job['country'], lang, tempo)); rows = rows_of(pr)
        for r in rows:
            for i, k in enumerate(r['res']):
                k = norm(k)
                if two(k):
                    o = found.setdefault(k, [set(), set()]); o[0].add(mode); by.setdefault(mode, set()).add(k)
                    o[1].update(str(x) for x in (r['sub'][i] if i < len(r['sub']) else []))
        stop = ((pr.health or {}).get('sequential') or {}).get('aborted')
        st = dict(collections.Counter(r['st'] for r in rows))
        return stop, st

    def line(mode, st):
        k = by.get(mode, set())
        print(f"{mode}: {st}, ключей {len(k)}, новых {len(k - known)}; {time.time() - t0:.0f} с", flush=True)

    pairs = [t for d in (1, 2) for t in words(d)][:lim]
    for lang in job['langs']:
        for s in seeds:
            stop, st = go(f'пары {lang}', s, lang, [q_(f'{t} {s}', t, 'lang', len(t)) for t in pairs])
            if stop:
                print('остановка', stop); return 1
        line(f'пары {lang}', st)
    pick, seen = [], set(known)
    for _ in range(job['top']):
        best = max((l for l in job['langs'] if l not in pick), key=lambda l: len(by.get(f'пары {l}', set()) - seen))
        g = len(by.get(f'пары {best}', set()) - seen)
        if g < job['min_gain']:
            break
        pick.append(best); seen |= by[f'пары {best}']; print(f"отбор: {best} +{g}", flush=True)
    three = words(3)[:lim]
    for lang in pick:
        for s in seeds:
            stop, st = go(f'три {lang}', s, lang, [q_(f'{t} {s}', t, 'lang3', 3) for t in three])
            if stop:
                print('остановка', stop); break
        line(f'три {lang}', st)
    known2 = known | set(found)
    for form in job['places']:                                # {} — место букв, остальное — сид
        cur = form.index('{}')
        for lang in ['en'] + pick[:1]:
            m = f"место «{form}» {lang}"
            stop, st = go(m, form.replace('{}', '').strip(), lang, [q_(form.replace('{}', t), t, 'place', cur + len(t)) for t in pairs])
            print(f"{m}: {st}, ключей {len(by.get(m, ()))}, новых {len(by.get(m, set()) - known2)}; {time.time() - t0:.0f} с", flush=True)
            if stop:
                break
    n = {k for k in found if k not in known}
    print(f"всего новых {len(n)}; {time.time() - t0:.0f} с", flush=True)
    export(f"suggest-langs-{job['tag']}", {'pick': pick, 'keys': [[k, sorted(o[0]), '.'.join(sorted(o[1])), int(k in known)] for k, o in sorted(found.items())]})
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
