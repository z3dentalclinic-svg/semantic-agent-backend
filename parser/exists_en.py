"""
Exists EN v0.1 — ОТДЕЛЬНЫЙ ночной ЗАМЕР (Andrew 27.12.2026, 03:39): знает ли Google ключ, если набрать его почти целиком.
Каждый ключ закрытого списка — без последней буквы, курсор в конце, Великобритания, языки en и es. Google полностью набранное не повторяет,
поэтому буква срезана. Контроль — те же ключи с перемешанными добавленными словами (фразы, которых никто не вводил).
"""
import argparse
import asyncio
import json
import os
import random

from parser.deep_prefix_en import ROOT, busy, norm, rows_of
from parser.planner_deep_en import export, unbox
from parser.suggest_modes_en import q_, send


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'exists_en_job.json'), encoding='utf-8'))
    if busy():
        print('идёт прогон EN-парсеров — останов'); return 1
    from parser.missed_endpoint_en import _proven_tempo
    tempo = _proven_tempo()
    box = unbox(os.path.join(a.out_base, 'planner_deep', 'inbox.pem'), os.path.join(ROOT, job['inbox']))
    rnd, words = random.Random(4), [w for ks in box.values() for k in ks for w in norm(k).split() if w not in ('solicitors', 'solicitor', 'london', 'in')]
    allk = {norm(k) for ks in box.values() for k in ks}
    box['контроль: случайные слова'] = [k for k in {f"{rnd.choice(words)} {rnd.choice(words)} solicitors london" for _ in range(job['control'])} if k not in allk]
    res = {}
    for lang in job['langs']:
        keys = sorted({norm(k) for ks in box.values() for k in ks})
        pr = asyncio.run(send('solicitors london', [q_(k[:-1], k[:-1], 'ex', len(k) - 1) for k in keys], job['country'], lang, tempo))
        for r in rows_of(pr):
            if r['st'] not in ('ok', 'empty'):
                continue
            for i, x in enumerate(map(norm, r['res'])):
                if x[:-1] == r['typed']:
                    res.setdefault(x, {})[lang] = '.'.join(str(s) for s in (r['sub'][i] if i < len(r['sub']) else []))
    for nm, ks in box.items():
        ks = {norm(k) for k in ks}; h = [k for k in ks if k in res]
        print(f"{nm}: ключей {len(ks)}, Google подсказал сам ключ {len(h)}, {len(h) / max(len(ks), 1):.0%}; " + ', '.join(f"{l} {sum(l in res[k] for k in h)}" for l in job['langs']), flush=True)
    export('exists-' + job['tag'], {'res': res, 'control': box['контроль: случайные слова']})
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
