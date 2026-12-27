"""
Deep Triple EN v0.1 — ОТДЕЛЬНЫЙ опытный запуск (решение Andrew 27.12.2026, 03:14: «запусти два варианта с лондоном и без лондона»).
Карта префикса, парсеры и сервис не меняются.

Вопрос опыта. Во всех прогонах сида стоял город. Часть слов Google показывает рядом с ядром только без города
(«remortgage solicitors»). Сколько даёт сид без города и сколько тот же перебор с городом — в равных условиях.

Что отправляется: все сочетания из одной, двух и трёх букв перед сидом, курсор сразу после букв, агент chrome, каждый запрос один раз.
Никакого отбора «полных» пар: печатаются все 26 + 676 + 17576 на каждую запись сида. Варианты — в ops/deep_triple_en_job.json.

Отправка — MissedParserEN без изменений (пул, темп, остановка по сбоям), подменяется только карта. На экран — числа, ключи —
зашифрованной выгрузкой; ответы целиком остаются на сервере.
"""
import argparse
import asyncio
import collections
import gc
import gzip
import hashlib
import json
import os
import time

from parser.deep_prefix_en import ABC, FULL, ROOT, MapGen, busy, norm, raw_keys, rows_of
from parser.export_en import WIDTH, seal
from parser.missed_generator_en import MissedQueryEN
from parser.missed_parser_en import MissedParserEN, PARSER_BUILD

DEEP_TRIPLE_BUILD = "deep_triple_en_0.1"


def words(depth):
    out = ['']
    for _ in range(depth):
        out = [x + c for x in out for c in ABC]
    return out


def queries(seed, depths, limit=None):
    out = []
    for d in depths:
        for t in words(d)[:limit]:
            out.append(MissedQueryEN(query=f"{t} {seed}", suffix_val=t, suffix_label=f"dp|d{d}|{t}", suffix_type="DP", priority=1,
                                     markers=["deep_triple"], cp_override=len(t), variant=f"d{d}", agents=("chrome",), seed_variant=f"d{d}",
                                     morph_kind=f"d{d}", side="pfx", variant_text="", cp_tag=f"start+{len(t)}"))
    return out


async def send(seed, qs, job, tempo):
    p = MissedParserEN()
    p.generator = MapGen(seed, qs)
    return await p.parse(seed, country=job['country'], language='en', city=job.get('city'), include_experiments=False, include_human=False,
                         include_mobile=False, include_extra_agents=False, **tempo)


def export(name, obj):
    data = gzip.compress(json.dumps(obj, ensure_ascii=False, separators=(',', ':')).encode('utf-8'), 9)
    s = seal(data, os.path.join(ROOT, 'ops', 'export_pub_deep_prefix.pem'))
    print(f"#EK {name} {hashlib.sha256(data).hexdigest()} {len(data)} {s['key']}")
    for i in range(0, len(s['data']), WIDTH):
        print(f"#ED {name} {s['data'][i:i + WIDTH]}")
    print(f"#EE {name}", flush=True)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'deep_triple_en_job.json'), encoding='utf-8'))
    b = busy()
    if b:
        print('идёт прогон EN-парсеров:', b, '— останов'); return 1
    from parser.missed_endpoint_en import _proven_tempo
    tempo, t0 = _proven_tempo(), time.time()
    raw = raw_keys(job['runs'])
    print(f"{DEEP_TRIPLE_BUILD}, отправка {PARSER_BUILD}; страна {job['country']}; ключей в сырье {len(raw)}", flush=True)
    for v in job['variants']:
        keys, health = {}, []                                 # ключ → [биты «запись сида × глубина», подтипы]
        trace = gzip.open(os.path.join(a.out_base, f"deep-triple-{job['tag']}-{v['name']}.trace.jsonl.gz"), 'wt', encoding='utf-8')
        stop = None
        for si, seed in enumerate(v['seeds']):
            qs = queries(seed, job['depths'], job.get('limit'))
            pr = asyncio.run(send(seed, qs, job, tempo))
            rows = rows_of(pr)
            stop = ((pr.health or {}).get('sequential') or {}).get('aborted')
            del pr
            st, full, uniq = collections.Counter(), collections.Counter(), collections.defaultdict(set)
            for r in rows:
                d = int(r['form'][1:]); st[r['st']] += 1; full[d] += len(r['res']) >= FULL
                for i, k in enumerate(r['res']):
                    k = norm(k); uniq[d].add(k)
                    o = keys.setdefault(k, [0, set()])
                    o[0] |= 1 << (si * 4 + d - 1)
                    o[1].update(str(x) for x in (r['sub'][i] if i < len(r['sub']) else []))
                trace.write(json.dumps({'seed': seed, **r}, ensure_ascii=False) + '\n')
            health.append({'seed': seed, 'queries': len(qs), 'requests': len(rows), 'status': dict(st), 'aborted': stop})
            new, line = set(), []
            for d in job['depths']:
                line.append(f"{d} б.: ключей {len(uniq[d])}, сверх меньшей глубины {len(uniq[d] - new)}, полных списков {full[d]}")
                new |= uniq[d]
            print(f"{v['name']} / {seed}: запросов {len(qs)}, отправлено {len(rows)}, ответы {dict(st)}, остановка {stop}; {time.time() - t0:.0f} с", flush=True)
            print('   ' + '; '.join(line), flush=True)
            del rows, uniq; gc.collect()
            if stop:
                break
        trace.close()
        keep = {k: o for k, o in keys.items() if any(w in k for w in v['keep'])}
        print(f"{v['name']}: разных ключей {len(keys)}, нет в сырье {sum(k not in raw for k in keys)}; в выгрузке {len(keep)}", flush=True)
        export(f"deep-triple-{job['tag']}-{v['name']}", {'build': DEEP_TRIPLE_BUILD, 'job': job, 'variant': v, 'health': health,
               'keys': [[k, o[0], '.'.join(sorted(o[1])), int(k in raw)] for k, o in sorted(keep.items())]})
        if stop:
            print('остановка по сбоям — следующий вариант не запускаю'); return 1
    print(f"готово за {time.time() - t0:.0f} с")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
