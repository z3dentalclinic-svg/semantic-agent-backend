"""
Limit Past EN v0.1 — проверка правила «деление полных ответов» на уже собранных настоящих ответах Google другого сида (Andrew 01.01.2027, 05:14:
«предложить точное решение… несколько итераций»). Опыт 27.12.2026 (parser/deep_triple_en.py) набрал перед «solicitors london» и «solicitors» все
сочетания до трёх букв — значит, можно без единого нового запроса посчитать, сколько ключей даёт третья буква целиком и сколько из них берёт правило.
Только читает готовое: ответы того опыта и трассы пяти прогонов сида. Сети нет, парсеры, карта, фильтры и сервис не меняются.
Ключи и подсказки уходят только зашифрованными (как parser/limit_pack_en.py), на экран — числа.
"""
import argparse
import array
import gzip
import hashlib
import json
import lzma
import os
import time

from parser.export_en import WIDTH, seal
from parser.limit_pack_en import Ix, jl

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LIMIT_PAST_EN_BUILD = 'limit_past_en_0.1'


def out(name, obj, pub, t0):
    raw = json.dumps(obj, ensure_ascii=False, separators=(',', ':')).encode('utf-8')
    data = lzma.compress(raw, preset=6)
    print(f"часть {name}: {len(raw) / 1e6:.1f} МБ → {len(data) / 1e6:.2f} МБ сжато; {time.time() - t0:.0f} с", flush=True)
    s = seal(data, os.path.join(ROOT, 'ops', pub))
    print(f"#EK {name} {hashlib.sha256(data).hexdigest()} {len(data)} {s['key']}")
    for i in range(0, len(s['data']), WIDTH):
        print(f"#ED {name} {s['data'][i:i + WIDTH]}")
    print(f"#EE {name} {time.time() - t0:.0f} с", flush=True)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    t0 = time.time()
    job = json.load(open(os.path.join(ROOT, 'ops', 'limit_past_en_job.json'), encoding='utf-8'))
    print(LIMIT_PAST_EN_BUILD, flush=True)
    for v in job.get('triples') or ():
        f = os.path.join(a.out_base, f"deep-triple-{v}.trace.jsonl.gz")
        if not os.path.isfile(f):
            print(f'{v}: файла нет'); continue
        S, SD, TY, ST, L, rows = Ix(), Ix(), Ix(), Ix(), Ix(), []
        full = 0
        for r in jl(f):
            l = tuple(S(str(x)) for x in r.get('res') or ())
            full += len(l) >= 15
            rows.append([SD(r.get('seed')), TY(r.get('typed')), ST(r.get('st')), L(l)])
        print(f"{v}: ответов {len(rows)}, полных {full}, разных подсказок {len(S.v)}", flush=True)
        out(f'past-trip-{v}', {'S': S.v, 'SD': SD.v, 'TY': TY.v, 'ST': ST.v, 'L': [list(x) for x in L.v], 'rows': rows}, job['pub'], t0)
    agents = set(job.get('agents') or ())
    for item in job.get('runs') or ():
        p, run = item.split('=', 1)
        f = os.path.join(os.environ.get(f'{p.upper()}_EN_RUNS_DIR') or f'/var/data/{p}_en_runs', run, 'trace.jsonl.gz')
        if not os.path.isfile(f):
            print(f'{p} {run}: трассы нет'); continue
        S, Q, Lx, AG, TY, SV, ST, SR = Ix(), Ix(), Ix(), Ix(), Ix(), Ix(), Ix(), Ix()
        cols = {k: array.array('i') for k in ('ag', 'ty', 'sv', 'q', 'cp', 'st', 'L', 'sr')}
        n = skip = 0
        for t in jl(f):
            if agents and (t.get('agent') or '') not in agents:
                skip += 1; continue
            n += 1
            cp = t.get('cp_override')
            cols['ag'].append(AG(t.get('agent') or '')); cols['ty'].append(TY(t.get('suffix_type') or '')); cols['sv'].append(SV(str(t.get('suffix_val') or '')))
            cols['q'].append(Q(str(t.get('query_sent') or ''))); cols['cp'].append(-9 if cp is None else int(cp)); cols['st'].append(ST(t.get('status') or ''))
            cols['L'].append(Lx(tuple(S(str(x)) for x in (t.get('results') or ())))); cols['sr'].append(SR(str(t.get('structure') or '')))
        print(f"{p} {run}: запросов {n}, других агентов {skip}, разных подсказок {len(S.v)}, разных ответов {len(Lx.v)}", flush=True)
        out(f'past-{p}-{run[:15]}', {'S': S.v, 'Q': Q.v, 'L': [list(x) for x in Lx.v], 'AG': AG.v, 'TY': TY.v, 'SV': SV.v, 'ST': ST.v, 'SR': SR.v, 'cols': {k: list(x) for k, x in cols.items()}}, job['pub'], t0)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
