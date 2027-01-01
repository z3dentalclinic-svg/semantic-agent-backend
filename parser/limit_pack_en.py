"""
Limit Pack EN v0.1 — закрытая выгрузка для разбора «ключи за лимитом подсказок» по одному сиду (Andrew 01.01.2027, 05:14: «на этом сиде
найти точную причину потерь и предложить точное решение»).
Только читает готовое: трассы четырёх прогонов исследования, итоги фильтров (метки n0 и x1), частоту планировщика, проверку в подсказках,
внешнюю выгрузку, прогон тестового парсера. Сети нет, парсеры, карта, фильтры и сервис не меняются.
Ключи и подсказки уходят только зашифрованными (как parser/export_en.py, разрешение Andrew от 23.12.2026): открытая половина ключа —
ops/export_pub_limit.pem. На экран — числа и зашифрованные строки.
"""
import argparse
import array
import collections
import glob
import gzip
import hashlib
import json
import lzma
import os
import time

from parser.export_en import WIDTH, seal
from parser.planner_deep_en import unbox
from parser.test_compare_en import PARSERS, slug_of

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# LIMIT_PACK_EN_BUILD = 'limit_pack_en_0.1'
LIMIT_PACK_EN_BUILD = 'limit_pack_en_0.2'          # 0.2: поле meta_types — по выбранным блокам ещё и метки Google (тип, подтипы, релевантность) и метка адреса


class Ix:
    """Строка → номер."""

    def __init__(self):
        self.d, self.v = {}, []

    def __call__(self, x):
        i = self.d.get(x)
        if i is None:
            i = self.d[x] = len(self.v)
            self.v.append(x)
        return i


def jl(path):
    with gzip.open(path, 'rt', encoding='utf-8') as g:
        for line in g:
            try:
                yield json.loads(line)
            except ValueError:
                continue


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    t0 = time.time()
    job = json.load(open(os.path.join(ROOT, 'ops', 'limit_pack_en_job.json'), encoding='utf-8'))
    seed = job['seed']
    slug = slug_of(seed)
    rn = os.path.join(a.out_base, 'research-new')
    st = json.load(open(os.path.join(rn, 'state.json'), encoding='utf-8'))
    parts = {}
    want = set(job['parts'])

    if 'keys' in want:
        K = {'seed': seed, 'build': LIMIT_PACK_EN_BUILD, 'runs': {p: {k: v for k, v in ((st['runs'].get(seed) or {}).get(p) or {}).items() if k in ('run_id', 'total_queries', 'total_keywords', 'minutes')} for p in PARSERS}}
        for tag in job['tags']:
            f = os.path.join(a.out_base, f'{tag}-{slug}', 'result.jsonl.gz')
            if os.path.isfile(f):
                K['res_' + tag] = [[o['keyword'], {'VALID': 'V', 'GREY': 'G', 'TRASH': 'T'}.get(o.get('label'), '?'), o.get('code')] for o in jl(f)]
        f = os.path.join(rn, f'volume-{slug}.json.gz')
        if os.path.isfile(f):
            K['volume'] = {h: max((x or 0) for x in v) for h, v in (json.load(gzip.open(f, 'rt', encoding='utf-8')).get('volume') or {}).items()}
        f = os.path.join(rn, f'exists-{slug}.json.gz')
        if os.path.isfile(f):
            K['exists'] = json.load(gzip.open(f, 'rt', encoding='utf-8')).get('hit') or {}
        if job.get('inbox'):
            K['ext'] = unbox(os.path.join(a.out_base, 'planner_deep', 'inbox.pem'), os.path.join(ROOT, job['inbox'])).get(seed) or {}
        f = os.path.join(a.out_base, 'planner', slug + '.json.gz')
        if os.path.isfile(f):
            K['planner'] = json.load(gzip.open(f, 'rt', encoding='utf-8')).get('ideas') or {}
        tests = sorted(glob.glob(os.path.join(a.out_base, 'test-parser', f'*-{slug}')))
        if tests:
            K['test_trace'] = [[t.get('parser'), t.get('agent'), t.get('block'), t.get('link'), t.get('q'), t.get('cp'), t.get('got'), t.get('new'), t.get('status')] for t in jl(os.path.join(tests[-1], 'trace.jsonl.gz'))]
            K['test_found'] = [[t.get('keyword'), t.get('n')] for t in jl(os.path.join(tests[-1], 'found.jsonl.gz'))]
        parts['keys'] = K
        print(f"ключи: " + '; '.join(f"{k} {len(v)}" for k, v in K.items() if hasattr(v, '__len__') and not isinstance(v, str)), flush=True)

    for p in PARSERS:
        if p not in want:
            continue
        r = (st['runs'].get(seed) or {}).get(p) or {}
        d = os.environ.get(f'{p.upper()}_EN_RUNS_DIR') or f'/var/data/{p}_en_runs'
        f = os.path.join(d, str(r.get('run_id')), 'trace.jsonl.gz')
        if not os.path.isfile(f):
            print(f'{p}: трассы нет'); continue
        S, Q, Lx, AG, TY, VA, SV, ST, SD = Ix(), Ix(), Ix(), Ix(), Ix(), Ix(), Ix(), Ix(), Ix()
        MT, IP = Ix(), Ix()
        mt_keep = set(job.get('meta_types', {}).get(p) or ())
        cols = {k: array.array('i') for k in ('ag', 'ty', 'va', 'sv', 'q', 'cp', 'st', 'L', 'sd', 'mt', 'ip')}
        n, skipped = 0, collections.Counter()
        keep = mt_keep or set(job.get('types', {}).get(p) or ())
        for t in jl(f):
            if keep and t.get('suffix_type') not in keep:
                skipped[t.get('suffix_type')] += 1
                continue
            n += 1
            cp = t.get('cp_override')
            cols['ag'].append(AG(t.get('agent') or ''))
            cols['ty'].append(TY(t.get('suffix_type') or ''))
            cols['va'].append(VA(t.get('variant') or ''))
            cols['sv'].append(SV(str(t.get('suffix_val') or '')))
            cols['q'].append(Q(str(t.get('query_sent') or '')))
            cols['cp'].append(-9 if cp is None else int(cp))
            cols['st'].append(ST(t.get('status') or ''))
            cols['L'].append(Lx(tuple(S(str(x)) for x in (t.get('results') or ()))))
            cols['sd'].append(SD(str(t.get('seed_variant') or '')))
            cols['mt'].append(MT(json.dumps(t.get('meta') or [], separators=(',', ':'))) if mt_keep else -1)
            cols['ip'].append(IP(str(t.get('client_id') or '')) if mt_keep else -1)
        parts[p] = {'S': S.v, 'Q': Q.v, 'L': [list(x) for x in Lx.v], 'AG': AG.v, 'TY': TY.v, 'VA': VA.v, 'SV': SV.v, 'ST': ST.v, 'SD': SD.v, 'MT': MT.v, 'IP': IP.v, 'cols': {k: list(v) for k, v in cols.items()}}
        print(f"{p}: запросов {n}, пропущено {sum(skipped.values())}; разных подсказок {len(S.v)}, разных строк запроса {len(Q.v)}, разных ответов {len(Lx.v)}; {time.time() - t0:.0f} с", flush=True)

    for name, pack in parts.items():
        raw = json.dumps(pack, ensure_ascii=False, separators=(',', ':')).encode('utf-8')
        data = lzma.compress(raw, preset=6)
        print(f"часть {name}: {len(raw) / 1e6:.1f} МБ → {len(data) / 1e6:.2f} МБ сжато; {time.time() - t0:.0f} с", flush=True)
        if job.get('dry') or len(data) > float(job.get('max_mb') or 12) * 1e6:
            print(f"часть {name}: не печатается"); continue
        s = seal(data, os.path.join(ROOT, 'ops', job['pub']))
        tag = f"limit-{name}"
        print(f"#EK {tag} {hashlib.sha256(data).hexdigest()} {len(data)} {s['key']}")
        for i in range(0, len(s['data']), WIDTH):
            print(f"#ED {tag} {s['data'][i:i + WIDTH]}")
        print(f"#EE {tag} {time.time() - t0:.0f} с", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
