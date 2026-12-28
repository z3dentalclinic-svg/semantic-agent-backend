"""
Dobor Probe EN v0.1 — ОТДЕЛЬНЫЙ ночной прогон (Andrew 28.12.2026, 03:20–03:22): черновик карты добора на всех 13 сидах.
Гонится только добор — существующие карты (суффикс, префикс, инфикс, упущенные) не запускаются и не меняются.
Блоки (S — сид, L — буква a–z, D — цифра, OP / W — слово, ␣ — пробел в конце, | — курсор):
  amp      «L| & co S»                                                    названия фирм
  ld_sfx   «S L D|», «S LD|», «S DL|»                                     буква и цифра после сида
  ld_pfx   «L D| S», «LD| S», «DL| S»                                     буква и цифра перед сидом
  ld_inf   «слово LD| слово» в каждом месте между словами сида            буква и цифра внутри сида
  conn     «S OP L|»: 13 предлогов карты + and, or, vs                    слово + буква после сида
  qaux     «S OP *|», «OP *| S», «OP L| S»: when, who, can, does, do, is, are, should, will
  svc      «S W *|», «W *| S»: 44 служебных слова карты инфикса
  trail    «S OP␣|» (28 слов-операторов карт), «S OP L␣|» (те же 16 слов)  пробел в конце — местные подсказки
  cur      «|S L», «слово |… L»: буква после сида, курсор в начале строки и внутри сида
  alpha    «S X|», «X| S»: 20 букв других алфавитов
  l6       только для сидов из 6+ слов: блоки A, A_num, B, C, D, E, TRG карты суффикса, которых у таких сидов сейчас нет
Слово, которое уже есть в сиде, пропускается (правило карт). Агент chrome. Страна, язык и город — из прогона суффикса.
Сырьё с запросами и метками Google пишется в out/dobor/<сид>.json.gz — его берёт цепочка фильтров (parser/chain_dobor_en.py).
На экран — только числа. Платных запросов нет.
"""
import argparse
import asyncio
import collections
import gzip
import json
import os
import time

from parser.deep_prefix_en import ROOT, MapGen, busy, norm
from parser.infix_generator_en import SERVICE_EN
from parser.missed_parser_en import MissedParserEN
from parser.planner_deep_en import export
from parser.prefix_generator_en import INTENTS_EN, PREPS_EN, QUESTIONS_EN
from parser.suffix_generator_en import SuffixGeneratorEN
from parser.suggest_modes_en import q_
from parser.symbols_probe_en import has_seed, raw_of

ABC = 'abcdefghijklmnopqrstuvwxyz'
DIG = '0123456789'
CONN = [p for p, _ in PREPS_EN] + ['and', 'or', 'vs']                       # 16
QAUX = ['when', 'who', 'can', 'does', 'do', 'is', 'are', 'should', 'will']  # 9
SVC = [w for w, _ in SERVICE_EN]                                           # 44
OPER = [w for ops in (PREPS_EN, QUESTIONS_EN, INTENTS_EN) for w, _ in ops]   # 28
ALPHA = list('áéíóúàèäöüñçßøåæêôłš')                                        # 20
L6_TYPES = ('A', 'A_num', 'B', 'C', 'D', 'E', 'TRG')


def slug_chain(seed):
    """Имя сида в папках цепочки фильтров (как slug_of в parser/chain_run_en.py)."""
    return ''.join(ch if ch.isalnum() else '-' for ch in seed.lower())[:40]


class _NoL6(SuffixGeneratorEN):
    """Карта суффикса без правила «сид из 6+ слов»: такой сид получает блоки сида из 5 слов."""

    def analyze_seed(self, seed):
        a = super().analyze_seed(seed)
        if a.l_level == "L6+":
            a.l_level = "L5+"
        return a


def l6_rows(seed):
    """Строки карты суффикса, которых у длинного сида сейчас нет: [(блок карты, запрос, cp)]."""
    _a, now = SuffixGeneratorEN().generate(seed)
    have = {(q.query, q.cp_override) for q in now}
    _a, full = _NoL6().generate(seed, include_morph=False, include_experiments=False)
    out, seen = [], set()
    for q in full:
        key = (q.query, q.cp_override)
        if q.suffix_type not in L6_TYPES or q.blocked_by or key in have or key in seen:
            continue
        seen.add(key)
        out.append((q.suffix_type, q.query, len(q.query) if q.cp_override is None else q.cp_override))
    return out


def plan(seed):
    """→ {(запрос, cp): [(блок, форма)]}: одинаковые запросы идут один раз."""
    s, w, out = seed.lower(), seed.lower().split(), collections.OrderedDict()
    n = len(s)
    inseed = lambda op: f" {op} " in f" {s} "

    def add(block, form, q, cp):
        ids = out.setdefault((q, cp), [])
        if (block, form) not in ids:
            ids.append((block, form))

    for c in ABC:
        add('amp', 'L & co S', f"{c} & co {s}", 1)
        for d in DIG:
            add('ld_sfx', 'S L D', f"{s} {c} {d}", n + 4); add('ld_sfx', 'S LD', f"{s} {c}{d}", n + 3); add('ld_sfx', 'S DL', f"{s} {d}{c}", n + 3)
            add('ld_pfx', 'L D S', f"{c} {d} {s}", 3); add('ld_pfx', 'LD S', f"{c}{d} {s}", 2); add('ld_pfx', 'DL S', f"{d}{c} {s}", 2)
            for i in range(1, len(w)):
                left = ' '.join(w[:i])
                add('ld_inf', 'W LD W', f"{left} {c}{d} {' '.join(w[i:])}", len(left) + 3)
        for op in CONN:
            if not inseed(op):
                add('conn', 'S OP L', f"{s} {op} {c}", n + len(op) + 3)
                add('trail', 'S OP L_', f"{s} {op} {c} ", n + len(op) + 4)
        for op in QAUX:
            if not inseed(op):
                add('qaux', 'OP L S', f"{op} {c} {s}", len(op) + 2)
        add('cur', 'S L cp0', f"{s} {c}", 0)
        for i in range(1, len(w)):
            add('cur', 'S L cp_in', f"{s} {c}", len(' '.join(w[:i])) + 1)
    for op in QAUX:
        if not inseed(op):
            add('qaux', 'S OP *', f"{s} {op} *", n + len(op) + 3); add('qaux', 'OP * S', f"{op} * {s}", len(op) + 2)
    for op in SVC:
        if not inseed(op):
            add('svc', 'S W *', f"{s} {op} *", n + len(op) + 3); add('svc', 'W * S', f"{op} * {s}", len(op) + 2)
    for op in OPER:
        if not inseed(op):
            add('trail', 'S OP_', f"{s} {op} ", n + len(op) + 2)
    for x in ALPHA:
        add('alpha', 'S X', f"{s} {x}", n + 2); add('alpha', 'X S', f"{x} {s}", 1)
    if len(w) >= 6:
        for typ, q, cp in l6_rows(seed):
            add('l6', typ, q, cp)
    return out


async def send(seed, qs, country, language, city, tempo):
    p = MissedParserEN(); p.generator = MapGen(seed, qs)
    return await p.parse(seed, country=country, language=language, city=city, include_experiments=False, include_human=False, include_mobile=False,
                         include_extra_agents=False, **tempo)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'dobor_probe_en_job.json'), encoding='utf-8'))
    if busy():
        print('идёт прогон EN-парсеров — останов'); return 1
    from parser.missed_endpoint_en import _proven_tempo
    tempo, t0, summary = _proven_tempo(), time.time(), []
    out_dir = os.path.join(a.out_base, 'dobor'); os.makedirs(out_dir, exist_ok=True)
    for si, seed in enumerate(job['seeds']):
        path = os.path.join(out_dir, slug_chain(seed) + '.json.gz')
        if os.path.isfile(path) and not job.get('again'):
            print(f"сид {si + 1}: сырьё добора уже есть — пропуск", flush=True)
            continue
        raw, runs, geo = raw_of(seed)
        country, language, city = (geo or (None, None, None))
        country, language = country or job['country'], language or 'en'
        items = list(plan(seed).items())[:job.get('limit')]
        qs = [q_(q, str(n), 'db', cp) for n, ((q, cp), _ids) in enumerate(items)]
        pr = asyncio.run(send(seed, qs, country, language, city, tempo))
        stop = ((pr.health or {}).get('sequential') or {}).get('aborted')
        K, st, ok = {}, collections.Counter(), has_seed(seed)
        B = collections.defaultdict(lambda: [0, 0, set()])                 # (блок, форма) → [запросов, непустых, ключи]
        for t in pr.trace:
            lab = str(t.get('suffix_label') or '')
            if not lab.startswith('dp|db|'):
                continue
            (q, cp), ids = items[int(lab.split('|', 2)[2])]
            st[t.get('status')] += 1
            res, meta = [norm(x) for x in (t.get('results') or [])], t.get('meta') or []
            for bf in ids:
                b = B[bf]; b[0] += 1; b[1] += bool(res); b[2].update(res)
            for i, k in enumerate(res):
                x = K.setdefault(k, {'q': [], 'b': [], 't': set(), 's': set()})
                if [q, cp] not in x['q']:
                    x['q'].append([q, cp])
                for bf in ids:
                    if list(bf) not in x['b']:
                        x['b'].append(list(bf))
                m = meta[i] if i < len(meta) else None
                if isinstance(m, (list, tuple)) and m:
                    if m[0]:
                        x['t'].add(m[0])
                    x['s'].update((m[1] if len(m) > 1 else None) or [])
        new = {k for k in K if k not in raw}
        print(f"сид {si + 1} ({len(seed.split())} слов): прогонов в сырье {runs}, ключей в сырье {len(raw)}, страна {country}, город {'есть' if city else 'нет'}; "
              f"запросов {len(items)}, {dict(st)}, ключей {len(K)}, нет в сырье {len(new)}, из них со словами сида {sum(map(ok, new))}; остановка {stop}; {time.time() - t0:.0f} с", flush=True)
        blocks = collections.defaultdict(lambda: [0, 0, set()])
        forms = {}
        for (blk, form), (n, ne, ks) in sorted(B.items()):
            b = blocks[blk]; b[0] += n; b[1] += ne; b[2] |= ks
            forms[f"{blk}|{form}"] = [n, ne, len(ks), len(ks - raw), sum(map(ok, ks - raw))]
        bl = {}
        for blk in sorted(blocks):
            n, ne, ks = blocks[blk]
            bl[blk] = [n, ne, len(ks), len(ks - raw), sum(map(ok, ks - raw))]
            print(f"   {blk:7} запросов {n:5}, непустых {ne:5}, ключей {len(ks):6}, нет в сырье {len(ks - raw):5}, из них со словами сида {sum(map(ok, ks - raw)):5}", flush=True)
        if stop:
            print('   остановка парсера — сырьё сида не записано'); summary.append({'seed': seed, 'stop': stop}); break
        tmp = path + '.tmp'
        with gzip.open(tmp, 'wt', encoding='utf-8', compresslevel=6) as f:
            json.dump({'seed': seed, 'build': 'dobor_probe_en_0.1', 'geo': [country, language, city], 'queries': len(items), 'raw_n': len(raw),
                       'keys': {k: {'q': x['q'], 'b': x['b'], 't': sorted(x['t']), 's': sorted(x['s']), 'raw': int(k in raw)} for k, x in K.items()}}, f, ensure_ascii=False)
        os.replace(tmp, path)
        summary.append({'seed': seed, 'runs': runs, 'raw_n': len(raw), 'geo': [country, language, city], 'queries': len(items), 'st': dict(st),
                        'keys': len(K), 'new': len(new), 'new_sw': sum(map(ok, new)), 'blocks': bl, 'forms': forms})
        del pr, raw, K, B
    export('dobor-probe-' + job['tag'], {'seeds': summary})
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
