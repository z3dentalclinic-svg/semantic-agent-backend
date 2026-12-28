"""
Symbols Probe EN v0.1 — ОТДЕЛЬНЫЙ короткий замер (Andrew 28.12.2026, 02:59): что приходит на спецсимволы.
Пять сидов. Каждый символ ставится в разные места запроса, с буквой и без:
  end / trail / glue        «сид Y», «сид Y␣», «сидY» — курсор в конце
  pre1 / pre_end / preglue  «Y сид» (курсор сразу за символом и в конце), «Yсид»
  gapN                      символ между словами сида, курсор сразу за символом
  trg                       «сид␣␣Y буква», курсор на символе — так строит карта суффикса (12 символов из 31)
  sl / slglue / ls          «сид Y буква», «сид Yбуква», «буква Y сид»
  sdglue                    «сид Yцифра»
  amp_co / amp_star / and_co  «буква & co сид», «буква & * сид», «буква and co сид» — все 26 букв
  b_*                       те же запросы без символа: сегодняшний ответ Google для сравнения
Сравнение — с сырьём всех прогонов сида (страна и город берутся из прогона суффикса). Агент chrome.
Карты, парсеры, фильтры и сервис не меняются. Платных запросов нет. На экран — только числа.
"""
import argparse
import asyncio
import collections
import glob
import gzip
import json
import os
import re
import time

from parser.deep_prefix_en import ROOT, RUNS_ENV, MapGen, busy, norm, rows_of
from parser.missed_parser_en import MissedParserEN
from parser.planner_deep_en import export
from parser.suggest_modes_en import q_

ABC = 'abcdefghijklmnopqrstuvwxyz'
ASCII = list('!"#$%&\'()+,-./:;<=>?@[\\]^_`{|}~')                    # 31: все знаки клавиатуры, кроме звёздочки
EXTRA = list('£€¢¥₹§©®™°•·…–—‘’“”«»×÷±½№¿¡†¶µ′″→←≈≠≤≥∞√✓★♥')        # 43: знаки, которых на клавиатуре нет
SYMS = ASCII + EXTRA


def slug_of(seed):
    return re.sub(r"[^a-z0-9]+", "-", seed.lower()).strip("-")[:40].strip("-")


def raw_of(seed):
    """Сырьё всех прогонов сида → (ключи, сколько прогонов по парсерам, страна/язык/город прогона суффикса)."""
    raw, runs, geo = set(), collections.Counter(), None
    pat = re.compile(r'\d{8}-\d{6}-' + re.escape(slug_of(seed)))
    for p, env in sorted(RUNS_ENV.items()):
        for f in sorted(glob.glob(os.path.join(os.environ.get(env, ''), '*', 'keywords.jsonl.gz'))):
            d = os.path.dirname(f)
            if not pat.fullmatch(os.path.basename(d)):
                continue
            try:
                meta = json.load(open(os.path.join(d, 'meta.json'), encoding='utf-8'))
            except Exception:                                 # noqa: BLE001
                meta = {}
            if norm(meta.get('seed') or seed) != norm(seed):
                continue
            runs[p] += 1
            if p == 'suffix':
                pr = meta.get('params') or {}
                geo = (pr.get('country'), pr.get('language'), pr.get('city'))
            with gzip.open(f, 'rt', encoding='utf-8') as h:
                for line in h:
                    m = re.match(r'\{"keyword": ("(?:[^"\\]|\\.)*")', line)
                    raw.add(norm(json.loads(m[1]) if m else json.loads(line)['keyword']))
    return raw, dict(runs), geo


def plan(seed, letters, digits):
    """→ {(запрос, cp): [(форма, номер символа или -1, буква/цифра)]}: одинаковые запросы идут один раз."""
    s, w, out = seed.lower(), seed.lower().split(), collections.OrderedDict()

    def add(form, yi, c, q, cp):
        out.setdefault((q, cp), []).append((form, yi, c))

    add('b_end', -1, '', s, len(s)); add('b_trail', -1, '', s + ' ', len(s) + 1); add('b_pre', -1, '', s, 0)
    for i in range(1, len(w)):
        add(f'b_gap{i}', -1, '', s, len(' '.join(w[:i])) + 1)
    for c in ABC:
        add('b_sl', -1, c, f"{s} {c}", len(s) + 2); add('b_ls', -1, c, f"{c} {s}", 1)
        add('amp_co', -1, c, f"{c} & co {s}", 1); add('amp_star', -1, c, f"{c} & * {s}", 1); add('and_co', -1, c, f"{c} and co {s}", 1)
    for c in '0123456789':
        add('b_sd', -1, c, f"{s} {c}", len(s) + 2)
    for yi, y in enumerate(SYMS):
        add('end', yi, '', f"{s} {y}", len(s) + 1 + len(y)); add('trail', yi, '', f"{s} {y} ", len(s) + 2 + len(y)); add('glue', yi, '', f"{s}{y}", len(s) + len(y))
        add('pre1', yi, '', f"{y} {s}", len(y)); add('pre_end', yi, '', f"{y} {s}", len(y) + 1 + len(s)); add('preglue', yi, '', f"{y}{s}", len(y))
        for i in range(1, len(w)):
            left = ' '.join(w[:i])
            add(f'gap{i}', yi, '', f"{left} {y} {' '.join(w[i:])}", len(left) + 1 + len(y))
        for c in letters:
            add('trg', yi, c, f"{s}  {y} {c}", len(s) + 1 + len(y)); add('sl', yi, c, f"{s} {y} {c}", len(s) + 3 + len(y))
            add('slglue', yi, c, f"{s} {y}{c}", len(s) + 2 + len(y)); add('ls', yi, c, f"{c} {y} {s}", 1)
        for c in digits:
            add('sdglue', yi, c, f"{s} {y}{c}", len(s) + 2 + len(y))
    return out


async def send(seed, qs, country, language, city, tempo):
    p = MissedParserEN(); p.generator = MapGen(seed, qs)
    return await p.parse(seed, country=country, language=language, city=city, include_experiments=False, include_human=False, include_mobile=False,
                         include_extra_agents=False, **tempo)


def has_seed(seed):
    toks = [re.escape(t.replace("'", '')) for t in seed.lower().split()]
    pats = [re.compile(r'(?<![a-z0-9])%s(?![a-z0-9])' % t) for t in toks]
    return lambda k: all(p.search(k.replace("'", '').replace('’', '')) for p in pats)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'symbols_probe_en_job.json'), encoding='utf-8'))
    if busy():
        print('идёт прогон EN-парсеров — останов'); return 1
    from parser.missed_endpoint_en import _proven_tempo
    tempo, t0, out = _proven_tempo(), time.time(), []
    print(f"символов {len(SYMS)}: клавиатурных {len(ASCII)}, прочих {len(EXTRA)}; букв в пробе {len(job['letters'])}, цифр {len(job['digits'])}", flush=True)
    for si, seed in enumerate(job['seeds']):
        raw, runs, geo = raw_of(seed)
        country, language, city = (geo or (None, None, None))
        country, language = country or job['country'], language or 'en'
        pl = plan(seed, job['letters'], job['digits'])
        items = list(pl.items())[:job.get('limit')]
        qs = [q_(q, str(n), 'sp', cp) for n, ((q, cp), _ids) in enumerate(items)]
        pr = asyncio.run(send(seed, qs, country, language, city, tempo))
        stop = ((pr.health or {}).get('sequential') or {}).get('aborted')
        keys, rows, st, ok = {}, [], collections.Counter(), has_seed(seed)
        forms = collections.defaultdict(lambda: [0, 0, set()])            # форма → [запросов, непустых, ключи]
        for r in rows_of(pr):
            if r['form'] != 'sp':
                continue
            st[r['st']] += 1
            ids = items[int(r['typed'])][1]
            res = [keys.setdefault(k, len(keys)) for k in map(norm, r['res'])]
            rows.append([int(r['typed']), r['st'], res])
            for form, _yi, _c in ids:
                f = forms[form]; f[0] += 1; f[1] += bool(res); f[2] |= set(map(norm, r['res']))
        klist = sorted(keys, key=keys.get)
        new = {k for k in klist if k not in raw}
        print(f"сид {si + 1} ({len(seed.split())} слов): прогонов в сырье {runs}, ключей в сырье {len(raw)}, страна {country}, город {'есть' if city else 'нет'}; "
              f"запросов {len(items)}, {dict(st)}, ключей {len(klist)}, нет в сырье {len(new)}, из них со словами сида {sum(map(ok, new))}; "
              f"остановка {stop}; {time.time() - t0:.0f} с", flush=True)
        for form in sorted(forms):
            n, ne, ks = forms[form]
            print(f"   {form:9} запросов {n:5}, непустых {ne:5}, ключей {len(ks):5}, нет в сырье {len(ks - raw):5}, из них со словами сида {sum(map(ok, ks - raw)):5}", flush=True)
        out.append({'seed': seed, 'runs': runs, 'raw_n': len(raw), 'geo': [country, language, city], 'stop': stop,
                    'plan': [[q, cp, ids] for (q, cp), ids in items], 'rows': rows, 'keys': klist,
                    'inraw': ''.join('1' if k in raw else '0' for k in klist), 'seedw': ''.join('1' if ok(k) else '0' for k in klist)})
        del pr, raw
        if stop:
            break
    export('symbols-probe-' + job['tag'], {'syms': SYMS, 'seeds': out})
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
