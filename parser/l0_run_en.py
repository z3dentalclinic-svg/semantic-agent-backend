"""
l0_run_en.py — запуск английской цепочки «пре-фильтр → L0» на готовых прогонах парсеров (командная строка).

Ничего не парсит и не трогает работающий сервис: читает файлы ключей прогонов (keywords.jsonl.gz),
прогоняет пре-фильтр (filters/pre_filter_en.py), затем L0 (filters/l0_filter_en.py) и пишет итог в свою папку.

Запуск (из корня проекта):
  python -m parser.l0_run_en --seed "iphone repair" \\
      --run suffix=20261206-002709-iphone-repair --run prefix=20261206-223405-iphone-repair \\
      --run infix=20261208-220403-iphone-repair --run missed=20261209-073307-iphone-repair --out /папка/итога

  --run ПАРСЕР=ПРОГОН   как в parser.prefilter_run_en;
  --geo auto|geobase|geonamescache|none
                        откуда брать названия мест: auto — общая гео-база проекта, если она есть на машине
                        (geo/geobase.py), иначе справочник geonamescache; none — без мест;
  --out ПАПКА           куда писать result.jsonl.gz (по строке на ключ) и summary.json (только числа).

На экран выводятся только числа (ключи не печатаются).
"""
import argparse
import collections
import gzip
import hashlib
import importlib.util
import json
import os
import re
import resource
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)


def _load(name: str, relpath: str):
    """Модуль по пути к файлу (пакет filters при импорте тянет русские фильтры и их библиотеки)."""
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, os.path.join(ROOT, relpath))
    m = importlib.util.module_from_spec(spec)
    sys.modules[name] = m
    spec.loader.exec_module(m)
    return m


_pf = _load('pre_filter_en', os.path.join('filters', 'pre_filter_en.py'))
_l0 = _load('l0_filter_en', os.path.join('filters', 'l0_filter_en.py'))
PreFilterEN, PREFILTER_EN_BUILD = _pf.PreFilterEN, _pf.PREFILTER_EN_BUILD
L0FilterEN, GeoNames, L0_EN_BUILD, lone_letter_share = _l0.L0FilterEN, _l0.GeoNames, _l0.L0_EN_BUILD, _l0.lone_letter_share

from parser.prefilter_input_en import breakage_info, load_records, INPUT_EN_BUILD   # noqa: E402
from parser.prefilter_run_en import RUNS_ENV, run_file                               # noqa: E402

# L0_RUN_EN_BUILD = "l0_run_en_0.2"
# L0_RUN_EN_BUILD = "l0_run_en_0.3"   # 20.12.2026: режим мест mixed (места — geonamescache, страны — общая гео-база)
L0_RUN_EN_BUILD = "l0_run_en_0.4"   # 20.12.2026: сведения о местах и районах для правила «другое место» (geo.places, geo.district_of)
_GAPS = ('uk', 'usa', 'uae', 'england', 'scotland', 'wales', 'northern ireland')   # чего нет в geonamescache


def _norm_name(s: str) -> str:
    import unicodedata
    s = unicodedata.normalize('NFKD', s).encode('ascii', 'ignore').decode().lower()
    return ' '.join(re.sub(r"[^a-z0-9' ]", ' ', s).split())


def geo_from_geonamescache(min_pop: int = 1000):
    """Справочник мест из пакета geonamescache (он уже стоит в окружении сервиса): города от min_pop жителей,
    страны, штаты США. Беднее общей гео-базы: нет графств, районов и части мелких городов."""
    import geonamescache
    gc = geonamescache.GeonamesCache(min_city_population=min_pop)
    names = {}

    def add(n, pop):
        n = _norm_name(n)
        if n and (len(n) >= 3 or pop >= 3000000) and names.get(n, -1) < pop:
            names[n] = pop
    for c in gc.get_cities().values():
        add(c['name'], int(c.get('population') or 0))
    for c in gc.get_countries().values():
        add(c['name'], max(int(c.get('population') or 0), 3000000))
    for s in gc.get_us_states().values():
        add(s['name'], 3000000)
    for n in _GAPS:
        add(n, 3000000)
    codes = ({c['iso'].lower() for c in gc.get_countries().values()} | {c['iso3'].lower() for c in gc.get_countries().values()}
             | {s['code'].lower() for s in gc.get_us_states().values()})
    return GeoNames(names, codes), {'source': 'geonamescache', 'names': len(names), 'codes': len(codes)}


def places_from_geobase(gb, cand):
    """Сведения о местах для правила «другое место» английского L1.5 (версия 0.2). Только чтение базы.

    places: {название: [(страна, жители, широта, долгота, вид, регион)]}, по убыванию жителей. Вид записи:
      P — населённый пункт (не район) от 1000 жителей под основным или английским названием;
      C — страна, под любым названием и кодом (uk, usa);
      R — регион первого уровня под основным или английским названием;
      w — любая другая запись от 1000 жителей (район, «прочее название», округ): идёт в счёт только как
          «место с таким названием есть рядом».
    district_of: {название: {город, районом которого оно записано в таблице районов}}.
    """
    places, district_of = {}, {}
    ks = sorted(cand)
    con = gb.connect()
    try:
        for i in range(0, len(ks), 700):
            chunk = ks[i:i + 700]
            ph = ','.join('?' * len(chunk))
            for key, lang, flags, fclass, fcode, cc, pop, lat, lon, a1 in con.execute(
                    f"SELECT n.key, n.lang, n.flags, p.fclass, p.fcode, p.cc, p.pop, p.lat, p.lon, p.a1 "
                    f"FROM name n JOIN place p ON p.gid = n.gid WHERE n.key IN ({ph})", chunk):
                if not cc or lat is None or lon is None:
                    continue
                pop, fcode = int(pop or 0), (fcode or '')
                named = bool((flags or 0) & 48) or lang == 'en'
                if fclass == 'A' and fcode.startswith('PCL'):
                    kind = 'C'
                elif fclass == 'A' and fcode == 'ADM1' and named:
                    kind = 'R'
                elif fclass == 'P' and fcode != 'PPLX' and pop >= 1000 and named:
                    kind = 'P'
                elif pop >= 1000:
                    kind = 'w'
                else:
                    continue
                places.setdefault(key, set()).add((cc.lower(), pop, round(float(lat), 4), round(float(lon), 4), kind, a1 or ''))
            try:
                for key, city_key in con.execute(f"SELECT key, city_key FROM district WHERE key IN ({ph})", chunk):
                    if city_key:
                        district_of.setdefault(key, set()).add(str(city_key).lower())
            except Exception:  # noqa: BLE001 — в старой базе таблицы районов может не быть
                pass
    finally:
        con.close()
    return {k: sorted(v, key=lambda r: -r[1]) for k, v in places.items()}, district_of


def geo_from_geobase(keys):
    """Места из общей гео-базы проекта (geo/geobase.py): спрашиваем только сочетания слов, которые есть в ключах."""
    gb = _load('geobase', os.path.join('geo', 'geobase.py'))
    cand = set()
    for k in keys:
        P = [re.sub(r"['’]s$|['’]$", '', _pf.plain(t)) for t in k.split()]
        for i in range(len(P)):
            for L in range(1, 5):
                if i + L <= len(P):
                    cand.add(' '.join(P[i:i + L]))
    found = gb.lookup(cand)
    names = {}
    # Страны места для L1.5 EN (правило «место в другой стране»): {название: {страна: население крупнейшего места}}.
    # Берём как в русской версии (geo/geobase.py, city_index): населённые пункты от 1000 жителей, без районов (PPLX),
    # плюс страны и регионы первого уровня. Из geonamescache страны не берём — по нему резать нельзя.
    # l0_run_en_0.2 (до 20.12.2026): в счёт шла любая запись базы с этим названием —
    # countries = {}
    # for key, recs in found.items():
    #     for r in recs:
    #         if not r['cc']:
    #             continue
    #         is_area = r['fclass'] == 'A' and r['fcode'] in ('PCLI', 'PCLD', 'PCLS', 'PCLF', 'TERR', 'ADM1')
    #         if not is_area and not (r['fclass'] == 'P' and r['fcode'] != 'PPLX' and r['pop'] >= 1000):
    #             continue
    #         c = countries.setdefault(key, {})
    #         c[r['cc']] = max(c.get(r['cc'], 0), max(r['pop'], 3000000) if is_area else r['pop'])
    # l0_run_en_0.3 (замер на сервере 20.12.2026). База хранит и «прочие названия» места без языка: по ним
    # whitehall оказывался Атлантой (510 тыс.), ennis — городом США на 143 тыс., kyle — Килем. Теперь:
    #   • население места идёт в счёт, только если это его основное название или английское (munich, rome);
    #     страна и регион первого уровня — по любому названию и коду (uk, usa, ie);
    #   • сам факт «такое название есть в этой стране» (население 0) пишется по любой записи с населением
    #     от 1000 и по любой административной единице: L1.5 режет место, только если в стране сида такого
    #     названия нет вообще (camden и lynn есть в Британии — не режутся).
    countries = {}
    for key, recs in found.items():
        for r in recs:
            if not r['cc']:
                continue
            is_area = r['fclass'] == 'A' and r['fcode'] in ('PCLI', 'PCLD', 'PCLS', 'PCLF', 'TERR', 'ADM1')
            is_adm = r['fclass'] == 'A' and (r['fcode'] or '').startswith(('ADM', 'PCL'))
            named = bool((r['flags'] or 0) & 48) or r['lang'] == 'en'
            if not (is_area or is_adm or r['pop'] >= 1000):
                continue
            c = countries.setdefault(key, {})
            c.setdefault(r['cc'], 0)
            if is_area:
                c[r['cc']] = max(c[r['cc']], max(r['pop'], 3000000))
            elif r['fclass'] == 'P' and r['fcode'] != 'PPLX' and r['pop'] >= 1000 and named:
                c[r['cc']] = max(c[r['cc']], r['pop'])
    for key, recs in found.items():
        pop = max((r['pop'] for r in recs if r['fclass'] in ('P', 'A')), default=None)
        if pop is None:
            continue
        if any(r['fclass'] == 'A' and r['fcode'] in ('PCLI', 'PCLD', 'PCLS', 'PCLF', 'TERR', 'ADM1') for r in recs):
            pop = max(pop, 3000000)                        # страна или регион первого уровня — как крупное место
        names[key] = max(names.get(key, -1), pop)
    codes = set()
    con = gb.connect()
    try:
        for cc, iso3 in con.execute("SELECT cc, iso3 FROM country"):
            codes |= {(cc or '').lower(), (iso3 or '').lower()}
        for (code,) in con.execute("SELECT code FROM admin1 WHERE code LIKE 'US.%'"):
            codes.add(code.split('.')[1].lower())
    finally:
        con.close()
    codes.discard('')
    geo = GeoNames(names, codes)
    geo.countries = countries
    geo.places, geo.district_of = places_from_geobase(gb, cand)   # l0_run_en_0.4: для правила «другое место» (L1.5 0.2)
    return geo, {'source': 'geobase', 'names': len(names), 'codes': len(codes), 'asked': len(cand), 'countries': len(countries),
                 'places': len(geo.places), 'districts': len(geo.district_of),
                                     'meta': {k: v for k, v in gb.meta().items() if k in ('build', 'built', 'version')}}


def geo_mixed(keys):
    """Места для L0 — из geonamescache (на нём L0 выверен по разметке Andrew), страны мест для L1.5 — из общей
    гео-базы проекта. Замер 20.12.2026 на сервере: если и названия для L0 брать из общей базы, L0 принимает за места
    слова других языков (biaya, berapa, innenstadt — так называются мелкие посёлки) и инициалы фирм (lt, pj, va —
    коды стран и регионов), а L1.5 режет такие ключи как «место в другой стране»."""
    geo, info = geo_from_geonamescache()
    gb_geo, gb_info = geo_from_geobase(keys)
    geo.countries = gb_geo.countries
    geo.places, geo.district_of = gb_geo.places, gb_geo.district_of
    return geo, {'source': 'mixed', 'names': info['names'], 'codes': info['codes'], 'countries': gb_info.get('countries'),
                 'places': gb_info.get('places'), 'districts': gb_info.get('districts'),
                 'asked': gb_info.get('asked'), 'meta': gb_info.get('meta')}


def make_geo(mode: str, keys):
    if mode == 'none':
        return None, {'source': 'none'}
    if mode == 'mixed':                                    # места — geonamescache, страны мест — общая гео-база
        gb = _load('geobase', os.path.join('geo', 'geobase.py'))
        if not gb.enabled():
            raise SystemExit('общая гео-база на этой машине недоступна (GEOBASE_PATH)')
        return geo_mixed(keys)
    if mode in ('auto', 'geobase'):
        try:
            gb = _load('geobase', os.path.join('geo', 'geobase.py'))
            if gb.enabled():
                return geo_from_geobase(keys)
            if mode == 'geobase':
                raise SystemExit('общая гео-база на этой машине недоступна (GEOBASE_PATH)')
        except SystemExit:
            raise
        except Exception as e:                             # noqa: BLE001
            if mode == 'geobase':
                raise SystemExit(f'общая гео-база: {e}')
    return geo_from_geonamescache()


def parser_qualifiers() -> set:
    """Слова-уточнители сида (price, cost, reviews …) — из меток парсера: блок «D» (метки fin_*) карты суффикса.
    Своего списка у фильтра нет: что парсер считает словом намерения, то L0 считает необязательным в сиде."""
    gen = _load('suffix_generator_en', os.path.join('parser', 'suffix_generator_en.py'))
    out = set()
    for item in gen.SUFFIXES_EN.get('D', []):
        if str(item.get('label', '')).startswith('fin_'):
            w = str(item.get('val', '')).replace('*', '').strip().lower()
            if w and ' ' not in w:
                out.add(w)
    return out


def evidence_from_prefilter(R: dict, seed: str) -> dict:
    """Что L0 берёт у пре-фильтра по каждому ключу, оставшемуся в работе (живому или спорному)."""
    sw = seed.lower().split()
    ev = {}
    for k, x in R.items():
        if x['action'] or x['band'] == 'синтетика':
            continue
        # band, f, mech — только для справки в итоговом файле: решение L0 (с версии 0.2) их не использует
        e = {'band': x['band'], 'f': x.get('f'), 'mech': x.get('mech'), 'parsers': len(x['parsers']),
             'sources': len(x['queries']), 'note': x.get('note') or ''}
        if any(len(t) == 1 and t.isalpha() for t in k.split()):
            e['lone'] = round(lone_letter_share(x['queries'], sw), 4)
        ev[k] = e
    return ev


def digest(res: dict) -> str:
    h = hashlib.sha256()
    for k in sorted(res):
        r = res[k]
        h.update(f"{k}\t{r['label']}\t{','.join(r['signals'])}\n".encode('utf-8'))
    return h.hexdigest()


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description='Английская цепочка «пре-фильтр → L0» на готовых прогонах парсеров')
    ap.add_argument('--seed', required=True)
    ap.add_argument('--run', action='append', required=True, metavar='ПАРСЕР=ПРОГОН')
    ap.add_argument('--geo', default='auto', help='auto | geobase | geonamescache | none; можно несколько через запятую')
    ap.add_argument('--out', default=None)
    a = ap.parse_args(argv)

    t0 = time.time()
    runs = []
    for r in a.run:
        parser, _, value = r.partition('=')
        if parser not in RUNS_ENV or not value:
            raise SystemExit(f'--run {r}: нужен вид ПАРСЕР=ПРОГОН, парсер — suffix / prefix / infix / missed')
        path = run_file(parser, value)
        name = value if not os.path.isfile(value) else os.path.basename(value).replace('.keywords.jsonl.gz', '')
        runs.append((f'{parser}:{name}', parser, path))

    records, info = load_records(a.seed, runs)
    toks, bmap = breakage_info(a.seed)
    F = PreFilterEN(a.seed, toks, mode='v1', breakage_map=bmap)
    R = F.run(records)
    ev = evidence_from_prefilter(R, a.seed)
    t1 = time.time()
    quals = parser_qualifiers()
    modes = [m.strip() for m in a.geo.split(',') if m.strip()]
    for m in modes:
        if m not in ('auto', 'geobase', 'geonamescache', 'mixed', 'none'):
            raise SystemExit(f'--geo {m}: нужно auto, geobase, geonamescache, mixed или none')
    summary = {
        'build': L0_EN_BUILD, 'prefilter_build': PREFILTER_EN_BUILD, 'input_build': INPUT_EN_BUILD, 'run_build': L0_RUN_EN_BUILD,
        'seed': a.seed, 'runs': [r[0] for r in runs], 'python': sys.version.split()[0],
        'keys_parsed': len(R), 'keys_after_prefilter': len(ev),
        'prefilter_bands': dict(collections.Counter(e['band'] for e in ev.values())),
        'qualifiers_from_parser': sorted(quals),
        'seconds_prefilter': round(t1 - t0, 1), 'by_geo': {},
    }
    for m in modes:                                        # несколько источников мест за один проход по прогонам
        t2 = time.time()
        geo, geo_info = make_geo(m, list(ev))
        flt = L0FilterEN(a.seed, forms=F.FORMS, geo=geo, qualifiers=quals)
        flt.prepare(list(ev), ev)
        res = {k: flt.classify(k) for k in ev}
        lab = collections.Counter(r['label'] for r in res.values())
        sig = collections.Counter(s for r in res.values() for s in r['signals'] if s.startswith('-'))
        nf = sum(1 for r in res.values() if r['label'] == 'GREY' and r['tail'] is None)
        summary['seed_core'], summary['seed_roles'] = flt.CORE, flt.role
        summary['by_geo'][m] = {'geo': geo_info, 'labels': dict(lab), 'grey_seed_not_found': nf,
                                'geo_keys': sum(1 for r in res.values() if 'geo' in r['signals']),
                                'negative_signals': dict(sig), 'digest': digest(res), 'seconds_l0': round(time.time() - t2, 1)}
        if a.out:
            out = a.out if len(modes) == 1 else f"{a.out}-{m}"
            os.makedirs(out, exist_ok=True)
            with gzip.open(os.path.join(out, 'result.jsonl.gz'), 'wt', encoding='utf-8', compresslevel=6) as f:
                for k in sorted(res):
                    r, e = res[k], ev[k]
                    f.write(json.dumps({'keyword': k, 'label': r['label'], 'reason': r['reason'], 'signals': r['signals'],
                                        'tail': r['tail'], 'band': e['band'], 'mech': e['mech'], 'f': e['f'],
                                        'parsers': e['parsers'], 'note': e['note']}, ensure_ascii=False) + '\n')
            with open(os.path.join(out, 'summary.json'), 'w', encoding='utf-8') as f:
                json.dump(summary, f, ensure_ascii=False, indent=1)
    summary['peak_memory_mb'] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024)
    print(json.dumps(summary, ensure_ascii=False, indent=1))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
