"""
l2_run_en.py — запуск английской цепочки «пре-фильтр → L0 → L1.5 → L2» на готовых прогонах парсеров (командная строка).

Ничего не парсит и не трогает работающий сервис: читает файлы ключей прогонов (keywords.jsonl.gz), прогоняет
пре-фильтр, L0, L1.5 (модель векторов сервиса — только на чтение) и L2 и пишет итог в свою папку.

Запуск (из корня проекта):
  python -m parser.l2_run_en --seed "iphone repair" --run suffix=… --run prefix=… --geo mixed --out /папка/итога

  --run ПАРСЕР=ПРОГОН   как в parser.l0_run_en;
  --geo mixed|geobase|geonamescache|none  откуда брать места: mixed (по умолчанию) — названия мест для L0 из
                        geonamescache, страны мест для L1.5 из общей гео-базы проекта; остальное — как в parser.l0_run_en;
  --out ПАПКА           куда писать result.jsonl.gz (по строке на ключ) и summary.json (только числа);
  --codes               напечатать решение по каждому ключу одной буквой, в порядке сортировки ключей
                        (сами ключи не печатаются; расшифровать можно, только имея тот же список ключей).

Переменная EN_EXTRA_SITE — папка с библиотеками, которых нет в окружении интерпретатора (wordfreq): добавляется
в конец пути поиска, библиотеки самого окружения остаются главнее.

На экран выводятся только числа, отпечатки и буквы решений (ключи не печатаются).
"""
import argparse
import collections
import gzip
import hashlib
import json
import os
import resource
import sys
import time

_extra = os.environ.get('EN_EXTRA_SITE')
if _extra and _extra not in sys.path:
    sys.path.append(_extra)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from parser import l0_run_en as R0                                                      # noqa: E402
from parser.prefilter_input_en import breakage_info, load_records                       # noqa: E402
from parser.prefilter_run_en import RUNS_ENV, run_file                                   # noqa: E402

_l15 = R0._load('l1_5_filter_en', os.path.join('filters', 'l1_5_filter_en.py'))
_l2 = R0._load('l2_filter_en', os.path.join('filters', 'l2_filter_en.py'))

# L2_RUN_EN_BUILD = "l2_run_en_0.1"
# L2_RUN_EN_BUILD = "l2_run_en_0.2"   # буквы решений q (названо другое место) и i (нет слова вопроса сида)
# L2_RUN_EN_BUILD = "l2_run_en_0.3"   # буква решения u (нет уточнителя сида, l2_en_0.4)
# L2_RUN_EN_BUILD = "l2_run_en_0.4"   # буквы решений h (другое слово после предмета) и y (нет уточнителя сида, мусор) — l15_en_0.4
# L2_RUN_EN_BUILD = "l2_run_en_0.5"   # l15_en_0.6: уточнения сида из справки (--seed-quals), буква d (нет уточнения и близкого условия),
#                                     строки #Q (--cond-diag); исправлено: ключи с буквами h и y в файле итога писались спорными, а не мусором
# L2_RUN_EN_BUILD = "l2_run_en_0.6"   # l15_en_0.7 + l2_en_0.5: ключ без уточнения и без близкого условия режет L2 (буква d), если хвост не частый;
#                                     в строках #Q — седьмое поле: что решил L2 по такому ключу (kept_frequent, cut_places_only, cut_not_raised)
L2_RUN_EN_BUILD = "l2_run_en_0.7"   # l15_en_0.9: L1.5 получает журнал запросов парсера (какой наш запрос вернул какой ключ); строки #G —
#                                     данные парсинга по условиям, близким к уточнению (фраза — отпечатком)

# буква решения по ключу (для --codes)
# L15_CODE = {'-no_object': 'o', '-no_action': 'a', '-foreign_geo': 'g', '-no_model': 'm', '-other_place': 'q', '-other_head': 'h', '-no_qualifier': 'y'}   (до 0.5)
L15_CODE = {'-no_object': 'o', '-no_action': 'a', '-foreign_geo': 'g', '-no_model': 'm', '-other_place': 'q', '-other_head': 'h', '-no_qualifier': 'y',
            '-no_condition': 'd'}
TRASH_CODES = 'Xoagmqxhyd'          # буквы решений «мусор»: X — L0, остальные — L1.5
L2_GREY_CODE = (('сид найден', 'f'), ('нет места сида', 'p'), ('предмет сида', 'b'), ('нет действия сида', 'c'),
                ('нет отрицания сида', 'n'), ('нет слова вопроса сида', 'i'), ('нет уточнителя сида', 'u'), ('слово другого языка', 't'), ('буква без опоры', 't'), ('обрыв', 't'),
                ('слово вместо действия сида редкое', 'k'), ('PMI', 'r'))


def salt_of(keys) -> str:
    return hashlib.sha256(("l15|" + "\n".join(sorted(keys))).encode("utf-8")).hexdigest()


# def chain(seed: str, ev: dict, forms, quals, geo, sim=None):                              (до 0.5)
# def chain(seed: str, ev: dict, forms, quals, geo, sim=None, seed_quals=None):               (до 0.7)
def chain(seed: str, ev: dict, forms, quals, geo, sim=None, seed_quals=None, query_log=None):
    """Цепочка L0 → L1.5 → L2 по ключам после пре-фильтра. Возвращает (буква решения по ключу, сводка, записи)."""
    t1 = time.time()
    flt = R0.L0FilterEN(seed, forms=forms, geo=geo, qualifiers=quals)
    flt.prepare(list(ev), ev)
    res0 = {k: flt.classify(k) for k in ev}
    t2 = time.time()
    code = {k: ('V' if r['label'] == 'VALID' else ('X' if r['label'] == 'TRASH' else '?')) for k, r in res0.items()}
    result = {'keywords': [k for k in ev if res0[k]['label'] == 'VALID'],
              'keywords_grey': [k for k in ev if res0[k]['label'] == 'GREY'],
              'anchors': [f"[L0] {k}" for k in ev if res0[k]['label'] == 'TRASH']}
    n0 = {'VALID': len(result['keywords']), 'GREY': len(result['keywords_grey']), 'TRASH': len(result['anchors'])}

    # result = _l15.apply_l1_5_filter_en(result, seed, forms=forms, geo=geo, qualifiers=quals, l0=flt, sim=sim)   (до 0.5)
    # result = _l15.apply_l1_5_filter_en(result, seed, forms=forms, geo=geo, qualifiers=quals, l0=flt, sim=sim,
    #                                    seed_qualifiers=seed_quals)                             (до 0.7)
    result = _l15.apply_l1_5_filter_en(result, seed, forms=forms, geo=geo, qualifiers=quals, l0=flt, sim=sim,
                                       seed_qualifiers=seed_quals, query_log=query_log)
    t3 = time.time()
    st15 = dict(result.get('_l1_5_en_stats') or {})
    sig15 = collections.Counter()
    why15 = {}
    for t in result.get('_l1_5_trace', []):
        s = (t.get('signals') or ['?'])[0]
        sig15[s] += 1
        code[t['keyword']] = L15_CODE.get(s, 'x')
        why15[t['keyword']] = t.get('reason', '')
    cond = {}                                              # l15_en_0.6: ключ → (зона, худшая близость, уточнение)
    for d in result.get('_l1_5_diag', []):
        c = (d.get('diag') or {}).get('condition')
        if c:
            w = min(c, key=lambda x: x[1])
            cond[d['keyword']] = ((d.get('diag') or {}).get('condition_zone') or 'trash', w[1], w[0])
    close15 = collections.Counter((d.get('diag') or {}).get('action', '-') + '/' + (d.get('diag') or {}).get('object', '-')
                                  for d in result.get('_l1_5_diag', []) if d.get('label') != 'TRASH')

    result = _l2.apply_l2_filter_en(result, seed, forms=forms, geo=geo, qualifiers=quals, evidence=ev, l0=flt)
    t4 = time.time()
    why2 = collections.Counter()
    l2rec = {}
    for t in result.get('l2_trace', []):
        l2rec[t['keyword']] = t
        if t['label'] == 'VALID':
            code[t['keyword']] = 'U'
            why2['VALID: ' + ('PMI >=' if t['decision'].startswith('PMI') else t['decision'].split(':')[0].split(';')[0])] += 1
        elif t['label'] == 'TRASH':                        # l2_en_0.5: нет уточнения сида и близкого условия, хвост не частый
            code[t['keyword']] = 'd'
            why2['TRASH: нет уточнения сида, ' + t.get('condition', '?')] += 1
        else:
            c = next((c for p, c in L2_GREY_CODE if t['decision'].startswith(p)), '?')
            code[t['keyword']] = c
            why2['GREY: ' + ('PMI <' if t['decision'].startswith('PMI') else t['decision'].split(':')[0].split(' — ')[0])] += 1

    # final = {'VALID': len(result['keywords']), 'GREY': len(result['keywords_grey']),
    #          'TRASH': n0['TRASH'] + int(st15.get('trash') or 0)}                             (до 0.6: L2 в мусор не отправлял)
    final = {'VALID': len(result['keywords']), 'GREY': len(result['keywords_grey']),
             'TRASH': n0['TRASH'] + int(st15.get('trash') or 0) + int((result.get('l2_stats') or {}).get('l2_trash') or 0)}
    assert final['VALID'] + final['GREY'] + final['TRASH'] == len(ev), 'ключи потерялись между фильтрами'
    part = {'after_l0': n0, 'l15': {'stats': st15, 'trash_by_signal': dict(sig15), 'kept_by_anchor': dict(close15)},
            'l2': {'stats': result.get('l2_stats'), 'config': result.get('l2_config'), 'by_reason': dict(why2)},
            'final': final, 'seconds': {'l0': round(t2 - t1, 1), 'l15': round(t3 - t2, 1), 'l2': round(t4 - t3, 1)}}
    part['l15']['seed_qualifiers'] = st15.get('seed_qualifiers') or []
    part['l15']['condition'] = dict(collections.Counter(z for z, _, _ in cond.values()))
    part['l15']['condition_same'] = st15.get('condition_same')                 # l15_en_0.9
    part['l15']['condition_same_unconfirmed'] = st15.get('condition_same_unconfirmed')
    part['l15']['replacements_count'] = {q: len(v) for q, v in (result.get('seed_qualifier_replacements') or {}).items()}
    part['l15']['stats'].pop('condition_evidence', None)                       # фразы из ключей в сводку не идут — они в строках #G отпечатками
    # return code, part, {'res0': res0, 'why15': why15, 'l2rec': l2rec}                       (до 0.5)
    # return code, part, {'res0': res0, 'why15': why15, 'l2rec': l2rec, 'cond': cond}          (до 0.7)
    double = {k: m for k in ev if res0[k]['label'] != 'TRASH' for m in [flt.double_link(k)] if m}         # l0_en_0.7: двойные ключи — для L2.5
    return code, part, {'res0': res0, 'why15': why15, 'l2rec': l2rec, 'cond': cond, 'double': double,
                        'evidence': (result.get('_l1_5_en_stats') or {}).get('condition_evidence') or [],
                        'replacements': result.get('seed_qualifier_replacements') or {}}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description='Английская цепочка «пре-фильтр → L0 → L1.5 → L2» на готовых прогонах парсеров')
    ap.add_argument('--seed', required=True)
    ap.add_argument('--run', action='append', required=True, metavar='ПАРСЕР=ПРОГОН')
    ap.add_argument('--geo', default='mixed')
    ap.add_argument('--out', default=None)
    ap.add_argument('--codes', action='store_true')
    ap.add_argument('--seed-quals', default=None, help='файл {сид: [уточнения из справки о сиде]} — для правила l15_en_0.6')
    ap.add_argument('--cond-diag', action='store_true', help='напечатать по ключам без уточнения: отпечаток, зону и близость (#Q)')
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
    records, _info = load_records(a.seed, runs)
    toks, bmap = breakage_info(a.seed)
    F = R0.PreFilterEN(a.seed, toks, mode='v1', breakage_map=bmap)
    R = F.run(records)
    ev = R0.evidence_from_prefilter(R, a.seed)
    quals = R0.parser_qualifiers()
    t1 = time.time()

    geo, geo_info = R0.make_geo(a.geo, list(ev))
    seed_quals = None
    if a.seed_quals:
        table = json.load(open(a.seed_quals if os.path.isabs(a.seed_quals) else os.path.join(ROOT, a.seed_quals), encoding='utf-8'))
        seed_quals = (table.get('seeds') or table).get(a.seed) or None
    # code, part, rec = chain(a.seed, ev, F.FORMS, quals, geo)                                (до 0.5)
    # code, part, rec = chain(a.seed, ev, F.FORMS, quals, geo, seed_quals=seed_quals)          (до 0.7)
    qlog = (lambda: ((k, [q for q, _cp in x.get('queries') or []]) for k, x in records.items())) if seed_quals else None
    code, part, rec = chain(a.seed, ev, F.FORMS, quals, geo, seed_quals=seed_quals, query_log=qlog)
    res0, why15, l2rec, cond = rec['res0'], rec['why15'], rec['l2rec'], rec['cond']
    keys = sorted(ev)
    line = ''.join(code[k] for k in keys)
    summary = {
        'run_build': L2_RUN_EN_BUILD, 'builds': {'pre': R0.PREFILTER_EN_BUILD, 'l0': R0.L0_EN_BUILD, 'l15': _l15.L15_EN_BUILD, 'l2': _l2.L2_EN_BUILD},
        'seed': a.seed, 'runs': [r[0] for r in runs], 'python': sys.version.split()[0],
        'keys_after_prefilter': len(ev), 'geo': geo_info,
        'after_l0': part['after_l0'], 'l15': part['l15'], 'l2': part['l2'],
        'final': part['final'], 'salt16': salt_of(keys)[:16],
        'digest': hashlib.sha256(line.encode()).hexdigest()[:16],
        'seconds': dict(part['seconds'], prefilter=round(t1 - t0, 1)),
        'peak_memory_mb': round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024),
    }
    if a.out:
        os.makedirs(a.out, exist_ok=True)
        with gzip.open(os.path.join(a.out, 'result.jsonl.gz'), 'wt', encoding='utf-8', compresslevel=6) as f:
            for k in keys:
                c, r = code[k], res0[k]
                # label = 'VALID' if c in 'VU' else ('TRASH' if c in 'Xoagmqx' else 'GREY')    (до 0.5: h и y писались спорными)
                label = 'VALID' if c in 'VU' else ('TRASH' if c in TRASH_CODES else 'GREY')
                by = 'l0' if c in 'VX' or k not in l2rec and k not in why15 else ('l15' if k in why15 else 'l2')
                reason = why15.get(k) or (l2rec[k]['decision'] if k in l2rec else r['reason'])
                f.write(json.dumps({'keyword': k, 'label': label, 'by': by, 'code': c, 'reason': reason, 'l0': r['label'],
                                    'l0_reason': r['reason'], 'pmi': (l2rec.get(k) or {}).get('pmi'),
                                    'df': (l2rec.get(k) or {}).get('df'),
                                    'cond_zone': (cond.get(k) or (None,))[0], 'cond_sim': (cond.get(k) or (None, None))[1],
                                    'cond_l2': (l2rec.get(k) or {}).get('condition')},     # l2_run_en_0.6
                                   ensure_ascii=False) + '\n')
        with open(os.path.join(a.out, 'summary.json'), 'w', encoding='utf-8') as f:
            json.dump(summary, f, ensure_ascii=False, indent=1)
    print(json.dumps(summary, ensure_ascii=False, indent=None if a.codes else 1))
    if a.codes:
        slug = ''.join(ch if ch.isalnum() else '-' for ch in a.seed.lower())[:40]
        print(f"#K {slug} {len(keys)} {summary['salt16']}")
        for i in range(0, len(line), 240):
            print(f"#L {slug} {line[i:i + 240]}")
    if a.cond_diag:                                        # l15_en_0.6: отпечаток ключа, зона, близость — без текста ключа
        slug = ''.join(ch if ch.isalnum() else '-' for ch in a.seed.lower())[:40]
        for k in keys:
            if k in cond:
                h = hashlib.sha256(f"l15q|{a.seed}|{k}".encode('utf-8')).hexdigest()[:12]
                # print(f"#Q {slug} {h} {cond[k][0]} {cond[k][1]:.3f} {cond[k][2].replace(' ', '_')} {code[k]}")   (до 0.6)
                print(f"#Q {slug} {h} {cond[k][0]} {cond[k][1]:.3f} {cond[k][2].replace(' ', '_')} {code[k]} {(l2rec.get(k) or {}).get('condition') or '-'}")
        for e in rec['evidence']:                          # l15_en_0.9: данные парсинга по условию (фраза — отпечатком)
            hp = hashlib.sha256(f"l15g|{a.seed}|{e['qualifier']}|{e['phrase']}".encode('utf-8')).hexdigest()[:12]
            print(f"#G {slug} {e['qualifier'].replace(' ', '_')} {hp} share={e['share']} queries={e['queries']} drop={e['drop_queries']} "
                  f"raw_keys={e['raw_keys']} kw={e['kw']} kn={e['kn']} addition={int(e['addition'])} confirmed={int(e['confirmed'])}")
        for q, v in rec['replacements'].items():
            print(f"#N {slug} {q.replace(' ', '_')} " + ' '.join(hashlib.sha256(f'l15n|{a.seed}|{q}|{x}'.encode('utf-8')).hexdigest()[:12] for x in v))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
