"""
Chain Dobor EN v0.1 — ОТДЕЛЬНЫЙ ночной прогон (Andrew 28.12.2026, 03:20): сырьё карты добора через английскую цепочку фильтров.
Цепочка (parser/chain_run_en.py) и её фильтры НЕ меняются: этот файл запускает её в режиме «дополнительные ключи» (как ключи
планировщика, "extra": "planner") и на время запуска подменяет три её функции:
  prefiltered     первая чистка считается по сырью парсеров ВМЕСТЕ с сырьём добора (добор — ещё один прогон парсера упущенных ключей);
                  итог хранится в отдельном файле chain-cache/dobor-pre-…, запас цепочки не трогается
  planner_extra   дополнительные ключи — ключи добора, которых нет в сырье сида даже в другом написании и которые пережили первую чистку
  seal            выгрузка самой цепочки отключена; итог по ключам уходит ключом опытов ops/export_pub_deep_prefix.pem
К платным слоям (L2.5, L3) идут только новые ключи добора; ответы по ключам парсеров лежат готовыми. Потолок расхода — в задании.
Задание — ops/chain_dobor_en_job.json. На экран — только числа; ключи — зашифрованной выгрузкой.
"""
import argparse
import array
import collections
import gzip
import inspect
import json
import os
import pickle
import sys
import traceback

import parser.planner_deep_en as _pd                         # export() с ключом опытов; привязка seal — до подмены
import parser.export_en as E
import parser.chain_run_en as C

CHAIN_DOBOR_EN_BUILD = "chain_dobor_en_0.1"
STATE = {}


class NoNew(Exception):
    pass


def prefiltered_dobor(seed, runs, cache_dir, force=False):
    """Копия prefiltered() цепочки с одним отличием: к записям прогонов добавлены записи добора."""
    R0 = C.R0
    slug = C.slug_of(seed)
    src = os.path.join(os.path.dirname(cache_dir), 'dobor', slug + '.json.gz')
    sizes = [(name, parser, os.path.getsize(path)) for name, parser, path in runs] + [('missed:dobor', 'missed', os.path.getsize(src))]
    sig = C.sha(seed, json.dumps(sizes), C.file_sha(*C.PRE_FILES), inspect.getsource(R0.lone_letter_share), inspect.getsource(R0.evidence_from_prefilter),
                CHAIN_DOBOR_EN_BUILD)[:16]
    path = os.path.join(cache_dir, f"dobor-pre-{slug}-{sig}.pkl.gz")
    if os.path.isfile(path) and not force:
        with gzip.open(path, 'rb') as f:
            d = pickle.load(f)
        d['from_cache'] = True
        STATE[slug] = d
        return d
    records, _info = C.load_records(seed, runs)
    n_old = len(records)
    oldc = {C.canon(k) for k in records}
    with gzip.open(src, 'rt', encoding='utf-8') as f:
        D = json.load(f)['keys']
    new, seen, n_same, n_spell = {}, set(), 0, 0
    for k0, x in D.items():
        k = ' '.join(k0.lower().split())
        r = records.get(k)
        if r is None:
            c = C.canon(k)
            if c and c not in oldc and c not in seen:        # нет в сырье сида даже в другом написании
                seen.add(c)
                new[k] = [tuple(b) for b in x['b']]
            else:
                n_spell += 1
            r = records[k] = {'runs': set(), 'parsers': set(), 'types': set(), 'subtypes': set(), 'queries': []}
        else:
            n_same += 1
        r['runs'].add('missed:dobor')
        r['parsers'].add('missed')
        r['types'].update(x['t'])
        r['subtypes'].update(x['s'])
        have = set(r['queries'])
        for q, cp in x['q']:
            if (q, cp) not in have:
                have.add((q, cp))
                r['queries'].append((q, cp))
    del D, oldc
    toks, bmap = C.breakage_info(seed)
    F = R0.PreFilterEN(seed, toks, mode='v1', breakage_map=bmap)
    R = F.run(records)
    glue = {k: x for k, x in R.items() if x['action'] in R0._pf.GLUE_ACTIONS and x.get('glue_band') != 'синтетика'}
    ev = R0.evidence_from_prefilter(R, seed)
    glue_ev = R0.evidence_from_prefilter({k: dict(x, action='', band=x['glue_band']) for k, x in glue.items()}, seed)
    for part in (ev, glue_ev):
        for k in part:
            part[k]['types'], part[k]['subtypes'] = sorted(R[k]['types']), sorted(R[k]['subtypes'])
    qid, order, qlog = {}, [], {}
    for k, x in records.items():
        a = array.array('I')
        for q, _cp in x.get('queries') or []:
            i = qid.get(q)
            if i is None:
                i = qid[q] = len(order)
                order.append(q)
            a.append(i)
        qlog[k] = a
    fate = {}
    for k in new:                                            # что первая чистка сделала с новым ключом
        x = R.get(k) or {}
        fate[k] = 'дальше' if k in ev else 'отложено' if k in glue else (x.get('action') or x.get('band') or '?') + ':' + str(x.get('rule') or '')
    d = {'build': R0.PREFILTER_EN_BUILD, 'ev': ev, 'forms': {k: set(v) for k, v in F.FORMS.items()}, 'records': len(records),
         'glue': {k: {'why': x['action'], 'rule': x['rule'], 'band': x['glue_band'], 'f': x.get('f'), 'types': sorted(x['types']), 'subtypes': sorted(x['subtypes'])} for k, x in glue.items()},
         'glue_ev': glue_ev, 'qlog': (order, qlog), 'rules': dict(F.stats.get('rules') or {}), 'cut': [],
         'dobor_new': new, 'dobor_fate': fate, 'dobor_n': [n_old, n_same, n_spell, len(new)]}
    os.makedirs(cache_dir, exist_ok=True)
    tmp = path + '.tmp'
    with gzip.open(tmp, 'wb', compresslevel=4) as f:
        pickle.dump(d, f, protocol=4)
    os.replace(tmp, path)
    d['from_cache'] = False
    STATE[slug] = d
    return d


def dobor_extra(seed, slug, base, ev):
    d = STATE[slug]
    n_old, n_same, n_spell, n_new = d['dobor_n']
    fates = collections.Counter(v.split(':')[0] for v in d['dobor_fate'].values())
    print(f"добор: ключей в сырье парсеров {n_old}; ключей добора уже в сырье {n_same}, в другом написании {n_spell}, новых {n_new}; "
          f"первая чистка новых: {dict(fates)}", flush=True)
    extra = {k: ev[k] for k in d['dobor_new'] if k in ev}
    if not extra:
        raise NoNew()
    return extra


def after(seed, job, base):
    """Итог по блокам добора: что стало с новыми ключами. Числа — на экран, ключи — зашифрованной выгрузкой."""
    slug = C.slug_of(seed)
    d = STATE[slug]
    new, fate = d['dobor_new'], d['dobor_fate']
    rows = {}
    p = os.path.join(base, f"{job.get('tag') or 'planner'}-{slug}", 'result.jsonl.gz')
    if any(v == 'дальше' for v in fate.values()) and os.path.isfile(p):
        with gzip.open(p, 'rt', encoding='utf-8') as f:
            for line in f:
                o = json.loads(line)
                rows[o['keyword']] = o
    lab = {'VALID': 'годный', 'GREY': 'спорный', 'TRASH': 'мусор'}
    state = {k: (lab[rows[k]['label']] if k in rows else 'нет итога') if fate[k] == 'дальше' else ('отложено' if fate[k] == 'отложено' else 'первая чистка') for k in new}
    cols = ('первая чистка', 'отложено', 'мусор', 'спорный', 'годный', 'нет итога')
    T = collections.defaultdict(collections.Counter)
    for k, bl in new.items():
        for b in {b[0] for b in bl}:
            T[b][state[k]] += 1
            T[b]['новых'] += 1
    tot = collections.Counter(state.values())
    print(f"ДОБОР {slug}: новых {len(new)}; " + ', '.join(f"{c} {tot[c]}" for c in cols if tot[c]), flush=True)
    for b in sorted(T):
        print(f"   {b:7} новых {T[b]['новых']:5}; " + ', '.join(f"{c} {T[b][c]}" for c in cols if T[b][c]), flush=True)
    out = [[k, state[k], fate[k], sorted({b[0] for b in bl}), sorted({f"{b[0]}|{b[1]}" for b in bl}),
            (rows.get(k) or {}).get('code'), (rows.get(k) or {}).get('l25_score'), (rows.get(k) or {}).get('l3'), ((rows.get(k) or {}).get('reason') or '')[:120]]
           for k, bl in sorted(new.items())]
    _pd.export('chain-dobor-' + slug, {'seed': seed, 'n': d['dobor_n'], 'keys': out})


def run_seed(seed, run_args, job, base, budget):
    slug = C.slug_of(seed)
    try:
        _run_seed(seed, run_args, job, base, budget)
        after(seed, job, base)
    except NoNew:
        print(f"ДОБОР {slug}: новых ключей после первой чистки нет", flush=True)
        try:
            after(seed, job, base)
        except Exception as e:                               # noqa: BLE001
            print(f"ДОБОР {slug}: итог не собран — {type(e).__name__}", flush=True)
    except Exception as e:                                   # noqa: BLE001 — один сид не должен ронять остальные; текст ошибки может содержать ключ
        tb = traceback.extract_tb(e.__traceback__)[-1]
        print(f"ДОБОР {slug}: ошибка {type(e).__name__} в {os.path.basename(tb.filename)}:{tb.lineno} — сид пропущен", flush=True)
    finally:
        STATE.pop(slug, None)


_run_seed = C.run_seed
C.run_seed = run_seed
C.prefiltered = prefiltered_dobor
C.planner_extra = dobor_extra
E.seal = lambda data, pub: {'key': '', 'data': ''}            # своя выгрузка цепочки (ключом ops/export_pub.pem) не нужна


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    print(CHAIN_DOBOR_EN_BUILD, flush=True)
    return C.main(['--job', os.path.join('ops', 'chain_dobor_en_job.json'), '--out-base', a.out_base])


if __name__ == '__main__':
    raise SystemExit(main())
