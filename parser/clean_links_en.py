"""
Clean Links EN v0.1 — связки, которые дали ЧИСТЫЕ ключи, по каждому парсеру (Andrew 28.12.2026, 22:17: «сначала считаем все связки,
которые дали эти ключи, по каждому парсеру, потом дам следующее задание»).
Связка — как в parser/links_en.py: парсер + агент + блок карты + структура + позиция курсора + значение перебора (один вид запроса к Google).
Чистые ключи — годные ключи последнего прогона цепочки по сиду и годные ключи добора, которые прошли строгую перепроверку 28.12.2026:
ответы модели лежат на сервере в out/reclean (parser/reclean_en.py), поэтому списки ключей в задание не кладутся. Ключ удалён, если отклонён
строгой редакцией и не оставлен оба раза уточнённой; плюс решения Andrew 28.12 (21:46, 21:50): по сиду iphone repair — ключи со словами
«repair mode» / «repair state», по сиду rtx 3060 price — ключи только про «rtx 3060 ti» (сравнения с обычной 3060 остаются).
Размер чистого набора сверяется с числами из задания (ops/clean_links_en_job.json, поле expect) — они посчитаны по отданному файлу.
Только читает: итоги цепочки, ответы перепроверки, трассы прогонов парсеров из ops/chain_en_seeds.json, сырьё добора.
Ничего не парсит, не пишет на сервере и не меняет. Платных запросов нет. На экран — числа; таблицы — зашифрованной выгрузкой.
"""
import argparse
import array
import collections
import gzip
import hashlib
import json
import os
import re
import resource
import time

from parser.planner_deep_en import export                                                 # выгрузка ключом опытов
from parser.base_links_en import read
from parser.links_en import coarse
from parser.merge_en import canon
from parser.raw_count_en import RUNS_ENV, run_dirs, slug_of

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CLEAN_LINKS_EN_BUILD = 'clean_links_en_0.1'
P1, P3 = 'bd03397ea06a', 'ebb9d1870809'                      # отпечатки строгой и уточнённой редакций инструкции (parser/reclean_en.py: STRICT1, STRICT3)
MANUAL = {                                                   # решения Andrew 28.12.2026 (те же правила, что в сборке отданного файла)
    'iphone repair': lambda k: bool(re.search(r'\brepair (mode|state)\b', k)) and not re.search(r'\bstate college\b', k),
    'rtx 3060 price': lambda k: bool(re.search(r'3060\s?ti\b', k)) and not re.search(r'3060(?!\s?ti\b)', k),
}
h64 = lambda s: int.from_bytes(hashlib.blake2b(s.encode('utf-8'), digest_size=8).digest(), 'little')


def clean_keys(base, seed):
    """→ (чистые ключи парсеров, чистые ключи добора, счёт). Тот же отбор, что в файле «EN чистые годные ключи 13 сидов»."""
    slug, n = slug_of(seed), collections.Counter()
    tag = next((t for t in ('w9', 'w8') if os.path.isfile(os.path.join(base, f"{t}-{slug}", 'result.jsonl.gz'))), None)
    st = []
    for sfx in ('', '-second', '-third'):
        f = os.path.join(base, 'reclean', slug + sfx + '.json')
        st.append(json.load(open(f, encoding='utf-8')) if os.path.isfile(f) else {})
    man = MANUAL.get(seed)

    def ok(k):
        a = st[0].get(k) or {}
        if a.get('p') != P1 or a.get('a') not in (0, 1):
            n['нет ответа строгой редакции'] += 1
            return False
        if a['a'] == 0:
            b, c = st[1].get(k) or {}, st[2].get(k) or {}
            if not (b.get('p') == P3 and b.get('a') == 1 and c.get('p') == P3 and c.get('a') == 1):
                n['удалён моделью'] += 1
                return False
        if man and man(k):
            n['удалён по решению Andrew'] += 1
            return False
        return True

    out = {'парсер': [], 'добор': []}
    for t, src in ((tag, 'парсер'), ('dobor', 'добор')):
        f = os.path.join(base, f"{t}-{slug}", 'result.jsonl.gz')
        seen, first = set(), set(out['парсер'])               # ключ добора, совпавший с ключом цепочки, считается ключом цепочки
        if t and os.path.isfile(f):
            with gzip.open(f, 'rt', encoding='utf-8') as g:
                for line in g:
                    o = json.loads(line)
                    k = o['keyword']
                    if o.get('label') == 'VALID' and k not in seen and not (src == 'добор' and k in first):
                        seen.add(k)
                        n['годных: ' + src] += 1
                        if ok(k):
                            out[src].append(k)
    return out['парсер'], out['добор'], n, tag


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    load = lambda nm: json.load(open(os.path.join(ROOT, 'ops', nm), encoding='utf-8'))
    table, job, t0 = load('chain_en_seeds.json')['seeds'], load('clean_links_en_job.json'), time.time()
    base = a.out_base
    dirs = {p: run_dirs(p) for p in RUNS_ENV}
    print(CLEAN_LINKS_EN_BUILD, flush=True)
    H = {p: [array.array('Q'), array.array('Q')] for p in RUNS_ENV}       # парсер → отпечатки связок: все отправленные; давшие чистый ключ (по сидам подряд, внутри сида без повторов)
    SS = {}                                                               # структура (без значения перебора) → [сидов, где отправлялась; сидов, где дала чистый ключ; связок; связок с чистыми; запросов]
    TOT = collections.defaultdict(lambda: [0, 0, 0, 0])
    bad = 0
    for seed in job['seeds']:
        slug = slug_of(seed)
        kp, kd, n, tag = clean_keys(base, seed)
        ids = {}
        for k in kp:
            ids.setdefault(canon(k), len(ids))
        exp = (job.get('expect') or {}).get(seed)
        same = exp is None or [len(kp), len(ids), len(kd)] == list(exp)
        bad += not same
        print(f"== {slug} ({tag}): {dict(n)}; чистых ключей парсеров {len(kp)} (разных записей {len(ids)}), добора {len(kd)}; "
              f"{'совпало с отданным файлом' if same else '!!! НЕ СОВПАЛО с отданным файлом: ждали ' + str(exp)}", flush=True)
        if not same:
            continue
        runs, miss = [], 0
        for r in table[seed]:
            p, _, name = r.partition('=')
            f = os.path.join(dirs[p][name], 'trace.jsonl.gz') if name in dirs[p] else ''
            if os.path.isfile(f):
                runs.append((p, f))
            else:
                miss += 1
        R, nreq = read(runs, dict(ids))
        par = {p: [0, 0, 0, 0] for p in RUNS_ENV}                         # связок; связок с чистыми ключами; запросов; запросов по связкам с чистыми ключами
        blocks, structs, found = {}, {}, set()
        for r, (c, s) in R.items():
            p, agent, t = r.split('\t', 3)[:3]
            k = len(s) if s else 0
            if s:
                found |= s
            h = h64(r)
            H[p][0].append(h)
            if k:
                H[p][1].append(h)
            for D, key in ((par, p), (blocks, f"{p}|{agent}|{t}"), (structs, coarse(r))):
                x = D.get(key)
                if x is None:
                    x = D[key] = [0, 0, 0, 0]
                x[0] += 1; x[2] += c
                if k:
                    x[1] += 1; x[3] += c
        for name, x in structs.items():
            y = SS.get(name)
            if y is None:
                y = SS[name] = [0, 0, 0, 0, 0]
            y[0] += 1; y[1] += 1 if x[1] else 0; y[2] += x[0]; y[3] += x[1]; y[4] += x[2]
        for p, x in par.items():
            for i in range(4):
                TOT[p][i] += x[i]
        del R
        # добор: один запрос = одна связка; в сырье добора у ключа записаны запросы, которые его вернули
        dob = {'запросов с ключами': 0, 'дали чистый ключ': 0, 'дали чистый ключ добора': 0, 'виды запросов': 0, 'виды с чистым ключом': 0, 'виды с чистым ключом добора': 0}
        f = os.path.join(base, 'dobor', slug + '.json.gz')
        if os.path.isfile(f):
            with gzip.open(f, 'rt', encoding='utf-8') as g:
                D = json.load(g)['keys']
            cd = {canon(k) for k in kd}
            qa, qc, qd, fa, fc, fd = set(), set(), set(), set(), set(), set()
            for k0, x in D.items():
                c = canon(' '.join(k0.lower().split()))
                qs = {(q, cp) for q, cp in x.get('q') or ()}
                fs = {(b, fm) for b, fm in x.get('b') or ()}
                qa |= qs; fa |= fs
                if c in ids or c in cd:
                    qc |= qs; fc |= fs
                if c in cd:
                    qd |= qs; fd |= fs
            dob = {'запросов с ключами': len(qa), 'дали чистый ключ': len(qc), 'дали чистый ключ добора': len(qd), 'виды запросов': len(fa), 'виды с чистым ключом': len(fc), 'виды с чистым ключом добора': len(fd)}
        print(f"   связок (запросов по трассам {sum(nreq[p] for p in RUNS_ENV)}; трасс нет {miss}): " +
              '; '.join(f"{p} {x[0]} / с чистыми {x[1]}" for p, x in par.items()) +
              f"; чистых ключей найдено в трассах {len(found)} из {len(ids)}; структур {len(structs)}, с чистыми {sum(1 for x in structs.values() if x[1])}; добор {dob}; "
              f"{time.time() - t0:.0f} с; память {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024} МБ", flush=True)
        export('clean-links-' + slug, {'seed': seed, 'clean_parser': len(kp), 'clean_ids': len(ids), 'clean_dobor': len(kd), 'found': len(found), 'requests': {p: nreq[p] for p in RUNS_ENV},
                                       'parsers': par, 'blocks': blocks, 'structs': structs, 'dobor': dob})
    # по всем сидам: одна и та же связка (то же имя) на разных сидах считается один раз
    total = {}
    try:
        import numpy as np
        for p in RUNS_ENV:
            allh, cl = np.frombuffer(H[p][0], dtype=np.uint64), np.frombuffer(H[p][1], dtype=np.uint64)
            ua, ca = np.unique(allh, return_counts=True)
            uc, cc = np.unique(cl, return_counts=True)
            sent_c = ca[np.searchsorted(ua, uc)]                         # на скольких сидах отправлялась связка, давшая чистый ключ
            total[p] = {'разных связок': int(len(ua)), 'из них дали чистый ключ хотя бы на одном сиде': int(len(uc)),
                        'по числу сидов, где связка дала чистый ключ': {str(int(k)): int(v) for k, v in zip(*np.unique(cc, return_counts=True))},
                        'по числу сидов, где связка отправлялась': {str(int(k)): int(v) for k, v in zip(*np.unique(ca, return_counts=True))},
                        'дали чистый ключ на всех сидах, где отправлялись (2 сида и больше)': int(((cc == sent_c) & (sent_c >= 2)).sum()),
                        'сумма по сидам: связок': TOT[p][0], 'сумма по сидам: связок с чистыми ключами': TOT[p][1], 'запросов': TOT[p][2], 'запросов по связкам с чистыми ключами': TOT[p][3]}
            print(f"ВСЕГО {p}: {json.dumps(total[p], ensure_ascii=False)}", flush=True)
    except Exception as e:                                               # noqa: BLE001
        print(f"счёт разных связок по всем сидам не выполнен: {type(e).__name__}", flush=True)
        total = {p: {'сумма по сидам: связок': TOT[p][0], 'сумма по сидам: связок с чистыми ключами': TOT[p][1], 'запросов': TOT[p][2], 'запросов по связкам с чистыми ключами': TOT[p][3]} for p in RUNS_ENV}
    export('clean-links-total', {'total': total, 'structs': SS})
    print(f"ИТОГ: сидов {len(job['seeds'])}, расхождений с отданным файлом {bad}; структур разных {len(SS)}, с чистыми ключами хотя бы на одном сиде {sum(1 for y in SS.values() if y[1])}; "
          f"{time.time() - t0:.0f} с; память {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024} МБ", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
