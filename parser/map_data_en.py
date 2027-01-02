"""
Map Data EN v0.1 — закрытая выгрузка ГОТОВЫХ ответов для пересборки карты EN (передача «пересборка карты EN без подгонки», 01.01.2027; «да» Andrew — на саму
выгрузку). Ничего не парсит и не спрашивает у Google, платных запросов нет; парсеры, генераторы, карта, фильтры и сервис не меняются. Читает трассы прогонов
исследования (13 прежних сидов и пять новых), итоги фильтров, частоту планировщика и ответы живых попыток соседнего чата (limit-mix).

Зачем. Нынешнюю карту проверяли по ключам, которые находят её же 461 связка (10 655 из 14 528 ключей с частотой): потери от самого отбора связок были не видны.
Для новой карты база — все ключи с частотой полного исследования, а ответы нужны по связкам шире нынешних.

Шаги (ops/map_data_en_job.json, поле steps):
  struct   новые сиды: связка → сколько разных запросов она отправила и какие годные ключи принесла (все агенты); годные ключи с частотой; прогон тестового парсера
  ceiling  все 18 сидов: сколько ключей с частотой дали бы N лучших запросов, выбранных задним числом (жадно, агенты chrome / firefox / safari)
  rows     все 18 сидов: строки трасс по связкам из задания (ops/map_data_en_links.json — отбор по 13 прежним сидам) плюс связки, которые нужны новым сидам
           (жадный отбор по каждому новому сиду до 99% его ключей с частотой), и буквам-родителям — запрос, курсор, подсказки
  mix      ответы живых попыток limit-mix и частота планировщика по их подсказкам
  lab      ответы живого разбора limit-live (блоки base, crawl, tri, forms, tails и другие): набрано слева | справа → подсказки
  labels   итог фильтров по всем сырым ключам сида: ключ → годный / под вопросом / мусор и код решения (чтобы считать только чистые ключи)
Каждая часть шифруется на сервере (AES-256, ключ — RSA-4096, ops/export_pub_map_rebuild.pem) и ложится в out/map-rebuild/<имя>.sealed; печатает её отдельный
скрипт ops/map_data_en_print.sh. На экран — только числа и названия сидов.
"""
import argparse
import array
import collections
import glob
import gzip
import hashlib
import heapq
import json
import lzma
import os
import re
import resource
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
_extra = os.environ.get('EN_EXTRA_SITE')
if _extra and os.path.isdir(_extra) and _extra not in sys.path:
    sys.path.append(_extra)

from parser.export_en import seal                                                        # noqa: E402
from parser.links_en import coarse                                                       # noqa: E402
from parser.merge_en import canon                                                        # noqa: E402
from parser.pair_skip_en import cpn, parent_of                                           # noqa: E402
from parser.raw_count_en import RUNS_ENV, run_dirs, slug_of                              # noqa: E402

# MAP_DATA_EN_BUILD = 'map_data_en_0.1'
# MAP_DATA_EN_BUILD = 'map_data_en_0.2'
# MAP_DATA_EN_BUILD = 'map_data_en_0.3'
MAP_DATA_EN_BUILD = 'map_data_en_0.4'          # 0.4: сиды, исследованные после сборки этого списка (new_more в задании): только для итоговой проверки новой карты
                                               # 0.3: шаг lab — живой разбор соседнего чата (limit-live): третья буква на случайной выборке пар и обход до дна; 0.2: шаг labels — чем фильтры признали каждый сырой ключ: новые ключи деления надо оценивать на мусор
AGENTS = ('chrome', 'firefox', 'safari')
PARSERS = ('suffix', 'prefix', 'infix', 'missed')
NEW = ('delivery service', 'workwear clothing', 'volkswagen passat battery', 'london to paris tickets', 'dental implants')
LETTER_RE = re.compile(r'^(E|PE|IE)(_.*)?$|^[IP]PROBE$')                                 # перебор буквы на неизменённом сиде
DS_RE = re.compile(r'(?:^|:)ds_(sh|it):')
WIDTH = 3000
mem = lambda: resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024
h64 = lambda s: int.from_bytes(hashlib.blake2b(s.encode('utf-8'), digest_size=8).digest(), 'little') >> 1


def jl(path):
    with gzip.open(path, 'rt', encoding='utf-8') as g:
        for line in g:
            try:
                yield json.loads(line)
            except ValueError:
                continue


class Base:
    """Где лежит сид: трассы прогонов и годные ключи."""

    def __init__(self, out_base):
        self.b = out_base
        ld = lambda nm: json.load(open(os.path.join(ROOT, 'ops', nm), encoding='utf-8'))
        self.table, self.skip = ld('chain_en_seeds.json')['seeds'], ld('skip_sim_en_job.json')
        self.dirs = {p: run_dirs(p) for p in RUNS_ENV}
        f = os.path.join(out_base, 'research-new', 'state.json')
        self.state = json.load(open(f, encoding='utf-8')) if os.path.isfile(f) else {'runs': {}}

    def runs(self, seed):
        out = []
        if seed in NEW:
            for p in PARSERS:
                r = (self.state['runs'].get(seed) or {}).get(p) or {}
                d = self.dirs[p].get(str(r.get('run_id')))
                f = os.path.join(d, 'trace.jsonl.gz') if d else ''
                if os.path.isfile(f):
                    out.append((p, f))
            return out
        for r in self.table[seed]:
            p, _, name = r.partition('=')
            f = os.path.join(self.dirs[p][name], 'trace.jsonl.gz') if name in self.dirs[p] else ''
            if os.path.isfile(f):
                out.append((p, f))
        return out

    def keys(self, seed):
        """→ {запись ключа: номер}, [тексты], [частота] — у прежних сидов частота 1 / 0 (сами числа есть в архиве en_map_pack)."""
        ids, text, vol = {}, [], []
        if seed in NEW:
            slug = slug_of(seed)
            for o in jl(os.path.join(self.b, f'n0-{slug}', 'result.jsonl.gz')):
                if o.get('label') == 'VALID':
                    c = canon(o['keyword'])
                    if c not in ids:
                        ids[c] = len(ids); text.append(o['keyword'])
            f = os.path.join(self.b, 'research-new', f'volume-{slug}.json.gz')
            V = (json.load(gzip.open(f, 'rt', encoding='utf-8')).get('volume') or {}) if os.path.isfile(f) else {}
            vol = [max([x or 0 for x in V.get(c) or []] or [0]) for c in ids]
            return ids, text, vol
        from parser.clean_links_en import clean_keys
        hh = lambda c: hashlib.sha256(f'vf|{seed}|{c}'.encode('utf-8')).hexdigest()[:12]
        kp, kd, _n, _tag = clean_keys(self.b, seed)
        for k in kp + kd:
            c = canon(k)
            if c not in ids:
                ids[c] = len(ids); text.append(k)
        want = set(self.skip['freq'].get(seed) or ())
        return ids, text, [1 if hh(c) in want else 0 for c in ids]


def scan(runs, ids, vol, struct, ceiling):
    """Один проход по трассам: связка → (разных запросов, ключи); запрос трёх агентов → ключи с частотой."""
    import numpy as np
    name, memo, kw = {}, {}, {}
    Ll, Lh, Pl, Pk = array.array('i'), array.array('q'), array.array('i'), array.array('i')
    Rix, Rr, Rk, Rblk = {}, array.array('i'), array.array('i'), []
    n = collections.Counter()
    for p, f in runs:
        for t in jl(f):
            st = str(t.get('status') or '')
            if st.startswith('blocked'):
                continue
            agent, blk, raw = str(t.get('agent') or ''), str(t.get('suffix_type') or ''), str(t.get('structure') or '')
            key = (p, agent, blk, raw, str(t.get('cp_tag') or ''))
            l = memo.get(key)
            if l is None:
                l = memo[key] = name.setdefault(coarse('\t'.join(key + ('',))), len(name))
            q = str(t.get('query_sent') or '').lower()
            m = DS_RE.search(raw)
            h = h64('\t'.join((agent, q, str(cpn(q, t.get('cp_override'))), m.group(1) if m else '')))
            n['запросов'] += 1; n['сбоев'] += st not in ('ok', 'empty')
            Ll.append(l); Lh.append(h)
            got = []
            for k in t.get('results') or ():
                i = kw.get(k)
                if i is None:
                    i = kw[k] = ids.get(canon(k), -1)
                if i >= 0:
                    got.append(i)
            if struct:
                for i in got:
                    Pl.append(l); Pk.append(i)
            if ceiling and agent in AGENTS:
                r = Rix.get(h)
                if r is None:
                    r = Rix[h] = len(Rix); Rblk.append((p, blk, min(3, len(str(t.get('suffix_val') or '')))))
                for i in got:
                    if vol[i]:
                        Rr.append(r); Rk.append(i)
    del kw, memo
    out = {'n': dict(n), 'names': list(name)}
    if struct:
        L, H = np.frombuffer(Ll, dtype=np.int32), np.frombuffer(Lh, dtype=np.int64)
        o = np.lexsort((H, L)); L2, H2 = L[o], H[o]
        new = np.ones(len(L2), bool); new[1:] = (L2[1:] != L2[:-1]) | (H2[1:] != H2[:-1])
        out['cost'] = np.bincount(L2[new], minlength=len(name)).tolist()
        a = np.unique(np.frombuffer(Pl, dtype=np.int32).astype(np.int64) << 32 | np.frombuffer(Pk, dtype=np.int32).astype(np.int64)) if len(Pl) else np.zeros(0, np.int64)
        li, ki = (a >> 32).astype(np.int64), (a & 0xffffffff).astype(np.int64)
        cut = np.searchsorted(li, np.arange(len(name) + 1))
        out['ids'] = [ki[cut[i]:cut[i + 1]].tolist() for i in range(len(name))]
    if ceiling:
        a = np.unique(np.frombuffer(Rr, dtype=np.int32).astype(np.int64) << 32 | np.frombuffer(Rk, dtype=np.int32).astype(np.int64)) if len(Rr) else np.zeros(0, np.int64)
        out['R'] = (len(Rix), (a >> 32).astype(np.int64), (a & 0xffffffff).astype(np.int64), Rblk)
    return out


def best(R, nkeys, marks=(250, 500, 1000, 1500, 2000, 2500, 3000, 3500, 4000, 5000, 6000, 8000, 10000)):
    """Жадно: следующий запрос — с наибольшим числом ещё не найденных ключей. → {N: ключей}, {доля: запросов}, из чего состоят первые 3 000."""
    import numpy as np
    n, r, k, blk = R
    cut = np.searchsorted(r, np.arange(n + 1)); K = k.tolist(); cut = cut.tolist()
    heap = [(-(cut[i + 1] - cut[i]), i) for i in range(n) if cut[i + 1] > cut[i]]
    heapq.heapify(heap)
    total, have, sent = len(set(K)), bytearray(nkeys), 0
    got, at, need, mix = 0, {}, {}, collections.Counter()
    shares = [.5, .7, .8, .9, .95, .99, 1.0]
    while heap and got < total:
        g, i = heapq.heappop(heap)
        s = [x for x in K[cut[i]:cut[i + 1]] if not have[x]]
        if not s:
            continue
        if heap and -len(s) > heap[0][0]:
            heapq.heappush(heap, (-len(s), i)); continue
        for x in s:
            have[x] = 1
        got += len(s); sent += 1
        if sent <= 3000:
            mix['|'.join(map(str, blk[i]))] += 1
        if sent in marks:
            at[sent] = got
        while shares and got >= shares[0] * total:
            need[shares.pop(0)] = sent
    return {'keys': total, 'requests': n, 'useful': sum(1 for i in range(n) if cut[i + 1] > cut[i]), 'at': at, 'need': need, 'sent': sent, 'mix': dict(mix)}


def pick(x, vol, share):
    """Жадный отбор связок трёх агентов по одному сиду: больше новых ключей с частотой на запрос — раньше. → имена связок, дающих share ключей."""
    F = [[i for i in a if vol[i]] for a in x['ids']]
    ok = [j for j, n in enumerate(x['names']) if n.split('\t')[1] in AGENTS and F[j] and x['cost'][j]]
    total, have, got, sel = len(set(i for j in ok for i in F[j])), set(), 0, []
    heap = [(-len(F[j]) / x['cost'][j], j) for j in ok]
    heapq.heapify(heap)
    while heap and got < share * total:
        _, j = heapq.heappop(heap)
        g = sum(1 for i in F[j] if i not in have)
        if not g:
            continue
        r = -g / x['cost'][j]
        if heap and r > heap[0][0]:
            heapq.heappush(heap, (r, j)); continue
        have.update(F[j]); got += g; sel.append(x['names'][j])
    return sel, sum(x['cost'][j] for j in ok if x['names'][j] in set(sel))


def rows(runs, want):
    """Строки трасс трёх агентов: связки из задания (роль 0), буквы на неизменённом сиде (роль 1), буквы пар (роль 2)."""
    S, Sx, A, Ax, memo = {}, [], {}, [], {}
    R0, R1, CAND, need = {}, {}, {}, set()

    def answer(res):
        a = []
        for x in res:
            x = str(x).lower(); i = S.get(x)
            if i is None:
                i = S[x] = len(Sx); Sx.append(x)
            if i not in a:
                a.append(i)
        a = tuple(a); j = A.get(a)
        if j is None:
            j = A[a] = len(Ax); Ax.append(a)
        return j

    def put(store, k, *row):
        x = store.get(k)
        if x is None:
            store[k] = list(row); return store[k]
        if row[5] > x[5]:                                                                 # повтор того же запроса: держим самый полный ответ
            x[5], x[7] = row[5], row[7]
        x[6] |= row[6]
        return x
    for p, f in runs:
        for t in jl(f):
            agent = str(t.get('agent') or '')
            if agent not in AGENTS or str(t.get('status') or '').startswith('blocked'):
                continue
            blk, raw = str(t.get('suffix_type') or ''), str(t.get('structure') or '')
            key = (p, agent, blk, raw, str(t.get('cp_tag') or ''))
            st = memo.get(key)
            if st is None:
                st = memo[key] = coarse('\t'.join(key + ('',)))
            v, q = str(t.get('suffix_val') or '').lower(), str(t.get('query_sent') or '').lower()
            inmap = st in want
            single = len(v) == 1 and bool(q)
            if not inmap and not single:
                continue
            res = t.get('results') or ()
            cp, ok = cpn(q, t.get('cp_override')), 1 if str(t.get('status') or '') in ('ok', 'empty') else 0
            vid = raw + '\x1f' + str(t.get('suffix_label') or '')
            if inmap:
                x = put(R0, (st, vid), st, raw, v, q, cp, len(res), ok, answer(res))
                if len(v) == 2 and q and len(x) == 8:
                    par = parent_of(q, t.get('cp_override'), v)
                    x.append(list(par) if par else None)
                    if par:
                        need.add((agent, par[0], par[1]))
                        alt = len(par[0]) if par[1] == -1 else (-1 if par[1] == len(par[0]) else None)
                        if alt is not None:
                            need.add((agent, par[0], alt))
            elif LETTER_RE.match(blk):
                put(R1, (st, vid), st, raw, v, q, cp, len(res), ok, answer(res))
            elif ok and v.isalnum():
                k = (agent, q, cp); c = CAND.get(k)                                       # возможная буква пары: самый полный ответ
                if c is None or len(res) > c[5]:
                    CAND[k] = (st, raw, v, q, cp, len(res), 1, answer(res))
    R2 = [list(CAND[k]) for k in need if k in CAND]
    return Sx, Ax, list(R0.values()), list(R1.values()), R2


def pack_rows(seed, Sx, Ax, R0, R1, R2):
    st_i, rs_i, num = {}, {}, lambda d, s: d.setdefault(s, len(d))
    out = []
    for role, store in enumerate((R0, R1, R2)):
        for x in store:
            out.append([role, num(st_i, x[0]), num(rs_i, x[1])] + list(x[2:8]) + ([x[8]] if len(x) > 8 and x[8] else []))
    return {'build': MAP_DATA_EN_BUILD, 'seed': seed, 'st': list(st_i), 'rs': list(rs_i), 'sug': Sx, 'ans': [list(a) for a in Ax], 'rows': out}


def write(out, name, obj, t0):
    raw = json.dumps(obj, ensure_ascii=False, separators=(',', ':')).encode('utf-8')
    data = lzma.compress(raw, preset=6)
    s = seal(data, os.path.join(ROOT, 'ops', 'export_pub_map_rebuild.pem'))
    f = os.path.join(out, name + '.sealed')
    with open(f + '.tmp', 'w') as g:
        g.write(f"#EK {name} {hashlib.sha256(data).hexdigest()} {len(data)} {s['key']}\n")
        for i in range(0, len(s['data']), WIDTH):
            g.write(f"#ED {name} {s['data'][i:i + WIDTH]}\n")
        g.write(f"#EE {name}\n")
    os.replace(f + '.tmp', f)
    print(f"   {name}: {len(raw) / 1e6:.1f} МБ → {len(data) / 1e6:.2f} МБ; {time.time() - t0:.0f} с, память {mem()} МБ", flush=True)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--job', default='map_data_en_job.json')
    a = ap.parse_args(argv)
    job, t0 = json.load(open(os.path.join(ROOT, 'ops', a.job), encoding='utf-8')), time.time()
    global NEW
    NEW = NEW + tuple(x for x in job.get('new_more') or () if x not in NEW)              # 0.4
    B, steps = Base(a.out_base), set(job['steps'])
    out = os.path.join(a.out_base, 'map-rebuild'); os.makedirs(out, exist_ok=True)
    seeds = job.get('seeds') or list(B.skip['seeds']) + list(NEW)
    print(f"{MAP_DATA_EN_BUILD}: сидов {len(seeds)}, шаги {sorted(steps)}", flush=True)
    want, ceil_all = set(), {}
    if 'rows' in steps:
        want = set(x.replace('|', '\t') for x in json.load(open(os.path.join(ROOT, 'ops', job['links']), encoding='utf-8'))['links'])
        print(f"связок из задания {len(want)}", flush=True)

    def measure(seed):
        new, runs = seed in NEW, B.runs(seed)
        ids, text, vol = B.keys(seed)
        x = scan(runs, ids, vol, new and bool(steps & {'struct', 'rows'}), 'ceiling' in steps)
        print(f"== {slug_of(seed)}: трасс {len(runs)}, {x['n']}; годных ключей {len(ids)}, с частотой {sum(1 for v in vol if v)}; связок {len(x['names'])}; {time.time() - t0:.0f} с, память {mem()} МБ", flush=True)
        if 'ceiling' in steps:
            c = ceil_all[seed] = best(x.pop('R'), len(ids))
            print(f"   потолок: ключей с частотой у трёх агентов {c['keys']}, запросов {c['requests']}, полезных {c['useful']}; за N лучших: " +
                  ', '.join(f"{k}: {v / max(1, c['keys']):.1%}" for k, v in c['at'].items()) + f"; нужно запросов на долю: {c['need']}", flush=True)
        if not new:
            return
        if 'rows' in steps:
            sel, cost = pick(x, vol, .99); n0 = len(want); want.update(sel)
            print(f"   связок на 99% ключей этого сида {len(sel)} ({cost} запросов), добавлено к заданию {len(want) - n0}", flush=True)
        if 'struct' in steps:
            slug = slug_of(seed)
            x.update(seed=seed, text=text, vol=vol)
            tests = sorted(glob.glob(os.path.join(a.out_base, 'test-parser', f'*-{slug}')))
            tests = [d for d in tests if os.path.isfile(os.path.join(d, 'summary.json')) and (json.load(open(os.path.join(d, 'summary.json'), encoding='utf-8')).get('region') or [''])[0] == 'gb']
            if tests:
                x['test_trace'] = [[t.get(k) for k in ('parser', 'agent', 'block', 'link', 'q', 'cp', 'extra', 'got', 'new', 'status')] for t in jl(os.path.join(tests[0], 'trace.jsonl.gz'))]
                x['test_found'] = [[t.get('keyword'), t.get('n')] for t in jl(os.path.join(tests[0], 'found.jsonl.gz'))]
            write(out, f'struct-{slug}', x, t0)
    if steps & {'struct', 'ceiling', 'rows'}:
        for seed in [s for s in seeds if s in NEW]:                                        # сначала новые сиды: от них зависит список связок
            measure(seed)
    if 'labels' in steps:
        L = {'VALID': 'V', 'GREY': 'G', 'TRASH': 'T'}
        for seed in seeds:
            slug, obj = slug_of(seed), {'seed': seed}
            tags = ('n0',) if seed in NEW else (next((t for t in ('w9', 'w8') if os.path.isfile(os.path.join(a.out_base, f'{t}-{slug}', 'result.jsonl.gz'))), 'w8'), 'dobor')
            for tag in tags:
                f = os.path.join(a.out_base, f'{tag}-{slug}', 'result.jsonl.gz')
                if os.path.isfile(f):
                    obj[tag] = [[o['keyword'], L.get(o.get('label'), '?'), str(o.get('code') or '')[:12]] for o in jl(f)]
            print(f"== {slug}: " + '; '.join(f"{t} {len(v)} {dict(collections.Counter(x[1] for x in v))}" for t, v in obj.items() if t != 'seed'), flush=True)
            write(out, f'labels-{slug}', obj, t0)
    if 'lab' in steps:
        for tag in job['lab_tags']:
            for f in sorted(glob.glob(os.path.join(a.out_base, 'limit-live', tag, '*.trace.jsonl.gz'))):
                name = os.path.basename(f)[:-len('.trace.jsonl.gz')]
                if name in set(job.get('lab_skip') or ()):
                    continue
                S, R_, n, fam = {}, [], collections.Counter(), {}
                for r in jl(f):                                                           # строка: блок, слева, справа, параметры, статус, подсказки, подтипы, адрес
                    n[str(r[0]).split(':')[0]] += 1
                    R_.append([S.setdefault(str(x), len(S)) for x in (r[0], r[1], r[2], json.dumps(r[3], sort_keys=True) if r[3] else '', r[4])] + [[S.setdefault(str(t).lower(), len(S)) for t in r[5]]] +
                              ([[S.setdefault('#' + str(z), len(S)) for z in r[6]]] if job.get('lab_subs') else []))        # метки Google у подсказок (подтипы)
                print(f"== lab {tag} {name}: {dict(n)}", flush=True)
                write(out, f'lab-{tag}-{name}', {'S': list(S), 'rows': R_}, t0)
    if 'mix' in steps:
        from parser.limit_mix_en import pack
        for tag in job['mix_tags']:
            for f in sorted(glob.glob(os.path.join(a.out_base, 'limit-mix', tag, '*', '*', 'answers.jsonl.gz'))):
                o = pack(f); print(f"== mix {tag} {f.split(os.sep)[-3]}: {o['head'].get('seed')}, лимит {o['head'].get('limit')}, ответов {len(o['rows'])}", flush=True)
                write(out, f"mix-{tag}-{f.split(os.sep)[-3]}", o, t0)
        V = {}
        for f in sorted(glob.glob(os.path.join(a.out_base, 'limit-live', 'volume2-*.json.gz'))):
            V[os.path.basename(f)[8:-8]] = json.load(gzip.open(f, 'rt', encoding='utf-8'))['rows']
        write(out, 'mix-volume', V, t0)
    if 'ceiling' in steps:
        for seed in [s for s in seeds if s not in NEW]:
            measure(seed)
        write(out, 'ceiling', ceil_all, t0)
    if 'rows' in steps:
        write(out, 'links', sorted(want), t0)
        for seed in seeds:
            Sx, Ax, R0, R1, R2 = rows(B.runs(seed), want)
            print(f"== {slug_of(seed)}: строк связок {len(R0)}, букв {len(R1)}, букв пар {len(R2)}; подсказок {len(Sx)}, разных ответов {len(Ax)}; {time.time() - t0:.0f} с, память {mem()} МБ", flush=True)
            write(out, f'rows-{slug_of(seed)}', pack_rows(seed, Sx, Ax, R0, R1, R2), t0)
            del Sx, Ax, R0, R1, R2
    print(f"ИТОГ: {time.time() - t0:.0f} с, память {mem()} МБ", flush=True)
    return 0


if __name__ == '__main__':
    try:
        code = main()
    except Exception as e:                                    # noqa: BLE001 — текст ошибки может содержать ключ, журнал открытый
        tb, where = e.__traceback__, ''
        while tb is not None:
            where = f'{os.path.basename(tb.tb_frame.f_code.co_filename)}:{tb.tb_lineno}'; tb = tb.tb_next
        print(f'ошибка {type(e).__name__} в {where}', flush=True); code = 1
    raise SystemExit(code)
