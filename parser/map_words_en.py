"""
Map Words EN v0.1 — какое слово сида можно выбросить: спрашиваем бесплатные слои фильтров EN (L0, L1.5, L2), ни нейросетей, ни расходов.

Зачем. Google в ответ на целый сид часто возвращает ключи без одного из его слов. Одни из них годные («pizza soho» для «best pizza london»), другие — мусор («best burger near me»),
и по самим подсказкам их не различить: доля подсказок без слова, частота слова и близость векторов ничего не говорят (проверено на 21 сиде). Зато фильтры решают это сразу: буква
решения o — в ключе нет предмета сида, a — нет действия, m — нет модели, y и d — нет уточнения, g и q — другое место (всё это мусор); b — есть часть предмета, c — нет действия, но
предмет на месте, p — нет места, и так далее (спорные). Доля годных у каждой буквы посчитана на сидах с готовым итогом (parser/map_en2/map_words_en.json — только числа).
Буква b делится надвое: «b+» — выпало слово более частое, чем самое редкое из оставшихся («workwear …» без clothing), «b-» — наоборот («dental …» без implants).

Ответ — словарь {номера пропущенных слов сида: (доля годных, сколько подсказок проверено)}; им пользуется parser/map_queue_en.py (настройка judge).

Файлы фильтров не меняются: их код вызывается только на чтение.
"""
import collections
import gzip
import json
import os
import random
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
_extra = os.environ.get('EN_EXTRA_SITE')
if _extra and os.path.isdir(_extra) and _extra not in sys.path:
    sys.path.append(_extra)

from parser.map_queue_en import plain, stem                                              # noqa: E402

# MAP_WORDS_EN_BUILD = 'map_words_en_0.1'
MAP_WORDS_EN_BUILD = 'map_words_en_0.2'       # любые наборы пропущенных слов (не только одно-два); слои загружаются один раз на процесс
TABLE = os.path.join(ROOT, 'parser', 'map_en2', 'map_words_en.json')


def letters_table(slug=None):
    """буква решения → доля годных; slug — таблица, собранная без этого сида (для честной проверки)."""
    d = json.load(open(TABLE, encoding='utf-8'))
    return (d.get('without') or {}).get(slug) or d['letters']


class Words:
    """Общая часть: подсказки → пропущенные слова сида → средняя доля годных по буквам."""

    def __init__(self, seed, table=None):
        self.W = plain(' '.join(seed.lower().split()))
        self.S = [stem(w) for w in self.W]
        self.T = table or letters_table()
        try:
            from wordfreq import zipf_frequency
            self.Z = [zipf_frequency(w, 'en') for w in self.W]
        except ImportError:                                                              # нет словаря частот — буква b не делится
            self.Z = None
        self.cut, self.L = {}, {}                                                        # подсказка → пропущенные слова; подсказка → буква

    def missing(self, t):
        m = self.cut.get(t)
        if m is None:
            k = {stem(w) for w in plain(t)}
            m = self.cut[t] = tuple(i for i, w in enumerate(self.S) if w not in k)
        return m

    def mark(self, m):
        rest = [self.Z[i] for i in range(len(self.Z)) if i not in m] if self.Z else []
        return '' if not rest else '+' if min(self.Z[i] for i in m) > min(rest) + 1e-9 else '-'

    def share(self, letter, m):
        x = self.T.get(letter + self.mark(m)) if letter == 'b' else None
        return self.T.get(letter, .3) if x is None else x

    def total(self, seen):
        A, N = collections.Counter(), collections.Counter()
        for t in seen:
            m = self.missing(t)
            c = self.L.get(t) if m else None
            if c:
                N[m] += 1
                A[m] += self.share(c, m)
        return {m: (A[m] / N[m], N[m]) for m in N}


class Stored(Words):
    """Буквы берутся из готового итога исследования этого сида — для проверок на сидах, которые фильтры уже видели."""

    def __init__(self, seed, path, table=None):
        super().__init__(seed, table)
        from parser.limit_live_en import norm
        from parser.merge_en import canon
        self.canon, self.D = canon, {}
        with gzip.open(path, 'rt', encoding='utf-8') as f:
            for line in f:
                o = json.loads(line)
                self.D[canon(o['keyword'])] = str(o.get('code') or '?')[:1]
        self.norm = norm

    def __call__(self, seen):
        for t in seen:
            if t not in self.L:
                self.L[t] = self.D.get(self.canon(t), '')
        return self.total(seen)


class Layers(Words):
    """Буквы ставят сами слои L0–L2 на подсказках прогона. Проверяется не больше per подсказок на каждый набор пропущенных слов; считает отдельный поток, отправка его не ждёт."""

    TOOLS = {}                                                         # 0.2: словарь мест и модель векторов — одни на процесс

    def __init__(self, seed, per=60, quals=None, vectors=True, geo=None, table=None, wait=False, sets=16, least=6):
        super().__init__(seed, table)
        self.sets, self.least = sets, least                            # 0.2: сколько самых частых наборов проверять и с какого числа подсказок
        self.seed, self.per, self.quals, self.vectors, self.wait = ' '.join(seed.lower().split()), per, quals, vectors, wait
        self.geo, self.ready, self.busy, self.sec, self.err = geo, None, None, [], ''
        self.rnd = random.Random(0)

    def _tools(self):
        if self.ready is None:
            from parser import l0_run_en as R0, l2_run_en as R2
            C = self.TOOLS
            if self.geo is None and 'geo' not in C:
                C['geo'] = R0.geo_from_geonamescache()[0]
            geo = self.geo if self.geo is not None else C['geo']
            sim = None
            if self.vectors:
                if 'sim' not in C:
                    sim = R2._l15.MiniLMSimilarity()
                    C['sim'] = sim if sim.available() else None
                sim = C['sim']
            self.ready = (R2, geo, R0.parser_qualifiers(), sim)
        return self.ready

    def _judge(self, todo):
        t0 = time.time()
        try:
            R2, geo, quals, sim = self._tools()
            ev = {k: {'band': 'живой', 'f': None, 'mech': 'A', 'parsers': 1, 'sources': 1, 'note': ''} for k in todo}
            self.L.update(R2.chain(self.seed, ev, None, quals, geo, sim=sim, seed_quals=self.quals)[0])
        except Exception as e:                                                           # noqa: BLE001 — текст ошибки может содержать подсказку
            self.err = type(e).__name__
        self.sec.append(round(time.time() - t0, 2))

    def __call__(self, seen):
        have, B = collections.Counter(), collections.defaultdict(list)
        for t in list(seen):
            m = self.missing(t)
            # if m and len(m) <= 2:        (0.1)
            if m and len(m) < len(self.S):
                if t in self.L:
                    have[m] += 1
                else:
                    B[m].append(t)
        todo = []
        top = sorted(B, key=lambda m: (-len(B[m]) - have[m], m))[:self.sets]
        for m, a in B.items():
            if m not in top or len(a) + have[m] < self.least:
                continue
            n = self.per - have[m]
            if n > 0:
                a.sort()
                todo += self.rnd.sample(a, n) if len(a) > n else a
        if todo and (self.busy is None or not self.busy.is_alive()):
            self.busy = threading.Thread(target=self._judge, args=(todo,), daemon=True)
            self.busy.start()
            if self.wait:
                self.busy.join()
        return self.total(list(self.L))


def check(out_base, seeds=None):
    """Насколько живые слои (без справки нейросети и со справкой) повторяют итог фильтров: по сидам с готовым итогом. На экран — только числа."""
    import glob
    per, rows = 60, []
    for f in sorted(glob.glob(os.path.join(out_base, 'n0-*', 'result.jsonl.gz')) + glob.glob(os.path.join(out_base, 'w[89]-*', 'result.jsonl.gz'))):
        tag, slug = os.path.basename(os.path.dirname(f)).split('-', 1)
        if tag == 'w8' and os.path.isfile(os.path.join(out_base, f'w9-{slug}', 'result.jsonl.gz')):
            continue
        cpath = os.path.join(out_base, 'cards', slug + '.json')
        card = json.load(open(cpath, encoding='utf-8')) if os.path.isfile(cpath) else {}
        seed = card.get('seed') or slug.replace('-', ' ')
        if seeds and slug not in seeds:
            continue
        D = {}
        with gzip.open(f, 'rt', encoding='utf-8') as g:
            for line in g:
                o = json.loads(line)
                D[o['keyword']] = (str(o.get('code') or '?')[:1], o.get('label') == 'VALID')
        out = {}
        for name, kw in (('слои', {}), ('слои и справка', {'quals': list(card.get('qualifiers') or []) or None})):
            J = Layers(seed, per=per, table=letters_table(slug), wait=True, **kw)
            out[name], out[name + ' с'] = J(D), J.sec
            if J.err:
                print(f'{slug}: ошибка {J.err}', flush=True)
        B, K = collections.defaultdict(list), Words(seed)
        for t, (c, y) in D.items():
            m = K.missing(t)
            if m and len(m) <= 2:
                B[m].append(y)
        line = []
        for m, y in sorted(B.items(), key=lambda z: -len(z[1]))[:9]:
            if len(y) < 8:
                continue
            p, q, real = out['слои'].get(m, (None,))[0], out['слои и справка'].get(m, (None,))[0], sum(y) / len(y)
            line.append(f"{'+'.join(map(str, m))}: {p if p is None else round(p, 2)} / {q if q is None else round(q, 2)} / {real:.2f} ({len(y)})")
            if p is not None and q is not None:
                rows.append((p, q, real, len(m)))
        print(f"{slug} (слов {len(K.W)}): {out['слои с']} с, {out['слои и справка с']} с | слои / со справкой / итог фильтров (ключей): " + '; '.join(line), flush=True)
    for name, i in (('слои', 0), ('слои и справка', 1)):
        for one in (True, False):
            R = [r for r in rows if not one or r[3] == 1]
            ok = sum((r[i] >= .5) == (r[2] >= .5) for r in R)
            good, bad = [r[i] for r in R if r[2] >= .5], [r[i] for r in R if r[2] < .5]
            auc = sum((a > b) + .5 * (a == b) for a in good for b in bad) / max(1, len(good) * len(bad))
            print(f"{name}, {'одно слово' if one else 'одно и два слова'}: наборов {len(R)}, верно {ok}, AUC {auc:.3f}", flush=True)
    return 0


if __name__ == '__main__':
    import argparse
    import logging
    import warnings
    warnings.filterwarnings('ignore')
    logging.disable(logging.CRITICAL)
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--seeds', default='')
    a = ap.parse_args()
    try:
        code = check(a.out_base, [x for x in a.seeds.split(',') if x])
    except Exception as e:                                                               # noqa: BLE001 — текст ошибки может содержать ключ, журнал открытый
        tb, where = e.__traceback__, ''
        while tb is not None:
            where += f' {os.path.basename(tb.tb_frame.f_code.co_filename)}:{tb.tb_lineno}'; tb = tb.tb_next
        print(f'ошибка {type(e).__name__} в{where}', flush=True); code = 1
    raise SystemExit(code)
