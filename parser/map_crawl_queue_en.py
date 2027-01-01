"""
Map Crawl Queue EN v0.3 — очередь ночного сбора обучающих ответов (parser/map_crawl_en.py): опытная очередь «карта + деление полных ответов» (limit_mix_en.MixQueue)
плюс два новых места для перебора. Карта, генераторы, парсеры и сервис не меняются.

  • Другая форма сида. «delivery services» рядом с «delivery service», «dental implant» рядом с «dental implants»: на широких сидах карта теряет такие ключи чаще
    всего, а пар букв на изменённой форме в ней нет. Формы берутся из подсказок самого сида: те же слова подряд, но с другим окончанием (по основам слов); не больше
    двух самых частых. На них — буквы, пары и деление, как на самом сиде.
  • Сид без одного слова (от трёх слов): «passat battery» рядом с «volkswagen passat battery», только одна буква перед и после. Это замер, а не правило: стоит ли
    такое место запросов, решится по ответам.
    v0.2: буква ставится во все места сида без слова, в том числе на место самого слова («car r| no deposit»), и для сидов из двух слов тоже. На узких сидах карта теряет
    почти только ключи без одного-двух слов сида (car rental no deposit, passat b5 battery), а мест для них в ней нет. От четырёх слов — ещё и без двух
    соседних слов. Полный ответ, где остальные слова сида на месте,
    делится ещё одной буквой — не больше cap2 запросов на сид.
  • v0.3, цифры. Деление v0.4 знает только буквы, поэтому ключи с цифрами (iphone 13 pro max repair, passat b5 battery) карта находит заметно хуже остальных. Цифра
    продолжает начало, если такое продолжение уже встречалось в подсказках; после одной цифры делится и ответ на неё одну (пар «цифра + цифра» в карте почти нет).
    У другой формы сида перебираются и места внутри («iphone 1| repairs»).
Слова из подсказок целиком не подставляются («дерево слов» Andrew отклонил).
"""
import collections
import re
from types import SimpleNamespace

from parser.limit_live_en import ABC, norm
from parser.limit_mix_en import FULL, MixQueue
from parser.request_queue_en import Request

# MAP_CRAWL_QUEUE_EN_BUILD = 'map_crawl_queue_en_0.1'
# MAP_CRAWL_QUEUE_EN_BUILD = 'map_crawl_queue_en_0.2'
MAP_CRAWL_QUEUE_EN_BUILD = 'map_crawl_queue_en_0.3'
DIG = '0123456789'
END = ('ings', 'ing', 'ers', 'er', 'ies', 'es', 'ed', 's', 'y', 'e')
# FORM_PLACES = ('перед формой', 'после формы')                                              (0.2)
FORM_PLACES = ('перед формой', 'после формы', 'внутри формы')


def stem(w):
    w = re.sub(r"['’]", '', w)
    for e in END:
        if w.endswith(e) and len(w) - len(e) >= 3:
            return w[:-len(e)]
    return w


class Forms:
    """Другие формы сида среди подсказок: слова сида подряд, хотя бы одно — с другим окончанием. Подсказка на запрос, где эта форма уже набрана нами, не в счёт:
    на сломанный сид Google просто дописывает то, что набрано."""

    def __init__(self, seed):
        self.W = norm(seed).split()
        self.S, self.n = [stem(w) for w in self.W], len(self.W)
        self.texts = collections.defaultdict(set)

    def add(self, query, suggestions):
        q = None
        for t in suggestions:
            t = norm(t)
            w = t.split()
            for i in range(len(w) - self.n + 1):
                x = w[i:i + self.n]
                if x != self.W and [stem(y) for y in x] == self.S:
                    f = ' '.join(x)
                    q = norm(query) if q is None else q
                    if f not in q:
                        self.texts[f].add(t)

    def best(self, top=2, least=5):
        """→ [(форма, сколько подсказок)] по убыванию; апостроф другой формой не считается."""
        same = lambda a: re.sub(r"['’]", '', a)
        out, seen = [], {same(' '.join(self.W))}
        for f, t in sorted(self.texts.items(), key=lambda z: (-len(z[1]), z[0])):
            if len(t) >= least and same(f) not in seen:
                seen.add(same(f))
                out.append((f, len(t)))
        return out[:top]


class CrawlQueue(MixQueue):
    forms_at, drop_at, max_forms = 1500, 1500, 2
    cap2, kids2, good2 = 2500, 12, 5                        # деление на сиде без слова: запросов на сид, букв на ответ, подсказок с остальными словами сида

    def __init__(self, *a, **k):
        super().__init__(*a, **k)
        self.o['by_place'] = {**self.o['by_place'], **{p: 1.0 for p in FORM_PLACES}}
        self.o['by_depth'] = list(self.o['by_depth']) + [0.8]                            # 0.3: у начал с цифрами своя строка отдачи
        self.forms, self.extra, self.skip, self.ready = None, [], set(self.W), False
        self.drop_sent, self.left2 = set(), self.cap2
        self.first = collections.Counter()                                               # 0.3: с какого знака начинаются слова подсказок
        self.F = Forms(self.sd)

    def _learn(self, texts):
        """Как в MixQueue, но слова другой формы сида тоже не считаются началом новых слов."""
        new = {norm(t) for t in texts} - self.seen
        self.seen |= new
        W, n, live, by_key, skip = self.W, len(self.W), self.live, self.by_key, self.skip
        for t in new:
            w, at = t.split(), -1
            for i in range(len(w) - n + 1):
                if w[i:i + n] == W:
                    at = i; break
            for i in range(len(w)):
                if w[i] in skip:
                    continue
                s = ' '.join(w[i:min(i + 4, at) if at > i else i + 4])
                self.first[s[:1]] += 1
                for m in range(2, min(len(s), 24) + 1):
                    x = s[:m]
                    live[x] += 1
                    if x in by_key:
                        self._touch(x)
        return len(new)

    # ── цифры (0.3) ──
    @staticmethod
    def _depth(key):
        """0 — до трёх букв, 1 — четыре, 2 — дальше, 3 — в начале есть цифра."""
        return 3 if any(c.isdigit() for c in key) else min(2, max(0, len(key) - 3))

    def _score(self, k):
        """У начала с цифрой нет строки в таблице начал слов: оценка — сколько раз оно уже встретилось."""
        key = self.cand[k][0]
        return 20 * (1 + self.live[key]) if any(c.isdigit() for c in key) else super()._score(k)

    def _open_digits(self, left, right, texts):
        if len(texts) < FULL or len(left) > self.o['depth_chars']:
            return
        for pre, r, place in self.pl:
            if r == right and left.startswith(pre) and len(left) - len(pre) >= 1:
                break
        else:
            return
        rel, t = left[len(pre):], [norm(x) for x in texts]
        one = len(rel) == 1 and rel in DIG                                               # после одной цифры карта дальше не идёт: нужны и буквы
        for x in [left + d for d in DIG] + [f'{left.rstrip()} {d}' for d in DIG] + ([left + c for c in ABC] + [f'{left} {c}' for c in ABC] if one else []):
            if self.live[x[len(pre):]] > 0 or any(y.startswith(x) for y in t):
                self._root(x, right, x[len(pre):], place)

    def _root(self, left, right, key, place):
        k = (left, right)
        if k not in self.asked and k not in self.cand:
            self.cand[k] = (key, place, None)
            self.by_key[key].append(k)
            self._put(k)

    def _add_forms(self):
        self.forms = self.F.best(self.max_forms)
        for f, _n in self.forms:
            self.skip |= set(f.split())
            w = f.split()
            inside = [(' '.join(w[:g]) + ' ', ' '.join(w[g:])) for g in range(1, len(w))]  # 0.3
            self.pl += [('', f, 'перед формой'), (f + ' ', '', 'после формы')] + [(a, b, 'внутри формы') for a, b in inside]
            for c in ABC + DIG:
                self._root(c, f, c, 'перед формой')
                self._root(f'{f} {c}', '', c, 'после формы')
                for a, b in inside:
                    self._root(a + c, b, c, 'внутри формы')

    # def _add_drops(self):                                                                 (0.1)
    #     if len(self.W) >= 3:
    #         for i in range(len(self.W)):
    #             r = ' '.join(self.W[:i] + self.W[i + 1:])
    #             self.extra += [(c, r, f'без слова {i + 1}: перед') for c in ABC] + [(f'{r} {c}', '', f'без слова {i + 1}: после') for c in ABC]
    #     self.ready = True
    def _add_drops(self):
        """Сид без одного слова: по одной букве во все места; от четырёх слов — ещё без двух соседних (буква на их месте, перед и после).
        Имя места: номера убранных слов | номер места | длина начала."""
        n = len(self.W)
        cuts = [(i, 1, None) for i in range(n if n >= 2 else 0)] + [(i, 2, {0, i, n - 2}) for i in range(n - 1 if n >= 4 else 0)]
        signs = ABC + ''.join(d for d in DIG if self.first[d] >= 3)                       # 0.3: цифры — если слова с них в подсказках уже начинались
        for i, m, only in cuts:
            d = self.W[:i] + self.W[i + m:]
            for p in range(len(d) + 1):
                if only is not None and p not in only:
                    continue
                # for c in ABC:                                                            (0.2)
                for c in signs:
                    left, right = ' '.join(d[:p] + [c]), ' '.join(d[p:])
                    if (left, right) not in self.drop_sent:
                        self.drop_sent.add((left, right))
                        self.extra.append((left, right, f"{'-'.join(str(j + 1) for j in range(i, i + m))}|{p}|1"))
        self.ready = True

    def _split_drop(self, r, suggestions):
        """Полный ответ на сиде без слова: если остальные слова сида в подсказках на месте — ещё одна буква."""
        cut, p, m = r.raw.split('|')
        if m != '1' or len(suggestions) < FULL or self.left2 <= 0:
            return
        gone = {int(x) - 1 for x in cut.split('-')}
        d = {stem(w) for j, w in enumerate(self.W) if j not in gone}
        t = [norm(x) for x in suggestions]
        if sum(d <= {stem(w) for w in x.split()} for x in t) < self.good2:
            return
        c = r.value[-1]
        score = lambda y: self.N.get(c + y, 0) * (1 + self.live[c + y])
        # for y in sorted(ABC, key=lambda y: (-score(y), y))[:self.kids2]:                   (0.2)
        more = [y for y in DIG if self.live[c + y] > 0 or any(x.startswith(r.value + y) for x in t)]
        for y in more + sorted(ABC, key=lambda y: (-score(y), y))[:self.kids2 if c not in DIG else 4]:
            k = (r.value + y, r.source.right)
            if self.left2 > 0 and k not in self.drop_sent:
                self.drop_sent.add(k)
                self.left2 -= 1
                self.extra.append((k[0], k[1], f'{cut}|{p}|2'))

    def _open(self, left, right, texts, score=None):
        """У другой формы сида делится и ответ на одну букву: пар для неё в карте нет."""
        self._open_digits(left, right, texts)
        if len(texts) >= FULL and len(left) <= self.o['depth_chars']:
            for pre, r, place in self.pl:
                if place in FORM_PLACES and r == right and left.startswith(pre) and len(left) - len(pre) == 1:
                    for c in ABC:
                        self._root(left + c, right, left[len(pre):] + c, place)
                    return
        super()._open(left, right, texts, score)

    def next_batch(self, k=None, agents=None):
        if self.forms is None and len(self.order) >= self.forms_at:
            self._add_forms()
        if not self.ready and len(self.order) >= self.drop_at:
            self._add_drops()
        want = min(k or self.p['batch'], self.limit - len(self.order))
        if self.extra and want > 0:
            take, self.extra = self.extra[:want], self.extra[want:]
            out = []
            for left, right, name in take:
                q = f'{left} {right}' if right else left
                r = Request('prefix' if right else 'suffix', 'chrome', 'PDROP', f'замер\tchrome\tPDROP\t{name.rsplit("|", 1)[0]}\tafter', name, left, q, len(left),
                            source=SimpleNamespace(query=q, cp_override=len(left), extra_params=None, right=right, cls=None, score=0))
                self.order.append(-2)
                out.append(r)
            return out
        return super().next_batch(k, agents)

    def on_response(self, r, suggestions):
        self.F.add(r.text, suggestions)
        if r.block == 'PDROP':
            new = self._learn(suggestions)
            self.known.update(suggestions)
            self._split_drop(r, suggestions)
            return new
        return super().on_response(r, suggestions)
