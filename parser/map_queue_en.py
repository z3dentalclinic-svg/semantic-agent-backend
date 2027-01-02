"""
Map Queue EN v0.1 — ОПЫТНАЯ очередь новой карты EN (передача «пересборка карты EN без подгонки», 01.01.2027). В сервис и в тестовый парсер не встроена.

Из чего складывается прогон на 3 000 запросов — всё соревнуется за место в одном лимите, вперёд идёт то, от чего ждём больше чистых ключей:
  1. запросы карты — связки и таблицы, как раньше (parser/request_queue_en.py);
  2. деление полных ответов следующей буквой (parser/limit_mix_en.py, v0.4 соседнего чата);
  3. другая форма сида («delivery services» рядом с «delivery service») — форма берётся из подсказок, буквы перебираются на ней, как на самом сиде;
  4. сид без одного или двух соседних слов: буква ставится на место слова («car r| no deposit»), перед и после остатка. На узких сидах карта теряет почти только ключи,
     где одного-двух слов сида нет, а мест для них в ней не было;
  5. цифры: деление v0.4 знает только буквы, поэтому ключи с цифрами («iphone 13 pro max repair») находятся хуже остальных. Цифра продолжает начало, если такое
     продолжение уже встречалось в подсказках.
Слова из подсказок в запросы не подставляются («дерево слов» Andrew отклонил), только буквы и формы слов самого сида.

Что учится по ходу прогона: отдача каждой связки, корзины деления и каждого места из п. 3–4. Новая подсказка считается не за единицу, а с весом вида: сид целиком — дороже,
без слова сида — дешевле (таблица одна для всех сидов, parser/map_rules_en2.json). Поэтому место, которое приносит много мусора, само уходит в конец.
"""
import collections
import heapq
import re
from types import SimpleNamespace

import numpy as np

from parser.limit_live_en import ABC, FULL, norm
from parser.limit_mix_en import DEEP, VALUE, YIELD, MixQueue
from parser.request_queue_en import BROKEN, Request, RequestQueue

MAP_QUEUE_EN_BUILD = 'map_queue_en_0.1'
DIG = '0123456789'
END = ('ings', 'ing', 'ers', 'er', 'ies', 'es', 'ed', 's', 'y', 'e')
KINDS = {'целиком': 1.0, 'до': 1.0, 'после': .5, 'до и после': .5, 'форма': 1.0, 'по порядку': .5, 'другой порядок': .33, 'без слова': .25, 'без двух': .03}
# место → (ожидание на первый запрос в тех же единицах, что у карты; множитель)
ARMS = {'форма перед': (6., 1.), 'форма после': (6., 1.), 'форма внутри': (4., 1.),
        'слово 1': (1.5, 1.), 'перед 1': (1., 1.), 'после 1': (1., 1.), 'внутри 1': (.7, 1.),
        'слово 2': (.7, 1.), 'перед 2': (.5, 1.), 'после 2': (.5, 1.)}


def stem(w):
    w = re.sub(r"['’]", '', w)
    for e in END:
        if w.endswith(e) and len(w) - len(e) >= 3:
            return w[:-len(e)]
    return w


def plain(t):
    return re.sub(r"['’]", '', t).replace('-', ' ').split()


class Forms:
    """Другие формы сида среди подсказок: слова сида подряд, хотя бы одно — с другим окончанием. Подсказка на запрос, где эта форма уже набрана нами, не в счёт."""

    def __init__(self, seed):
        self.W = norm(seed).split()
        self.S, self.n = [stem(w) for w in self.W], len(self.W)
        self.texts = collections.defaultdict(set)

    def add(self, query, texts):
        q = None
        for t in texts:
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


class Arm:
    """Место перебора букв: что набрано до буквы, что справа; сколько спрошено и что принесло."""
    __slots__ = ('name', 'type', 'pre', 'right', 'todo', 's', 'n', 'prior', 'k', 'cut')

    def __init__(self, name, type_, pre, right, prior, k, cut=()):
        self.name, self.type, self.pre, self.right, self.prior, self.k, self.cut = name, type_, pre, right, prior, k, cut
        self.todo, self.s, self.n = [], 0., 0


class MapQueue(MixQueue):
    """Интерфейс как у RequestQueue: next_batch, on_response, on_lost, already_sent. marks в on_response — метки Google у подсказок (если есть)."""
    opts = {}
    base_opts = {**DEEP, 'purity': True, 'kinds': KINDS, 'arms': ARMS, 'kappa_arm': 3., 'arm_batch': 3, 'forms_at': 600, 'forms_top': 2, 'forms_least': 5, 'drops_at': 300,
                 'drop_from': 2, 'pair_from': 4, 'split_arms': True, 'digits': True, 'digit_n': 20., 'digit_first': 300., 'digit_depth': .8, 'norm_n': 300, 'split': True, 'kappa_pure': 20.,
                 'first_yield': 12., 'kappa_all': 10., 'forget_split': (1., 1., 1.), 'drop_split': 1., 'share0': .2, 'share_pow': 1., 'share_cap': 3., 'share_kind': True, 'share_min': .01,
                 'tags': {}, 'tag_mean': 1.}                            # метка Google → во сколько раз чаще такая подсказка оказывается чистой (пусто — метки не смотрим)

    def __init__(self, seed, requests, tables, rules, limit=3000):
        super().__init__(seed, requests, tables, rules, limit)
        self.o = {**self.base_opts, **self.opts}
        self.W1 = plain(self.sd)                                       # слова сида для сверки вида: без апострофов, дефис — пробел
        self.S2, self.n_w = [stem(w) for w in self.W1], len(self.W1)
        self.skip = set(self.W)
        self.F, self.forms, self.drops, self.arms = Forms(self.sd), None, False, {}
        self.o['by_depth'] = list(self.o['by_depth'])[:3] + [self.o['digit_depth']]
        self.wk = {}                                                   # подсказка → вес вида
        self.all_s = self.all_e = 0.                                   # всё деление вместе: сколько принесло и сколько ждали
        self.lack, self.lack_n = collections.Counter(), 0              # подсказки на целый сид: каких слов сида в них нет
        self.w_sum = self.w_cnt = 0.                                   # средний вес новых подсказок карты в начале прогона: он принимается за единицу
        self.pw, self.pn = np.zeros(len(self.got[1])), np.zeros(len(self.got[1]))

    # ── вес новой подсказки ──
    def look(self, t):
        """→ (вид подсказки относительно сида, номера слов сида, которых в ней нет)"""
        w, W, n = plain(t), self.W1, self.n_w
        for i in range(len(w) - n + 1):
            if w[i:i + n] == W:
                return (('до и после' if i + n < len(w) else 'до') if i else ('после' if n < len(w) else 'целиком')), ()
        s, S = [stem(x) for x in w], self.S2
        for i in range(len(s) - n + 1):
            if s[i:i + n] == S:
                return 'форма', ()
        miss = tuple(i for i, x in enumerate(S) if x not in s)
        if miss:
            return ('без слова' if len(miss) == 1 else 'без двух'), miss
        j = 0
        for x in s:
            if j < n and x == S[j]:
                j += 1
        return ('по порядку' if j == n else 'другой порядок'), ()

    def kind(self, t):
        return self.look(t)[0]

    def share(self, cut):
        """Какая доля подсказок на целый сид обходится без этих слов: так видно, какое слово можно выбросить."""
        return self.lack.get(cut, 0) / (self.lack_n + 20.)

    def _gain(self, cut):
        """Поправка на долю: 1 — у слова с долей share0."""
        return min(self.o['share_cap'], (self.share(cut) / self.o['share0'] + .01) ** self.o['share_pow'])

    def weight(self, t, mark=''):
        if not self.o['purity']:
            return 1.
        x = self.wk.get(t)
        if x is None:
            z, miss = self.look(t)
            x = self.o['kinds'][z]
            if miss and self.o['share_kind']:
                x = min(1., x * self._gain(miss))
            g = self.o['tags']
            if g and mark:
                for y in mark.split('.'):
                    x *= g.get(y, 1.)
                x /= self.o['tag_mean']
            self.wk[t] = x
        return x

    def unit(self):
        """Сколько стоит средняя новая подсказка карты в начале прогона."""
        return (self.w_sum + 20 * .5) / (self.w_cnt + 20) if self.o['purity'] else 1.

    # ── что известно по подсказкам прогона ──
    def _learn(self, texts, marks=None):
        """→ сумма весов новых подсказок; начала слов запоминаются, как в MixQueue, слова форм сида тоже не в счёт."""
        mk = dict(zip(map(norm, texts), marks)) if marks else {}
        new = {norm(t) for t in texts} - self.seen
        self.seen |= new
        W, n, live, by_key, skip, y = self.W, len(self.W), self.live, self.by_key, self.skip, 0.
        for t in new:
            y += self.weight(t, mk.get(t, ''))
            w, at = t.split(), -1
            for i in range(len(w) - n + 1):
                if w[i:i + n] == W:
                    at = i; break
            for i in range(len(w)):
                if w[i] in skip:
                    continue
                s = ' '.join(w[i:min(i + 4, at) if at > i else i + 4])
                live[s[:1]] += 1
                for m in range(2, min(len(s), 24) + 1):
                    x = s[:m]
                    live[x] += 1
                    if x in by_key:
                        self._touch(x)
        return y / self.unit()

    # ── цифры ──
    @staticmethod
    def _depth(key):
        """0 — до трёх букв, 1 — четыре, 2 — дальше, 3 — в начале есть цифра."""
        return 3 if any(c.isdigit() for c in key) else min(2, max(0, len(key) - 3))

    def _score(self, k):
        """У начала с цифрой нет строки в таблице начал слов: оценка — сколько раз оно уже встретилось."""
        key = self.cand[k][0]
        return self.o['digit_n'] * (1 + self.live[key]) if any(c.isdigit() for c in key) else super()._score(k)

    def _add(self, left, right, key, place, parent=None):
        k = (left, right)
        if k not in self.asked and k not in self.cand:
            self.cand[k] = (key, place, parent)
            self.by_key[key].append(k)
            self._put(k)

    def _open_digits(self, left, right, texts, pre, place):
        """Продолжения с цифрой, которые уже встречались; после одной цифры карта дальше не идёт — там нужны и буквы."""
        rel, t, live = left[len(pre):], [norm(x) for x in texts], self.live
        xs = [left + d for d in DIG] + [f'{left.rstrip()} {d}' for d in DIG]
        if len(rel) == 1 and rel in DIG:
            xs += [left + c for c in ABC] + [f'{left} {c}' for c in ABC]
        for x in xs:
            if live[x[len(pre):]] > 0 or any(y.startswith(x) for y in t):
                self._add(x, right, x[len(pre):], place)

    # ── новые места ──
    def _arm(self, name, type_, pre, right, cut=()):
        p, k = self.o['arms'].get(type_, (0., 0.))
        if p > 0 and k > 0 and name not in self.arms:
            a = self.arms[name] = Arm(name, type_, pre, right, p, k, cut)
            a.todo = list(ABC) + [d for d in DIG if self.o['digits'] and self.live[d] >= 3]
            if self.o['split_arms']:
                self.pl.append((pre, right, name))

    def _add_forms(self):
        self.forms = self.F.best(self.o['forms_top'], self.o['forms_least'])
        for f, _n in self.forms:
            w = f.split()
            self.skip |= set(w)
            self._arm(f'{f}|перед', 'форма перед', '', f)
            self._arm(f'{f}|после', 'форма после', f + ' ', '')
            for g in range(1, len(w)):
                self._arm(f'{f}|{g}', 'форма внутри', ' '.join(w[:g]) + ' ', ' '.join(w[g:]))

    def _add_drops(self):
        self.drops, W, n = True, self.W, len(self.W)
        for m in (1, 2):
            if n < self.o['drop_from' if m == 1 else 'pair_from']:
                continue
            for i in range(n - m + 1):
                d = W[:i] + W[i + m:]
                for p in range(len(d) + 1):
                    t = 'слово' if p == i else 'перед' if p == 0 else 'после' if p == len(d) else 'внутри'
                    self._arm(f'без {i + 1}+{m}|{p}', f'{t} {m}', ' '.join(d[:p]) + (' ' if p else ''), ' '.join(d[p:]), tuple(range(i, i + m)))

    def _prior(self, a):
        """Ожидание места: у места без слова — по доле подсказок, которые обходятся без этого слова."""
        return a.prior * (self._gain(a.cut) if a.cut else 1.)

    def _arm_hope(self, a):
        k = self.o['kappa_arm']
        if a.cut and self.share(a.cut) < self.o['share_min']:
            return 0.
        return a.k * (a.s + k * self._prior(a)) / (a.n + k)

    def _letter(self, a):
        """Лучшая из неспрошенных букв места: частота буквы у начал слов × сколько раз она уже встречалась."""
        n0 = self.o['digit_first']
        return max(a.todo, key=lambda c: (self.N.get(c, n0 if c in DIG else 0) * (1 + self.live[c]), c))

    def _place_of(self, left, right):
        for pre, r, place in self.pl:
            if r == right and left.startswith(pre) and len(left) - len(pre) >= 1:
                return pre, place
        return None

    def _open(self, left, right, texts, score=None, place=None):
        """Полный ответ — поставить в кандидаты его деление. У новых мест делится и ответ на одну букву."""
        if not self.o['split'] or len(texts) < FULL or len(left) > self.o['depth_chars'] or (score is not None and not self.o['deep']):
            return
        if place is None:
            z = self._place_of(left, right)
            if z is None:
                return
            pre, place = z
        else:
            pre = self.arms[place].pre
        rel = left[len(pre):]
        if self.o['digits']:
            self._open_digits(left, right, texts, pre, place)
        if len(rel) == 1:
            if place in self.arms and rel not in DIG:                   # у мест самого сида пары букв есть в карте
                for c in ABC:
                    self._add(left + c, right, rel + c, place)
            return
        for x in self.L.kids(left, texts, pre=pre, stop=right.split()[0] if right else ''):
            k, key = (x, right), x[len(pre):]
            if k in self.asked or k in self.cand:
                continue
            if score is None and len(key) == 3 and ' ' not in key:
                parent = None
            elif self.o['deep']:
                parent = (rel, score if score is not None else self.N.get(rel, 0) * (1 + self.live[rel]) / 4)
            else:
                continue
            self._add(x, right, key, place, parent)

    def _hope(self, cls):
        o, (place, b, d) = self.o, cls
        a = self.arms.get(place)
        v = VALUE[b] if o['purity'] else 1.
        y0 = YIELD[b] * v * o['by_depth'][d]
        kp = o['kappa_place'] * YIELD[5] * (VALUE[5] if o['purity'] else 1.)
        s0, e0 = self.by_place[place]
        # start = o['start'] if a is None else min(o['start'], self._prior(a) / YIELD[5])
        # новое место начинает не с общей нижней оценки, а с того, что деление уже показало на этом сиде: иначе первое удачное место забирает весь лимит
        kg = o['kappa_all'] * YIELD[5]
        start = (self.all_s + kg * o['start']) / (self.all_e + kg)
        if a is not None:
            start = min(start, self._prior(a) / YIELD[5])
        rate = (s0 + kp * start) / (e0 + kp)
        s, n = self.by_bin[cls]
        h = o['weight'] * o['block'] * (s + o['kappa'] * y0 * rate) / (n + o['kappa'])
        return h * (o['by_place'].get(place, 1.) if a is None else a.k * (o['drop_split'] if a.cut else 1.)) * (1. if o['purity'] else VALUE[b])

    # ── очередь ──
    def next_batch(self, k=None, agents=None):
        want = min(k or self.p['batch'], self.limit - len(self.order))
        if want <= 0:
            return []
        o, sent = self.o, len(self.order)
        if self.forms is None and sent >= o['forms_at']:
            self._add_forms()
        if not self.drops and sent >= o['drops_at']:
            self._add_drops()
        v = self.scores()
        top = sorted(heapq.nlargest(want, v[v > 0].tolist()), reverse=True)
        kids = self._best(want) if o['split'] else []
        arms = sorted(((self._arm_hope(a), a.name) for a in self.arms.values() if a.todo), reverse=True)
        arms = [x for x in arms for _ in range(min(o['arm_batch'], len(self.arms[x[1]].todo)))][:want]
        i = j = m = 0
        val = lambda z, t: (z[t] if not isinstance(z[t], tuple) else z[t][0]) if t < len(z) else -1.
        while i + j + m < want:
            a, b, c = val(top, i), val(kids, j), val(arms, m)
            if max(a, b, c) <= 0:
                break
            if c > a and c > b:
                m += 1
            elif b >= a:
                j += 1
            else:
                i += 1
        out = super(MixQueue, self).next_batch(i, agents) if i else []
        for _h, c in kids[:j]:
            out.append(self._kid(c))
        for _h, name in arms[:m]:
            r = self._arm_request(self.arms[name])
            if r is not None:
                out.append(r)
        if not out and m and any(a.todo for a in self.arms.values()):       # все выбранные буквы уже уходили из карты — пробуем ещё раз
            return self.next_batch(k, agents)
        return out

    def _kid(self, c):
        s = self._score(c)
        key, place, _parent = self.cand.pop(c)
        self.asked.add(c)
        left, right = c
        q = f'{left} {right}' if right else left
        kind = 'prefix' if left == key else 'suffix' if not right else 'infix'
        r = Request(kind, 'chrome', 'PDEEP', f'деление\tchrome\tPDEEP\t{place}\tafter', f'{place}|{self._bin(s)}|{s:.1f}|{len(key)}', left, q, len(left),
                    source=SimpleNamespace(query=q, cp_override=len(left), extra_params=None, right=right, cls=(place, self._bin(s), self._depth(key)), score=s))
        self.order.append(-2)
        self.used['деление' if place not in self.arms else 'деление: ' + self.arms[place].type] += 1
        return r

    def _arm_request(self, a):
        """Следующая буква места; если такой запрос уже ушёл из карты — следующая за ней."""
        while a.todo:
            c = self._letter(a)
            a.todo.remove(c)
            left, right = a.pre + c, a.right
            q = f'{left} {right}' if right else left
            i = self.index.get(('chrome', q, len(left), ''))
            if i is None:
                break
            if not self.sent[i]:
                self.sent[i] = True
                break
        else:
            return None
        a.n += 1
        r = Request('prefix' if not a.pre else 'suffix' if not right else 'infix', 'chrome', 'PARM', f'место\tchrome\tPARM\t{a.type}\tafter', a.name, left, q, len(left),
                    source=SimpleNamespace(query=q, cp_override=len(left), extra_params=None, right=right, arm=a.name))
        self.order.append(-3)
        self.used[a.type] += 1
        return r

    def on_response(self, r, suggestions, marks=None):
        self.F.add(r.text, [norm(t) for t in suggestions])
        if r.block == 'PARM':
            a = self.arms[r.source.arm]
            y = self._learn(suggestions, marks)
            self.known.update(suggestions)
            a.s += y
            z = self.by_place[a.name]
            # z[0] += y; z[1] += YIELD[5] * (VALUE[5] if self.o['purity'] else 1.)          # одна буква даёт вдвое больше пары: с этой строкой форма сида забирала всё деление
            z[0] += y; z[1] += self.o['first_yield']
            self._open(r.value, r.source.right, suggestions, place=a.name)
            return y
        if r.block == 'PDEEP':
            y, s = self._learn(suggestions, marks), r.source
            self.known.update(suggestions)
            # лучшие начала уходят первыми, поэтому важна недавняя отдача, а не средняя с начала прогона: старое постепенно забывается
            fb, fp, fa = self.o['forget_split']
            z = self.by_bin[s.cls]
            z[0] = z[0] * fb + y; z[1] = z[1] * fb + 1
            z = self.by_place[s.cls[0]]
            e = YIELD[s.cls[1]] * self.o['by_depth'][s.cls[2]] * (VALUE[s.cls[1]] if self.o['purity'] else 1.)
            z[0] = z[0] * fp + y; z[1] = z[1] * fp + e
            self.all_s = self.all_s * fa + y; self.all_e = self.all_e * fa + e
            self._open(r.value, s.right, suggestions, max(s.score, 1.0))
            return y
        y = self._base_response(r, suggestions, marks)
        self._learn(suggestions, marks)
        if r.agent == 'chrome' and not r.extra and r.cursor > 0 and len(suggestions) >= FULL:
            self._open(r.text[:r.cursor], r.text[r.cursor:].strip(), suggestions)
        return y

    def _base_response(self, r, suggestions, marks=None):
        """Ответ на запрос карты: порядок внутри карты учится на числе новых подсказок, как и раньше; рядом копится, какого они вида, — по связкам."""
        new = [t for t in dict.fromkeys(suggestions) if t not in self.known]
        if not r.block.startswith(BROKEN):                             # сид набран целиком
            for t in new:
                self.lack_n += 1
                miss = self.look(norm(t))[1]
                if miss:
                    self.lack[miss] += 1
        y = RequestQueue.on_response(self, r, suggestions)
        if new and self.o['purity']:
            mk = dict(zip(suggestions, marks)) if marks else {}
            w = sum(self.weight(norm(t), mk.get(t, '')) for t in new)
            if self.w_cnt < self.o['norm_n'] * 5:
                self.w_sum += w; self.w_cnt += len(new)
            g = self.G[1][r.i]
            self.pw[g] += w; self.pn[g] += len(new)
            return w / self.unit()
        return y

    def scores(self):
        """Ожидание карты в одних единицах с делением и новыми местами: новые подсказки × их средний вес (по связке, к началу прогона)."""
        v = super().scores()
        if self.o['purity'] and self.w_cnt:
            k = self.o['kappa_pure']
            v = np.where(v > 0, v * ((self.pw / self.unit() + k) / (self.pn + k))[self.G[1]], v)
        return v
