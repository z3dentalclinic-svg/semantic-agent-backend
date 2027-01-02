"""
Map Queue EN v0.7 — очередь новой карты EN (передача «пересборка карты EN без подгонки», 01.01.2027). Встроена в тестовый парсер (parser/test_parser_en.py 0.2); в сервис не встроена.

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

0.2 (02.01.2027, 05:30): ветки по фильтрам. Очередь сама не знает, какое слово сида можно выбросить: на «best pizza london» две трети запросов уходили в ключи без london или без
     pizza, которые фильтры режут. Настройка judge — функция «подсказки прогона → {номера пропущенных слов: (доля годных, сколько проверено)}» (parser/map_words_en.py: бесплатные
     слои фильтров). От неё зависят вес подсказки без слова сида, ожидание места и деление на нём. Нет judge — всё как в 0.1.
0.3 (02.01.2027, 06:25): «свободные места». Известные подсказки, которые подходят под начало, займут первые места ответа, и нового придёт не больше, чем останется. Прежняя оценка деления
     («таблица × сколько раз начало встречалось») ставила такие занятые начала вперёд и с числом новых подсказок не была связана. Теперь ожидание = отдача места × таблица множителей
     (настройка free, подобрана на 34 тысячах живых делений 20 сидов). Нет free — оценка делений как в 0.1.
     Живое сравнение f2 (07:00, семь новых сидов): 0.2 — 72,1% пула за 4 000, 0.3 — 71,2%. 0.3 не берём.
0.4 (02.01.2027, 07:25): 1) места есть у любого набора слов, который выбрасывает сам Google (раньше — только у одного слова и у двух соседних: у длинных сидов половина ключей
     была без своего места: «samsung s21 screen …», «are solar panels worth it»); настройка cuts. 2) Одна мера для всех семей запросов (настройка hope): сколько новых подсказок даёт
     первая буква места — по этому же сиду, сколько стоит новая подсказка ветки и деления рядом с подсказкой карты — по живым прогонам f1 и f2. Нет настроек — как раньше.
0.5 (02.01.2027, 07:40): другие формы остатка («solar panels …» рядом с «solar panel …», «work wear» рядом с «workwear») — своё начало, свои подсказки. На solar panel installation ключи
     с «solar panels» находились вдвое хуже (26% против 50%). Форма берётся из подсказок и состоит только из слов самого сида (настройка arm_forms). Цена подсказки деления — по глубине.
0.6 (02.01.2027, 08:15): «перекличка». Если то, что Google показывает в ветке без слова сида, ни разу не пришло на запросы с целым сидом, ветка к сиду не относится: «best … london» при
     сиде best pizza london, «clothing …» при workwear clothing. На живых прогонах у веток с перекличкой 0% — 0,00–0,01 нужного ключа на запрос, у полезных перекличка 1–35%; такие пустые
     ветки забирали от четверти до трёх четвертей лимита. Вес ветки умножается на перекличку; считается по самим подсказкам, фильтры не нужны (настройка echo). Judge теперь не обязателен.
0.7 (02.01.2027, 08:30): вес ветки умножается ещё и на то, как часто сам Google выбрасывает эти слова из ответа на целый сид (настройка drop_ref): редко — ветка маленькая. Счёт быстрее вдвое
     (lazy). Экзамен h1 (09:17, 21 сид, живые ответы, карта каждый раз без проверяемого сида): 79% нужных ключей за 3 000 запросов, 82% за 4 000, 84% за 5 000.
"""
import bisect
import collections
import functools
import heapq
import re
from types import SimpleNamespace

import numpy as np

from parser.limit_live_en import ABC, FULL, norm
from parser.limit_mix_en import DEEP, VALUE, YIELD, MixQueue
from parser.request_queue_en import BROKEN, Request, RequestQueue

# MAP_QUEUE_EN_BUILD = 'map_queue_en_0.1'
# MAP_QUEUE_EN_BUILD = 'map_queue_en_0.2'
# MAP_QUEUE_EN_BUILD = 'map_queue_en_0.3'
# MAP_QUEUE_EN_BUILD = 'map_queue_en_0.4'
# MAP_QUEUE_EN_BUILD = 'map_queue_en_0.5'
# MAP_QUEUE_EN_BUILD = 'map_queue_en_0.6'
MAP_QUEUE_EN_BUILD = 'map_queue_en_0.7'
DIG = '0123456789'
STEPS = frozenset(list(range(1, 9)) + [int(8 * 1.25 ** i) for i in range(1, 40)])      # 0.6, lazy: начало пересчитывается не на каждой встрече, а на этих
END = ('ings', 'ing', 'ers', 'er', 'ies', 'es', 'ed', 's', 'y', 'e')
KINDS = {'целиком': 1.0, 'до': 1.0, 'после': .5, 'до и после': .5, 'форма': 1.0, 'по порядку': .5, 'другой порядок': .33, 'без слова': .25, 'без двух': .03}
# место → (ожидание на первый запрос в тех же единицах, что у карты; множитель)
ARMS = {'форма перед': (6., 1.), 'форма после': (6., 1.), 'форма внутри': (4., 1.),
        'слово 1': (1.5, 1.), 'перед 1': (1., 1.), 'после 1': (1., 1.), 'внутри 1': (.7, 1.),
        'слово 2': (.7, 1.), 'перед 2': (.5, 1.), 'после 2': (.5, 1.)}


HAS_DIGIT = re.compile(r'\d').search                                   # быстрее, чем перебор символов


@functools.lru_cache(maxsize=100000)                                    # 0.5: одна и та же работа повторялась сотни тысяч раз за прогон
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
    __slots__ = ('name', 'type', 'pre', 'right', 'todo', 's', 'n', 'prior', 'k', 'cut', 'group')

    def __init__(self, name, type_, pre, right, prior, k, cut=()):
        self.group = (cut, name.split('|')[0].partition('~')[2]) if cut else None      # 0.6: ветка — набор пропущенных слов и форма остатка
        self.name, self.type, self.pre, self.right, self.prior, self.k, self.cut = name, type_, pre, right, prior, k, cut
        self.todo, self.s, self.n = [], 0., 0


class MapQueue(MixQueue):
    """Интерфейс как у RequestQueue: next_batch, on_response, on_lost, already_sent. marks в on_response — метки Google у подсказок (если есть)."""
    opts = {}
    base_opts = {**DEEP, 'purity': True, 'kinds': KINDS, 'arms': ARMS, 'kappa_arm': 3., 'arm_batch': 3, 'forms_at': 600, 'forms_top': 2, 'forms_least': 5, 'drops_at': 300,
                 'drop_from': 2, 'pair_from': 4, 'split_arms': True, 'digits': True, 'digit_n': 20., 'digit_first': 300., 'digit_depth': .8, 'norm_n': 300, 'split': True, 'kappa_pure': 20.,
                 'first_yield': 12., 'kappa_all': 10., 'forget_split': (1., 1., 1.), 'drop_split': 1., 'share0': .2, 'share_pow': 1., 'share_cap': 3., 'share_kind': True, 'share_min': .01,
                 'tags': {}, 'tag_mean': 1.,
                 'free': None, 'free_weight': 1., 'free_known': 300, 'judge': None, 'judge_at': (400, 1000, 1800), 'judge_least': 6, 'accept0': .25, 'accept_ref': .5, 'accept_min': .1, 'accept_pow': 1., 'accept_top': 1.,
                 'cuts': False, 'cut_least': .3, 'cut_seen': 3, 'cut_max': 24, 'hope': None, 'kappa_seed_arm': 6.,
                 'arm_forms': 0, 'arm_form_least': 6, 'arm_form_share': .12, 'no_repeat': False, 'echo': None, 'lazy': False, 'drop_ref': 0., 'drop_pow': .5}                            # метка Google → во сколько раз чаще такая подсказка оказывается чистой (пусто — метки не смотрим)

    def __init__(self, seed, requests, tables, rules, limit=3000):
        super().__init__(seed, requests, tables, rules, limit)
        self.o = {**self.base_opts, **self.opts}
        self.W1 = plain(self.sd)                                       # слова сида для сверки вида: без апострофов, дефис — пробел
        self.S2, self.n_w = [stem(w) for w in self.W1], len(self.W1)
        self.skip = set(self.W)
        self.F, self.forms, self.drops, self.arms = Forms(self.sd), None, False, {}
        self.o['by_depth'] = list(self.o['by_depth'])[:3] + [self.o['digit_depth'], 1.]
        self.cut_forms = collections.defaultdict(collections.Counter)      # 0.5: набор пропущенных слов → как выглядит остаток сида в подсказках
        self.glued = set(self.W1) if self.o['arm_forms'] else set()          # 0.5: слово сида, написанное раздельно, — то же слово
        self.wk = {}                                                   # подсказка → вес вида
        self.fr = self.o['free']                                       # таблица «свободных мест»: {'edges': …, 'raw': …, 'vol': …}
        self.srt, self.hp, self.heaps, self.kbin = [], {}, collections.defaultdict(list), {}      # известные подсказки по алфавиту; сколько подходящих в ответе родителя; место → куча
        self._par = None
        self._ver, self._sc, self._sv, self._top, self._tv = 0, None, -1, None, None          # 0.6: ожидание карты считается заново, только если карта что-то узнала
        self.gone = set()                                              # 0.5: (текст, курсор) уже ушедших запросов chrome: один и тот же запрос из двух мест второй раз не идёт
        self.lk, self.tops = {}, []                                    # разбор подсказок; 0.5: (сколько ушло, лучшая ожидаемая ценность) — видно, когда сид исчерпан
        self.cut_n, self.arm_y, self.arm_n = {}, 0., 0                  # 0.4: сколько подсказок без этих слов видел judge; новых подсказок и запросов у мест с одной буквой
        self.full_seen, self.echo_i = set(), collections.defaultdict(list)                    # 0.6: подсказки на запросы с целым сидом; подсказка ветки → ветки, где она встретилась
        self.echo_m, self.echo_n = collections.Counter(), collections.Counter()               # ветка → сколько её подсказок (первая буква) знакомы целому сиду; сколько всего
        # self.accept, self.asks = None, list(self.o['judge_at']) if self.o['judge'] else []        (до 0.6)
        self.accept, self.asks = None, list(self.o['judge_at']) if self.o['judge'] or self.o['echo'] else []      # набор пропущенных слов сида → какая доля таких ключей проходит фильтры
        self.all_s = self.all_e = 0.                                   # всё деление вместе: сколько принесло и сколько ждали
        self.lack, self.lack_n = collections.Counter(), 0              # подсказки на целый сид: каких слов сида в них нет
        self.w_sum = self.w_cnt = 0.                                   # средний вес новых подсказок карты в начале прогона: он принимается за единицу
        self.pw, self.pn = np.zeros(len(self.got[1])), np.zeros(len(self.got[1]))

    def _words(self, t):
        """→ (слова подсказки, как они написаны). «work wear» при слове сида «workwear» — одно слово, написанное раздельно."""
        w = plain(t)
        if not self.glued:
            return w, w
        a, b, i = [], [], 0
        while i < len(w):
            if i + 1 < len(w) and w[i] + w[i + 1] in self.glued:
                a.append(w[i] + w[i + 1]); b.append(w[i] + ' ' + w[i + 1]); i += 2
            else:
                a.append(w[i]); b.append(w[i]); i += 1
        return a, b

    def _note_form(self, t):
        """0.5: как в подсказке без части слов написан остаток сида (слова подряд, порядок сида)."""
        miss = self.look(t)[1]
        if not miss or len(miss) >= self.n_w:
            return
        w, o = self._words(t)
        s, R = [stem(x) for x in w], [x for i, x in enumerate(self.S2) if i not in miss]
        for i in range(len(s) - len(R) + 1):
            if s[i:i + len(R)] == R:
                self.cut_forms[miss][' '.join(o[i:i + len(R)])] += 1
                return

    # ── вес новой подсказки ──
    def look(self, t):
        """→ (вид подсказки относительно сида, номера слов сида, которых в ней нет); разбор одной подсказки — один раз за прогон"""
        x = self.lk.get(t)
        if x is None:
            x = self.lk[t] = self._look(t)
        return x

    def _look(self, t):
        # w, W, n = plain(t), self.W1, self.n_w
        w, W, n = self._words(t)[0], self.W1, self.n_w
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
            if miss and self.accept is not None:
                x = self.acc(miss)
            elif miss and self.o['echo']:                              # 0.6 без фильтров: все наборы слов равны, ветки различает перекличка
                x = self.o['accept0']
            elif miss and self.o['share_kind']:
                x = min(1., x * self._gain(miss))
            g = self.o['tags']
            if g and mark:
                for y in mark.split('.'):
                    x *= g.get(y, 1.)
                x /= self.o['tag_mean']
            self.wk[t] = x
        return x

    def acc(self, cut):
        """Какая доля ключей без этих слов сида проходит фильтры — по ответу judge; о чём он не знает — осторожная оценка."""
        x = self.accept.get(cut)
        if x is None:
            x = self.o['accept0']
            for i in cut:
                x = min(x, self.accept.get((i,), 1.))
            if len(cut) > 1 and not self.o['hope']:                    # 0.4: о наборе ничего не известно — пробуем: если среди его слов есть обязательное, его доля уже низкая
                x *= .5
        return x ** self.o['accept_pow']

    def _ask(self):
        """Спросить бесплатные слои фильтров о том, что уже пришло, и пересчитать веса."""
        if self.o['judge']:
            new = self.o['judge'](self.seen)
            self.accept = {m: p for m, (p, n) in new.items() if n >= self.o['judge_least']}
            self.cut_n = {m: n for m, (p, n) in new.items()}
            self.wk.clear()
        if self.o['cuts'] and self.drops:
            self._add_cuts()
        if self.o['arm_forms'] and self.drops:
            self._add_arm_forms()

    def unit(self):
        """Сколько стоит средняя новая подсказка карты в начале прогона."""
        return (self.w_sum + 20 * .5) / (self.w_cnt + 20) if self.o['purity'] else 1.

    # ── что известно по подсказкам прогона ──
    def _learn(self, texts, marks=None):
        """→ сумма весов новых подсказок; начала слов запоминаются, как в MixQueue, слова форм сида тоже не в счёт."""
        mk = dict(zip(map(norm, texts), marks)) if marks else {}
        new = {norm(t) for t in texts} - self.seen
        self.seen |= new
        W, n, live, by_key, skip, y, lazy = self.W, len(self.W), self.live, self.by_key, self.skip, 0., self.o['lazy']
        fr = self.fr
        for t in new:
            if fr:
                bisect.insort(self.srt, t)
            y += self.weight(t, mk.get(t, ''))
            if self.glued:
                self._note_form(t)
            w, at = t.split(), -1
            for i in range(len(w) - n + 1):
                if w[i:i + n] == W:
                    at = i; break
            for i in range(len(w)):
                if w[i] in skip:
                    continue
                s = ' '.join(w[i:min(i + 4, at) if at > i else i + 4])
                live[s[:1]] += 1
                if lazy:
                    for m in range(2, min(len(s), 14) + 1):            # длиннее 14 букв начала почти не делятся, а счёт идёт на миллионы
                        x = s[:m]
                        c = live[x] = live[x] + 1
                        if c in STEPS and x in by_key:
                            self._touch(x)
                    continue
                for m in range(2, min(len(s), 24) + 1):
                    x = s[:m]
                    live[x] += 1
                    if x in by_key:
                        self._touch(x)
        return y / self.unit()

    # ── цифры ──
    def _depth(self, key):
        """0 — до трёх букв, 1 — четыре, 2 — дальше, 3 — в начале есть цифра; 0.5: 4 — две буквы (своя цена подсказки)."""
        if HAS_DIGIT(key):
            return 3
        return 4 if self.o['arm_forms'] and len(key) <= 2 else min(2, max(0, len(key) - 3))

    def _score(self, k):
        """У начала с цифрой нет строки в таблице начал слов: оценка — сколько раз оно уже встретилось."""
        key = self.cand[k][0]
        return self.o['digit_n'] * (1 + self.live[key]) if HAS_DIGIT(key) else super()._score(k)

    def _add(self, left, right, key, place, parent=None):
        k = (left, right)
        if k not in self.asked and k not in self.cand:
            self.cand[k] = (key, place, parent)
            if self.fr and self._par is not None:
                self.hp[k] = sum(1 for t in self._par if t.startswith(left))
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

    def _add_cuts(self):
        """0.4: места для любых наборов слов, которые выбрасывает сам Google и без которых ключи проходят фильтры. Соседние одно-два слова уже есть в _add_drops."""
        W, n = self.W, len(self.W)
        if n != self.n_w or n < 3:                                     # слова сида посчитаны по-разному (дефис) — номера слов не сойдутся
            return
        have, acc = {a.cut for a in self.arms.values() if a.cut}, self.accept
        if acc is None:                                                # 0.6: без фильтров — все наборы, которые выбрасывает Google; лишние отсеет перекличка
            acc = {m: self.o['accept0'] for m in self.lack}
        elif self.o['echo']:                                           # 0.7: фильтры ещё не ответили о наборе — он тоже пробуется, с осторожной долей
            acc = {m: self.acc(m) for m in set(acc) | {m for m, x in self.lack.items() if x >= self.o['cut_seen']}}
        z = [(max(self.cut_n.get(m, 0), self.lack.get(m, 0)) * acc[m], m) for m in acc if m and m not in have and len(m) < n]
        z = [x for x in z if acc[x[1]] >= self.o['cut_least'] and max(self.cut_n.get(x[1], 0), self.lack.get(x[1], 0)) >= self.o['cut_seen']]
        for _v, m in sorted(z, reverse=True)[:self.o['cut_max']]:
            self._cut_arms(m, [W[i] for i in range(n) if i not in m])

    def _cut_arms(self, m, d, tag=''):
        """Места вокруг остатка d: перед, внутри, после; где стояло выброшенное слово — «слово»."""
        gap = {sum(1 for j in range(i) if j not in m) for i in m}
        num = '.'.join(str(i + 1) for i in m)
        for p in range(len(d) + 1):
            t = 'слово' if p in gap else 'перед' if p == 0 else 'после' if p == len(d) else 'внутри'
            self._arm(f'без {num}{tag}|{p}', f"{t} {min(2, len(m))}", ' '.join(d[:p]) + (' ' if p else ''), ' '.join(d[p:]), m)

    def _add_arm_forms(self):
        """0.5: другая форма остатка («solar panels» при «solar panel») — свои места: Google показывает для неё другие подсказки."""
        for m in sorted({a.cut for a in self.arms.values() if a.cut}):
            c = self.cut_forms.get(m)
            if not c or (self.acc(m) if self.accept is not None else self.o['accept0']) < self.o['cut_least']:
                continue
            own, total, k = ' '.join(x for i, x in enumerate(self.W1) if i not in m), sum(c.values()), 0
            for f, n in sorted(c.items(), key=lambda z: (-z[1], z[0])):
                if k >= self.o['arm_forms'] or n < self.o['arm_form_least'] or n < self.o['arm_form_share'] * total:
                    break
                if f != own:
                    k += 1
                    w = f.split(); x = len(own.split())
                    # «work wear» — одно слово сида из двух частей: место внутри него не нужно
                    d = w if len(w) == x else None
                    if d is None:
                        d, i, W = [], 0, [y for j, y in enumerate(self.W1) if j not in m]
                        for y in W:
                            if i + 1 < len(w) and w[i] + w[i + 1] == y:
                                d.append(w[i] + ' ' + w[i + 1]); i += 2
                            elif i < len(w):
                                d.append(w[i]); i += 1
                    self.skip |= set(w)
                    self._cut_arms(m, d, f'~{f}')

    def _prior(self, a):
        """Ожидание места: у места без слова — по доле подсказок, которые обходятся без этого слова."""
        if a.cut and self.accept is not None:
            return a.prior * min(self.o['accept_top'], self.acc(a.cut) / self.o['accept_ref'])
        return a.prior * (self._gain(a.cut) if a.cut else 1.)

    def _echo(self, a):
        """0.6: перекличка ветки с целым сидом, 0…1. Пока ничего не спрошено — 1; ни одного знакомого ответа на 400 подсказок — 0."""
        E = self.o['echo']
        if not E or not a.cut:
            return 1.
        h = (self.echo_m[a.group] + E['prior']) / (self.echo_n[a.group] + E['n0']) / E['ref']
        # return 0. if h < E['off'] else min(1., h)        (до 0.7)
        if h < E['off']:
            return 0.
        h, d = min(1., h), self.o['drop_ref']
        if d:                                                          # 0.7: как часто сам Google выбрасывает эти слова из ответа на целый сид: редко — ветка маленькая, её хватает на один-два уровня
            h *= min(1., ((self.lack.get(a.cut, 0) + 1.) / (self.lack_n + 20.) / d) ** self.o['drop_pow'])
        return h

    def _hear(self, r, suggestions):
        """Учёт переклички: подсказки целого сида и первых букв веток."""
        a = self.arms.get(r.source.arm if r.block == 'PARM' else r.source.cls[0]) if r.block in ('PARM', 'PDEEP') else None
        T = {norm(t) for t in suggestions}
        if a is None or not a.cut:                                     # запрос с целым сидом
            for t in T - self.full_seen:
                self.full_seen.add(t)
                for g in self.echo_i.pop(t, ()):
                    self.echo_m[g] += 1
        elif r.block == 'PARM':
            g = a.group
            for t in T:
                self.echo_n[g] += 1
                if t in self.full_seen:
                    self.echo_m[g] += 1
                else:
                    self.echo_i[t].append(g)

    def _arm_hope(self, a):
        k = self.o['kappa_arm']
        H = self.o['hope']
        if H:                                                          # 0.4: сколько новых даёт одна буква на этом сиде × доля проходящих × сколько стоит такая подсказка
            p = (1. if not a.cut else self.acc(a.cut) if self.accept is not None else self.o['accept0'])
            if a.cut and p < self.o['accept_min']:
                return 0.
            k0 = self.o['kappa_seed_arm']
            y = (self.arm_y + k0 * H['first']) / (self.arm_n + k0)
            return H['arm' if a.cut else 'form'] * a.k * self._echo(a) * (a.s + k * y * p / self.unit()) / (a.n + k)
        if a.cut and self.accept is not None:
            if self.acc(a.cut) < self.o['accept_min']:
                return 0.
        elif a.cut and self.share(a.cut) < self.o['share_min']:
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
        self._par = [norm(t) for t in texts] if self.fr else None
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
        if o['echo'] and a is not None and a.cut and self._echo(a) == 0.:
            return 0.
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
        H = o['hope']
        if H:
            x = H['full']
            if a is None or not a.cut:
                return h * (x[d] if isinstance(x, (list, tuple)) else x) * (o['by_place'].get(place, 1.) if a is None else a.k)
            p = self.acc(a.cut) if self.accept is not None else o['accept0']
            x = H['deep']
            return 0. if p < o['accept_min'] else h * (x[d] if isinstance(x, (list, tuple)) else x) * a.k * self._echo(a)
        return h * (o['by_place'].get(place, 1.) if a is None else a.k * ((o['drop_split'] if self.accept is None else 0. if self.acc(a.cut) < o['accept_min'] else min(1., self.acc(a.cut) / o['accept_ref'])) if a.cut else 1.)) * (1. if o['purity'] else VALUE[b])


    # ── «свободные места» (0.3): сколько нового даст деление ──
    # Подсказки, которые уже известны и подходят под начало, займут первые места ответа: нового придёт не больше, чем останется мест. Поэтому начало, которое встречалось
    # десять раз в ответе родителя, хуже начала, которое встретилось два раза. Множители подобраны на 34 тысячах живых делений (20 сидов, проверяемый вне подбора).
    def _free(self, k):
        """→ (множитель к числу новых подсказок, множитель к числу новых с частотой)"""
        f, (left, right) = self.fr, k
        key, place, _p = self.cand[k]
        lo = bisect.bisect_left(self.srt, left)
        hi = bisect.bisect_left(self.srt, left + '\uffff', lo)
        if right and hi > lo:
            n, top = len(left), self.o['free_known']
            h = sum(1 for t in self.srt[lo:min(hi, lo + top)] if right in t[n:])
        else:
            h = hi - lo
        w = key.rsplit(' ', 1)[-1]
        v = (h, self.hp.get(k, -1), len(key), self.live[key], self.N.get(w[:3], 0) if w else 0)
        r = g = 1.
        R, V, E = f['raw'], f['vol'], f['edges']
        for name, x in zip(('h', 'hp', 'd', 'live', 'N'), v):
            i = bisect.bisect_right(E[name], x) - 1
            r *= R[name][i]; g *= V[name][i]
        a = self.arms.get(place)
        for name, i in (('digit', int(any(c.isdigit() for c in key))), ('place', 0 if left == key else 1 if right else 2), ('full', 0 if a is not None and a.cut else 1), ('words', min(len(key.split()), 3))):
            r *= R[name][i]; g *= V[name][i]
        return r, g

    def _put(self, k):
        if not self.fr:
            return super()._put(k)
        g = self._free(k)[1]
        heapq.heappush(self.heaps[self.cand[k][1]], (-g, k))

    def _touch(self, key):
        """Начало встретилось ещё раз. Оценка меняется ступенями, поэтому пересчёт — только при переходе через ступень."""
        if not self.fr:
            return super()._touch(key)
        x = self.live[key]
        if int(x) not in self._steps:
            return
        alive = [k for k in self.by_key[key] if k in self.cand]
        if not alive:
            del self.by_key[key]; return
        self.by_key[key] = alive
        for k in alive:
            self._put(k)

    @property
    def _steps(self):
        z = getattr(self, '_st', None)
        if z is None:
            z = self._st = set(self.fr['edges']['live'])
        return z

    Y0 = YIELD[5]

    def _rate(self, place):
        """Ценность деления этого места при множителе 1: таблица × отдача места в этом прогоне × доля ключей с частотой × настройки места."""
        o, a = self.o, self.arms.get(place)
        s0, e0 = self.by_place[place]
        kp, kg = o['kappa_place'] * self.Y0, o['kappa_all'] * self.Y0
        start = (self.all_s + kg * o['start']) / (self.all_e + kg)
        if a is not None:
            start = min(start, self._prior(a) / self.Y0)
        rate = (s0 + kp * start) / (e0 + kp)
        h = o['weight'] * o['block'] * o['free_weight'] * self.Y0 * rate          # частота уже в таблице, вид подсказок — в отдаче
        if a is None:
            return h * o['by_place'].get(place, 1.)
        if a.cut:
            if self.accept is None:
                return h * a.k * o['drop_split']
            p = self.acc(a.cut)
            return 0. if p < o['accept_min'] else h * a.k * min(1., p / o['accept_ref'])
        return h * a.k

    def _best_lazy(self, want):
        """Как MixQueue._best, но кандидат, чьё начало встретилось ещё раз, не выбрасывается, а встаёт на своё место."""
        out, back, heap, used = [], [], self.bucket, set()
        for h, cls in sorted(((self._hope(c), c) for c, b in heap.items() if b), reverse=True):
            if h <= 0:
                break
            b = heap[cls]
            while b and len(out) < want:
                s, k = heapq.heappop(b)
                if k not in self.cand or k in used:
                    continue
                if abs(self._score(k) + s) > 1e-9:
                    self._put(k)
                    continue
                used.add(k); out.append((h, k)); back.append((cls, (s, k)))
            if len(out) >= want:
                break
        for cls, e in back:
            heapq.heappush(heap[cls], e)
        return out

    def _best(self, want):
        if not self.fr:
            return self._best_lazy(want) if self.o['lazy'] else super()._best(want)
        out, back, rate, used = [], [], {}, set()
        H = []
        def head(pl):
            """лучший живой кандидат места; оценка пересчитывается в момент выбора"""
            b = self.heaps[pl]
            while b:
                g, k = b[0]
                if k not in self.cand or k in used:
                    heapq.heappop(b); continue
                now = -self._free(k)[1]
                if now > g + 1e-9:                                     # стала хуже — на своё место
                    heapq.heapreplace(b, (now, k)); continue
                return now, k
            return None
        for pl, b in list(self.heaps.items()):
            if b:
                rate[pl] = self._rate(pl)
                x = head(pl) if rate[pl] > 0 else None
                if x:
                    heapq.heappush(H, (x[0] * rate[pl], pl, x[1]))
        while H and len(out) < want:
            h, pl, k = heapq.heappop(H)
            heapq.heappop(self.heaps[pl]); used.add(k); back.append((pl, (h / rate[pl], k))); out.append((-h, k))
            x = head(pl)
            if x:
                heapq.heappush(H, (x[0] * rate[pl], pl, x[1]))
        for pl, e in back:
            heapq.heappush(self.heaps[pl], e)
        return out

    # ── очередь ──
    def next_batch(self, k=None, agents=None):
        want = min(k or self.p['batch'], self.limit - len(self.order))
        if want <= 0:
            return []
        o, sent = self.o, len(self.order)
        if self.asks and sent >= self.asks[0]:
            self.asks.pop(0)
            self._ask()
        if self.forms is None and sent >= o['forms_at']:
            self._add_forms()
        if not self.drops and sent >= o['drops_at']:
            self._add_drops()
        # v = self.scores()
        # top = sorted(heapq.nlargest(want, v[v > 0].tolist()), reverse=True)        (до 0.6: пересчёт на каждом шаге)
        if self._tv != (self._ver, want):
            v = self.scores()
            self._top, self._tv = sorted(heapq.nlargest(want, v[v > 0].tolist()), reverse=True), (self._ver, want)
        top = self._top
        kids = self._best(want) if o['split'] else []
        arms = sorted(((self._arm_hope(a), a.name) for a in self.arms.values() if a.todo), reverse=True)
        arms = [x for x in arms for _ in range(min(o['arm_batch'], len(self.arms[x[1]].todo)))][:want]
        i = j = m = 0
        val = lambda z, t: (z[t] if not isinstance(z[t], tuple) else z[t][0]) if t < len(z) else -1.
        if not self.tops or sent - self.tops[-1][0] >= 100:
            self.tops.append((sent, round(max(val(top, 0), val(kids, 0), val(arms, 0)), 2)))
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
        once = o['no_repeat']
        if once:
            for r in out:
                if r.agent == 'chrome' and not r.extra:
                    self.gone.add((r.text, len(r.text) if r.cursor == -1 else r.cursor))
        for _h, c in kids[:j]:
            if once and self._repeat(*c):
                self.cand.pop(c); self.asked.add(c)
                continue
            out.append(self._kid(c))
        for _h, name in arms[:m]:
            r = self._arm_request(self.arms[name])
            if r is not None:
                out.append(r)
        if not out and (m and any(a.todo for a in self.arms.values()) or once and j):       # все выбранные буквы уже уходили из карты — пробуем ещё раз
            return self.next_batch(k, agents)
        return out

    def _repeat(self, left, right):
        """Такой запрос уже ушёл (из карты, другого места или деления)? Если нет — запоминаем, и карта его второй раз не пошлёт."""
        q = f'{left} {right}' if right else left
        if (q, len(left)) in self.gone:
            return True
        self.gone.add((q, len(left)))
        for cp in (len(left), -1) if not right else (len(left),):
            i = self.index.get(('chrome', q, cp, ''))
            if i is not None and not self.sent[i]:
                self.sent[i] = True; self._ver += 1
        return False

    def _kid(self, c):
        fr = self._free(c) if self.fr else None
        s = fr[1] if fr else self._score(c)
        key, place, _parent = self.cand.pop(c)
        self.asked.add(c)
        left, right = c
        q = f'{left} {right}' if right else left
        kind = 'prefix' if left == key else 'suffix' if not right else 'infix'
        r = Request(kind, 'chrome', 'PDEEP', f'деление\tchrome\tPDEEP\t{place}\tafter', f'{place}|{self._bin(s)}|{s:.1f}|{len(key)}', left, q, len(left),
                    source=SimpleNamespace(query=q, cp_override=len(left), extra_params=None, right=right, cls=(place, self._bin(s), self._depth(key)), score=s, free=fr))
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
            if self.o['no_repeat']:
                if self._repeat(left, right):
                    continue
                break
            i = self.index.get(('chrome', q, len(left), ''))
            if i is None:
                break
            if not self.sent[i]:
                self.sent[i] = True; self._ver += 1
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
        if self.o['echo']:
            self._hear(r, suggestions)
        if r.block == 'PARM':
            a = self.arms[r.source.arm]
            b0 = len(self.seen)
            y = self._learn(suggestions, marks)
            self.arm_y += len(self.seen) - b0; self.arm_n += 1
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
            e = self.Y0 * s.free[0] if self.fr else YIELD[s.cls[1]] * self.o['by_depth'][s.cls[2]] * (VALUE[s.cls[1]] if self.o['purity'] else 1.)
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
        self._ver += 1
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
        if self._sv == self._ver and self._sc is not None:
            return self._sc.copy()
        v = super().scores()
        if self.o['purity'] and self.w_cnt:
            k = self.o['kappa_pure']
            v = np.where(v > 0, v * ((self.pw / self.unit() + k) / (self.pn + k))[self.G[1]], v)
        self._sc, self._sv = v, self._ver
        return v.copy()

    def _mark_sent(self, i):
        self._ver += 1
        super()._mark_sent(i)

    def on_lost(self, r):
        self._ver += 1
        super().on_lost(r)
