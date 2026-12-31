# -*- coding: utf-8 -*-
"""Общая очередь запросов EN-парсера: на каждом шаге шлём то, от чего ждём больше всего новых подсказок.

Эталон для встраивания. Сеть, набор агентов, темп, генераторы и карты букв не меняются — очередь решает только порядок и то, чего не слать вовсе.

    q = RequestQueue(seed, requests, MapTables.load(папка), rules, limit=3000)      # requests — все запросы связок карты от четырёх генераторов
    while (batch := q.next_batch()):                                                # следующие 10 запросов
        ...отправить batch; на каждый пришедший ответ: q.on_response(request, список_подсказок)

Пока ответов нет, next_batch можно звать дальше (рассчитано на 20–60 запросов в пути), но запрос берётся после паузы, прямо перед отправкой. Пустой batch при незакрытых ответах — ждём ответ и зовём снова.
Агенты идут вперемешку. Если их нужно слать по очереди — next_batch(agents={'firefox'}): только запросы этого агента. Запросы, ушедшие до очереди (проба мест инфикса), — q.already_sent(request, список_подсказок)."""
import collections, csv, json, os, re
import numpy as np

LETTERS, DIGITS = 'abcdefghijklmnopqrstuvwxyz', '0123456789'
BROKEN = ('M_', 'MS_', 'MP_', 'IM_', 'PM_', 'IBRK')                  # блоки, где изменён сам сид (форма слова, опечатка, разрыв)
PLACE = ('после', 'перед', 'внутри')

# ---------- текст ----------
def words(s): return s.lower().replace("'", '').replace('’', '').replace('-', ' ').split()
def stem(w):
    for e in ('ing', 'ers', 'er', 'es', 'ed', 's'):
        if w.endswith(e) and len(w) - len(e) >= 3: return w[:-len(e)]
    return w
def flat(s): return re.sub(r'\s+', ' ', s.lower().strip())
def bare(s): return ' '.join(re.sub(r'[^a-z0-9\s]+', ' ', s.lower().replace("'", '').replace('’', '')).split())
def same_class(a, b): return (a in LETTERS and b in LETTERS) or (a in DIGITS and b in DIGITS)
def pair_code(v):
    """значение — пара: «ab», «12», «1_a» (цифра и буква); иначе None"""
    v = v.lower()
    if len(v) == 2 and same_class(v[0], v[1]): return v
    if len(v) == 3 and v[1] == '_' and v[0] in DIGITS and v[2] in LETTERS: return v
    return None
def pair_starts(text, seed_words):
    """с каких пар начинаются слова подсказки, которых нет в сиде"""
    w = words(text); out = []
    for i, a in enumerate(w):
        if a in seed_words or stem(a) in seed_words: continue
        if len(a) > 1 and same_class(a[0], a[1]): out.append(a[:2])
        if i + 1 < len(w) and a[0] in DIGITS and w[i + 1][0] in LETTERS: out.append(a[0] + '_' + w[i + 1][0])
    return out
def gap_of(text, seed):
    """номер промежутка между словами сида (генератор инфикса знает его и сам)"""
    W, t = words(seed), words(text); n = len(W); best = 0
    for g in range(1, n):
        if t[:g] == W[:g] and any(t[j:j + n - g] == W[g:] for j in range(g + 1, len(t) - (n - g) + 1)): best = g
    if best: return best
    k = 0
    while k < min(n, len(t)) and t[k] == W[k]: k += 1
    return min(max(k, 1), n - 1) if n > 1 else 1

class Request:
    """запрос генератора. link — «парсер ⇥ агент ⇥ блок ⇥ структура ⇥ курсор» (как в map_links_en.csv), raw — структура с номером слова, value — что подставлено (буква, пара, цифра, слово),
    parent — для пары: тот же запрос с одной первой буквой, extra — дополнительный параметр («ds=sh»): запрос с ним — другой запрос, source — исходный запрос генератора (его и отправлять)"""
    __slots__ = ('parser', 'agent', 'block', 'link', 'raw', 'value', 'text', 'cursor', 'parent', 'extra', 'source', 'i')
    def __init__(self, parser, agent, block, link, raw, value, text, cursor, parent=None, extra='', source=None):
        self.parser, self.agent, self.block, self.link, self.raw, self.value, self.text, self.cursor, self.parent, self.extra, self.source, self.i = parser, agent, block, link, raw, value, text, cursor, parent, extra, source, -1
    @property
    def key(self): return self.agent, self.text, self.cursor, self.extra
    @property
    def place(self): return {'suffix': 0, 'prefix': 1, 'infix': 2}.get(self.parser, 0 if self.raw.startswith('sfx:') else 1)
    @property
    def form(self):
        """каким образом изменён сид (вместе с номером слова); пусто — сид не изменён"""
        return re.sub(r'^(sfx|pfx):', '', self.raw).split(':')[0] if self.block.startswith(BROKEN) else ''
    @property
    def word_no(self): m = re.search(r'_[wb](\d+)', self.raw); return int(m.group(1)) if m else 0

class MapTables:
    """стартовые оценки: насколько буква, пара, цифра или слово полезнее среднего запроса — на месте, в блоке, в связке; и поправка блока"""
    def __init__(self, value=None, block=None): self.value, self.block = value or {}, block or {}
    @classmethod
    def load(cls, folder):
        v, b = {}, {}
        for r in csv.DictReader(open(os.path.join(folder, 'map_values_en.csv'), encoding='utf-8-sig')):
            if r['table'] == 'block_factor': b[r['where']] = float(r['weight'])
            else: v[r['table'], r['where'], r['value']] = float(r['weight'])
        return cls(v, b)
    def expected(self, r):
        g = self.value.get
        return (g(('place', PLACE[r.place], r.value), 1.) * g(('block', r.parser + '|' + r.block, r.value), 1.) * g(('link', r.link.replace('\t', '|'), r.value), 1.)) ** .5
    def factor(self, r): return self.block.get(r.parser + '|' + r.block, 1.)

class RequestQueue:
    def __init__(self, seed, requests, tables, rules, limit=3000):
        self.p, self.seed, self.limit = rules, seed, limit; self.seed_words = set(words(seed)) | {stem(w) for w in words(seed)}
        R, seen = [], {}                                              # одинаковый запрос (агент, текст, курсор, параметр) — один раз; родители пар — тоже кандидаты
        for r in requests:
            if r.key not in seen: seen[r.key] = len(R); R.append(r)
        for r in list(R):
            if r.parent is not None and r.parent.key not in seen: seen[r.parent.key] = len(R); R.append(r.parent)
        self.R, self.index = R, seen; n = len(R)
        gap = [gap_of(r.text, seed) if r.parser == 'infix' else 0 for r in R]; places = [r.place for r in R]
        def group(keys): d = {}; a = np.array([d.setdefault(k, len(d)) for k in keys]); return a, len(d)
        ch = lambda v: '' if not v else (v[0].lower() if v[0].lower() in LETTERS + DIGITS else '#')
        G = [group([(r.parser, r.block, g) for r, g in zip(R, gap)]),                    # 1) блок + промежуток
             group([(r.link, g, r.word_no) for r, g in zip(R, gap)]),                   # 2) связка + промежуток или номер слова
             group([(r.form, p) for r, p in zip(R, places)]),                           # 3) форма изменённого слова + место
             group([(p, g, ch(r.value)) for r, p, g in zip(R, places, gap)])]           # 4) место + промежуток + первая буква или цифра
        self.G = [a for a, _ in G]; self.got = [np.zeros(k) for _, k in G]; self.exp = [np.zeros(k) for _, k in G]
        self.spot, k_spot = group([(p, g, r.value) for r, p, g in zip(R, places, gap)]); self.link_id, _ = group([r.link for r in R]); self.text_id, k_text = group([bare(r.text) for r in R])
        m = np.array([tables.expected(r) for r in R]); self.m = m / np.exp(np.mean(np.log(m))) * rules['start_yield'] if n else m; self.w = np.array([tables.factor(r) for r in R])
        codes = {}; self.pair = np.array([codes.setdefault(c, len(codes)) if r.block in rules['pair_blocks'] and (c := pair_code(r.value)) else -1 for r in R]); self.codes = codes; self.pair_seen = np.zeros(max(len(codes), 1))
        self.parent = np.array([seen[r.parent.key] if r.parent is not None else -1 for r in R]); self.full = np.array([rules['full_list'][r.agent] for r in R])
        self.parent_min = np.array([rules['parent_min_by_block'].get(r.block, rules['parent_min'][r.agent]) for r in R]); self.children = collections.defaultdict(list)
        for i, p in enumerate(self.parent):
            if p >= 0 and self.pair[i] >= 0: self.children[p].append(i)
        self.best, self.worst = np.full(k_spot, -1.), np.full(k_spot, 9.)      # самый полный и самый короткий ответ на «место + промежуток + значение»
        self.text_sent = np.zeros(k_text, int); self.sent = np.zeros(n, bool); self.dead = np.zeros(n, bool); self.answer_len = np.full(n, -1); self.in_parent = np.full(n, -1)
        self.g0 = self.e0 = self.y0 = self.n0 = 0.; self.level = rules['start_yield']; self.known = set(); self.order = []; self.debt = {}
        self.agent = np.array([r.agent for r in R])
        for i, r in enumerate(R): r.i = i

    # ---------- что слать дальше ----------
    def scores(self):
        """ожидаемая отдача каждого запроса сейчас; −1 — слать нельзя"""
        p = self.p; k = p['kappa'] * self.level; v = self.m * self.w; step = lambda x, edges, z: np.array(z)[np.searchsorted(edges, x, side='right')]
        for l in range(4): v = v * np.minimum((self.got[l] + k * p['group_start'][l]) / (self.exp[l] + k), p['max_factor'])[self.G[l]]
        par = self.parent; sent = (par >= 0) & self.sent[par]; known = sent & (self.answer_len[par] >= 0)
        self.dead |= known & (self.answer_len[par] < self.parent_min)                                                                         # у буквы неполный список — её пары не шлём
        v = np.where(known & (self.in_parent >= 0), v * step(self.in_parent, [1, 2, 4], p['pair_in_parent']), v)                             # сколько подсказок ответа буквы уже начинаются с этой пары
        a, b = self.best[self.spot], self.worst[self.spot]; c = p['closed']
        v = np.where(a >= 0, v * np.where(a < 1, c[0], np.where(b <= p['short_answer'], c[1], np.where(b < 1, c[2], c[3]))), v)               # закрытость места: полного списка не было / был короткий / средний / все полные
        v = v * step(self.text_sent[self.text_id], [1, 2], [1.] + p['same_text'])                                                            # тот же текст в другой обёртке
        s = self.pair_seen[self.pair]; v = np.where(self.pair >= 0, v * step(s, [1, 6], p['pair_seen']), v)                                    # начиналось ли с этой пары слово в подсказках
        v[self.dead | self.sent | (sent & ~known)] = -1
        return v
    def next_batch(self, k=None, agents=None):
        """k лучших запросов (не больше трёх на связку и одного на место + значение); вместо пары без ответа буквы уходит сама буква. agents — слать только этих агентов (если они идут по очереди)"""
        p = self.p; k = min(k or p['batch'], self.limit - len(self.order)); v = self.scores(); links, spots, take = collections.Counter(), collections.Counter(), []
        if agents is not None: v[~np.isin(self.agent, list(agents))] = -1
        for i in np.argsort(-v, kind='stable').tolist():
            if len(take) >= k or v[i] <= 0: break
            if links[self.link_id[i]] >= p['max_per_link'] or spots[self.spot[i]] >= p['max_per_spot']: continue
            if self.parent[i] >= 0 and not self.sent[self.parent[i]]: i = int(self.parent[i])
            if i in take: continue
            take.append(i); links[self.link_id[i]] += 1; spots[self.spot[i]] += 1
        for i in take: self._mark_sent(i)
        return [self.R[i] for i in take]
    def _mark_sent(self, i):
        """ожидание учитываем сразу при отправке, отдачу — когда придёт ответ"""
        p = self.p; k = p['kappa'] * self.level; f = p['forget']; r0 = (self.g0 + p['kappa_seed']) / (self.e0 + p['kappa_seed']); r = [min((self.got[l][self.G[l][i]] + k) / (self.exp[l][self.G[l][i]] + k), p['max_factor']) for l in range(4)]; e = self.m[i] * r0 * np.prod(r)
        for l in range(4): g = self.G[l][i]; self.got[l][g] *= f; self.exp[l][g] = self.exp[l][g] * f + e / r[l]
        self.debt[i] = [e / x for x in r] + [e / r0]
        self.g0 *= f; self.e0 = self.e0 * f + e / r0; self.sent[i] = True; self.text_sent[self.text_id[i]] += 1; self.order.append(i)

    # ---------- пришёл ответ ----------
    def on_response(self, r, suggestions):
        """→ сколько новых подсказок (эхо не считаем: подсказка просто продолжает набранный текст, а список неполный или сид изменён)"""
        i = r.i; n = len(suggestions); q = flat(r.text); broken = r.block.startswith(BROKEN); new = [t for t in dict.fromkeys(suggestions) if t not in self.known]; self.known.update(new)
        y = sum(not (flat(t).startswith(q) and (n < self.p['echo_below'] or broken)) for t in new); f = self.p['forget']
        for l in range(4): self.got[l][self.G[l][i]] += y
        self.g0 += y; self.y0 = self.y0 * f + y; self.n0 = self.n0 * f + 1; self.level = max(self.y0 / self.n0, .1); self.answer_len[i] = n
        s = self.spot[i]; self.best[s] = max(self.best[s], n / self.full[i]); self.worst[s] = min(self.worst[s], n / self.full[i])
        for t in new:
            for c in pair_starts(t, self.seed_words):
                if c in self.codes: self.pair_seen[self.codes[c]] += 1
        if i in self.children:
            starts = [set(pair_starts(t, self.seed_words)) for t in suggestions]
            for j in self.children[i]: c = pair_code(self.R[j].value); self.in_parent[j] = sum(c in x for x in starts)
        return y
    def already_sent(self, r, suggestions):
        """запрос ушёл до очереди (проба мест инфикса): входит в лимит; если он есть среди кандидатов — второй раз не уйдёт, а ответ учтётся"""
        i = self.index.get(r.key)
        if i is None or self.sent[i]: self.order.append(-1); self.known.update(suggestions)
        else: self._mark_sent(i); self.on_response(self.R[i], suggestions)
    def on_lost(self, r):
        """ответа не будет (тайм-аут после всех повторов): снимаем ожидание, пары этой буквы не закрываем"""
        for l, x in enumerate(self.debt[r.i][:4]): g = self.G[l][r.i]; self.exp[l][g] = max(self.exp[l][g] - x, 0.)
        self.e0 = max(self.e0 - self.debt[r.i][4], 0.); self.answer_len[r.i] = self.full[r.i]

def load_rules(path): return json.load(open(path, encoding='utf-8'))
