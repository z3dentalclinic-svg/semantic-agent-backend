"""
Limit Live EN v0.1 — ключи за лимитом подсказок перед сидом: живой разбор одного сида (Andrew 01.01.2027, 05:14: «на этом сиде найти точную
причину потерь и предложить точное решение… делай несколько итераций, пока результат не будет отличаться от других попыток не более чем на
3 процента»).

ОТДЕЛЬНЫЙ опытный запуск. Карта, генераторы, парсеры, фильтры и сервис не меняются. Агент один — chrome (15 подсказок на запрос; у остальных
агентов тот же список, только короче). Курсор всегда сразу после набранного: «набрано| слова справа».

Что измеряется (блоки задания — ops/limit_live_en_job.json, поле plan):
  base     26 букв и все пары букв перед сидом — то, что карта шлёт сейчас
  again    те же пары ещё раз в конце прогона — насколько ответ меняется сам по себе
  ips      30 пар по 20 раз — зависит ли ответ от адреса
  gl       60 пар с другой страной запроса — зависит ли ответ от страны
  hl       буквы и пары с другим языком интерфейса
  crawl    обход «до дна»: полный ответ делится следующей буквой, пока ответы не перестанут быть полными (разовый замер, сколько Google знает всего)
  heads    потолок способа: у каждого пропущенного ключа слова перед сидом набраны целиком, курсор сразу после них — вернёт ли Google ключ вообще;
           не вернул — тот же ключ обычным набором без последней буквы (список — закрытый файл ops/limit_heads_en_inbox.json)
  word     «буква| слово сид»: слово, которое чаще других стоит перед сидом в уже пришедших подсказках; полные ответы — парой букв
  wtail    «слово сид » и «слово сид буква» — что Google дописывает после
  win      60 полных пар в других разделах Google (ds: картинки, новости, видео, покупки…) и из других городов — другой ли это список
  tails    пары перед сидом с хвостом после сида (uk, london, near me, in, for, reviews)
  forms    пары перед «delivery services» (множественное число последнего слова)
  tri      другие сиды: буквы и пары на всех местах, затем все 26 третьих букв у выборки пар (полных и неполных) — по ним правило
           проверяется на сидах, на которых оно не настраивалось
  rule     предлагаемое правило: полный ответ делится только по «живым» буквам — с которых уже начиналось слово в подсказках этого прогона

Отправка — parser/send_pool_en.py (общая очередь и счётчик адресов, не больше 2 900 запросов с адреса за 15 минут). Запускается, только когда
исследование новых сидов закончено и очередь EN-парсеров не идёт. Платных запросов нет. На экран — только числа; ответы — в папку на сервере
и зашифрованной выгрузкой (режим --export, ключ ops/export_pub_limit.pem).
"""
import argparse
import asyncio
import collections
import glob
import gzip
import hashlib
import json
import lzma
import os
import random
import re
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
_extra = os.environ.get('EN_EXTRA_SITE')
if _extra and os.path.isdir(_extra) and _extra not in sys.path:
    sys.path.append(_extra)

# LIMIT_LIVE_EN_BUILD = 'limit_live_en_0.1'
# LIMIT_LIVE_EN_BUILD = 'limit_live_en_0.2'
# LIMIT_LIVE_EN_BUILD = 'limit_live_en_0.3'
# LIMIT_LIVE_EN_BUILD = 'limit_live_en_0.4'
# LIMIT_LIVE_EN_BUILD = 'limit_live_en_0.5'
# LIMIT_LIVE_EN_BUILD = 'limit_live_en_0.6'
LIMIT_LIVE_EN_BUILD = 'limit_live_en_0.7'           # 0.7: блок heads набирает начало без последней буквы (сам набранный запрос Google не подсказывает); 0.6: ждёт и живое сравнение (limit_mix_en) — оно важнее и короче; 0.5: блок heads — потолок способа: пропущенный ключ с целиком набранным началом; 0.4: блок tri — третья буква на других сидах и на всех местах (выборка пар); 0.3: блок win (другие разделы Google и города), хвосты после целого начала фразы; 0.2: правило работает на любом месте (перед, внутри, после); ответы пишутся на диск после каждого блока
ABC = 'abcdefghijklmnopqrstuvwxyz'
FULL = 15
RUNS_ENV = {'suffix': 'SUFFIX_EN_RUNS_DIR', 'prefix': 'PREFIX_EN_RUNS_DIR', 'infix': 'INFIX_EN_RUNS_DIR', 'missed': 'MISSED_EN_RUNS_DIR'}
WIDTH = 3000
slug_of = lambda seed: ''.join(ch if ch.isalnum() else '-' for ch in seed.lower())[:40]
norm = lambda s: ' '.join(str(s).lower().split())


class R:
    """Один запрос: набрано слева от курсора | слова справа."""
    __slots__ = ('left', 'right', 'fam', 'extra', 'rep')

    def __init__(self, left, right, fam, extra=None, rep=0):
        self.left, self.right, self.fam, self.extra, self.rep = left, right, fam, extra or {}, rep

    @property
    def query(self):
        return f'{self.left} {self.right}' if self.left and self.right else self.left or self.right

    @property
    def key(self):
        return self.left, self.right, tuple(sorted(self.extra.items()))


class Lab:
    """Один сид: отправка этапами и память ответов."""

    def __init__(self, seed, job, send):
        self.seed, self.job, self.send = norm(seed), job, send
        self.words = self.seed.split()
        self.rows, self.ans = [], {}
        self.cap = int(job.get('cap') or 90000)
        self.stop = None
        self.t0 = time.time()

    async def go(self, name, reqs, again=False):
        """Отправить этап; одинаковый запрос второй раз не уходит (кроме повторов)."""
        todo, seen = [], set()
        for r in reqs:
            k = r.key + ((r.rep,) if again else ())
            if k in seen or (not again and r.key in self.ans):
                continue
            seen.add(k); todo.append(r)
        left = self.cap - len(self.rows)
        cut = max(0, len(todo) - left)
        todo = todo[:max(0, left)]
        if self.stop or not todo:
            return 0
        t = time.time()
        got, why = await self.send(name, todo)
        st = collections.Counter(x[1] for x in got)
        for r, s, texts, subs, ip in got:
            self.rows.append((r.fam, r.left, r.right, r.extra, s, texts, subs, ip))
            if s in ('ok', 'empty') and (r.key not in self.ans):
                self.ans[r.key] = texts
        full = sum(1 for x in got if len(x[2]) >= FULL)
        print(f"  {name}: запросов {len(got)}{f' (не поместилось {cut})' if cut else ''}, ответы {dict(st)}, полных {full}; {time.time() - t:.0f} с, всего {len(self.rows)}", flush=True)
        if why:
            self.stop = why
            print(f'  остановка: {why}', flush=True)
        return len(got)

    def a(self, left, right=None, extra=None):
        return self.ans.get((left, self.seed if right is None else right, tuple(sorted((extra or {}).items())))) or []

    # ── полезные свойства ответа ──
    def heads(self, texts):
        """Что стоит в подсказке перед сидом: «best food delivery service uk» → «best food»; None — сид не на месте."""
        out = []
        for t in texts:
            w = norm(t).split()
            n = len(self.words)
            for i in range(len(w) - n + 1):
                if w[i:i + n] == self.words:
                    out.append(w[:i]); break
            else:
                out.append(None)
        return out

    def lcp(self, left, texts, pre='', stop=None):
        """Общее начало всех подсказок ответа (не заходя на слова справа от курсора). pre — набранное слово сида перед буквами («delivery »), stop — первое слово справа."""
        z = [norm(t) for t in texts]
        if not z or not all(x.startswith(left) for x in z):
            return left
        stop = self.words[0] if stop is None else stop
        p = os.path.commonprefix(z)
        if stop:
            i = p.find(' ' + stop, max(0, len(pre) - 1))
            if i >= 0 or p[len(pre):].startswith(stop):
                return None                                   # общее начало уже включает слово справа: делить здесь нечего
        return p if len(p) > len(left) else left

    def kids(self, left, texts, letters=ABC, pre='', stop=None):
        """Чем делить полный ответ: следующая буква слова; если набранное — целое слово, ещё и «пробел + буква»."""
        out = [left + c for c in letters]
        if any(norm(t).startswith(left.rstrip() + ' ') for t in texts) or not any(norm(t).startswith(left) for t in texts):
            out += [left.rstrip() + ' ' + c for c in letters]
        p = self.lcp(left, texts, pre, stop)
        if p is None:
            return [x for x in out if not (left + ' ').startswith(x)]
        if p != left:                                         # все подсказки начинаются одинаково: следующая точка деления — конец общего начала
            nxt = left + p[len(left):len(left) + 1]
            out = [x for x in out if x != nxt and x != nxt.rstrip()]
            q = p.rstrip()
            out += [q + c for c in letters] if not p.endswith(' ') else []
            out += [q + ' ' + c for c in letters]
        return out


# ── блоки ─────────────────────────────────────────────────────────────────
def lefts():
    return list(ABC) + [x + y for x in ABC for y in ABC]


async def b_base(L):
    await L.go('буквы и пары перед сидом', [R(x, L.seed, 'base') for x in lefts()])


async def b_again(L):
    await L.go('буквы и пары ещё раз', [R(x, L.seed, 'again', None, 1) for x in lefts()], again=True)


async def b_ips(L):
    rnd = random.Random(7)
    full = [x for x in lefts() if len(L.a(x)) >= FULL] or lefts()
    S = rnd.sample(full, min(30, len(full)))
    reqs = [R(x, L.seed, 'ips', None, n) for n in range(20) for x in S]
    await L.go('одни и те же пары через разные адреса', reqs, again=True)


async def b_gl(L):
    rnd = random.Random(8)
    full = [x for x in lefts() if len(x) == 2 and len(L.a(x)) >= FULL] or lefts()
    S = rnd.sample(full, min(60, len(full)))
    for cc in L.job.get('gl') or ():
        await L.go(f'страна {cc}', [R(x, L.seed, 'gl', {'gl': cc}) for x in S])


async def b_win(L):
    """Тот же запрос в другом разделе Google или из другого города: открывает ли это другие места списка."""
    rnd = random.Random(8)
    full = [x for x in lefts() if len(x) == 2 and len(L.a(x)) >= FULL] or lefts()
    S = rnd.sample(full, min(60, len(full)))
    for d in L.job.get('ds') or ():
        await L.go(f'раздел {d}', [R(x, L.seed, 'win', {'ds': d}) for x in S])
    try:
        from parser.suffix_parser_en import _uule_from_canonical
    except Exception:                                         # noqa: BLE001
        _uule_from_canonical = None
    for c in L.job.get('cities') or ():
        u = _uule_from_canonical(c) if c and _uule_from_canonical else ''
        await L.go(f"город {c.split(',')[0] if c else 'не указан'}", [R(x, L.seed, 'win', {'uule': u}) for x in S])


async def b_hl(L):
    for h in L.job.get('hl') or ():
        await L.go(f'язык интерфейса {h}', [R(x, L.seed, 'hl', {'hl': h}) for x in lefts()])


async def b_tails(L):
    for t in L.job.get('tails') or ():
        await L.go(f'хвост «{t}»', [R(x, f'{L.seed} {t}', 'tails') for x in lefts()])


async def b_forms(L):
    w = L.words[-1]
    form = ' '.join(L.words[:-1] + [w[:-1] if w.endswith('s') else w + 's'])
    await L.go('другое число последнего слова', [R(x, form, 'forms') for x in lefts()])


def living(L, texts):
    """С каких наборов букв уже начиналось слово (или продолжение фразы) в подсказках: «gro», «grocery d», … → сколько разных подсказок."""
    c = collections.Counter()
    for t in {norm(x) for x in texts}:
        w = t.split()
        for i in range(len(w)):
            if w[i] in L.words:
                continue
            s = ' '.join(w[i:i + 4])
            for n in range(3, min(len(s), 24) + 1):
                c[s[:n]] += 1
    return c


async def b_crawl(L):
    """Обход до дна: ответ с 10 и больше подсказками у пары, с 15 — глубже, делится всеми буквами. Не влезает в потолок — сначала живые буквы."""
    level, front, cap0 = 3, [x for x in lefts() if len(x) == 2 and len(L.a(x)) >= 10], len(L.rows)
    cap = int(L.job.get('crawl_cap') or 60000)
    rnd = random.Random(3)
    while front and not L.stop and level <= int(L.job.get('depth') or 14):
        reqs = []
        for p in front:
            reqs += [R(x, L.seed, 'crawl') for x in L.kids(p, L.a(p))]
        room = cap - (len(L.rows) - cap0)
        if len(reqs) > room:
            live = living(L, (t for v in L.ans.values() for t in v))
            rnd.shuffle(reqs)
            reqs.sort(key=lambda r: -min(live[r.left], 1))
            print(f'  обход: на шаге {level - 2} нужно {len(reqs)}, осталось {room}', flush=True)
            reqs = reqs[:max(0, room)]
        before = set(L.ans)
        await L.go(f'обход, шаг {level - 2}: делится ответов {len(front)}', reqs)
        front = sorted({k[0] for k in L.ans if k not in before and k[1] == L.seed and not k[2] and len(L.ans[k]) >= FULL})
        level += 1


def neighbours(L, texts):
    """Слова, которые стоят прямо перед сидом вместе с чем-то ещё левее: слово → сколько разных подсказок."""
    c = collections.Counter()
    for h in L.heads(texts):
        if h and len(h) >= 2:
            c[h[-1]] += 1
    return c


def solo(L, texts):
    """Слова, которые стоят перед сидом одни или последними."""
    c = collections.Counter()
    for h in L.heads(texts):
        if h:
            c[h[-1]] += 1
    return c


async def b_word(L):
    seen = {t for k, v in L.ans.items() for t in v}
    W = [w for w, n in neighbours(L, seen).most_common(int(L.job.get('words') or 60)) if n >= 3]
    print(f'  слов перед сидом взято {len(W)}', flush=True)
    await L.go('буква | слово сид', [R(x, f'{w} {L.seed}', 'word') for w in W for x in ABC])
    reqs = []
    for w in W:
        for x in ABC:
            if len(L.a(x, f'{w} {L.seed}')) >= FULL:
                reqs += [R(x + y, f'{w} {L.seed}', 'word2') for y in ABC]
    cap = int(L.job.get('word2_cap') or 12000)
    if len(reqs) > cap:
        by = collections.defaultdict(list)
        for r in reqs:
            by[(r.left[0], r.right)].append(r)
        ks = sorted(by); random.Random(5).shuffle(ks)
        print(f'  полных ответов «буква | слово сид» {len(ks)}, делится случайная часть {cap // 26}', flush=True)
        reqs = [r for k in ks[:cap // 26] for r in by[k]]
    await L.go('пара | слово сид (где буква полная)', reqs)


async def b_wtail(L):
    seen = {t for k, v in L.ans.items() for t in v}
    S = [w for w, n in solo(L, seen).most_common(int(L.job.get('wtail_words') or 300)) if n >= 2]
    await L.go('слово сид + пробел', [R(f'{w} {L.seed} ', '', 'wtail') for w in S])
    H = collections.Counter(' '.join(h) for h in L.heads(seen) if h and len(h) >= 2)
    H = [h for h, n in H.most_common(int(L.job.get('wtail_words') or 300)) if n >= 2]
    await L.go('начало из двух и больше слов, сид + пробел', [R(f'{h} {L.seed} ', '', 'wtailh') for h in H])
    await L.go('слово сид + буква', [R(f'{w} {L.seed} {x}', '', 'wtail1') for w in S[:int(L.job.get('words') or 60)] for x in ABC])


def places(L, names):
    """Места набора: (название, что набрано из сида до букв, что стоит справа от курсора)."""
    out = []
    for n in names:
        if n == 'перед':
            out.append((n, '', L.seed))
        elif n == 'после':
            out.append((n, L.seed + ' ', ''))
        elif n == 'внутри':
            out += [(f'внутри {g}', ' '.join(L.words[:g]) + ' ', ' '.join(L.words[g:])) for g in range(1, len(L.words))]
    return out


async def b_rule(L):
    """
    Предлагаемое правило — с чистого листа, по своим ответам (ответы других блоков не используются):
      1) буквы и пары на своём месте (перед сидом; по заданию — и внутри, и после); 2) ответ полный (15 из 15) — делится; 3) делится только по
      живым буквам: с набранного + буква уже начиналось слово (или продолжение фразы) не меньше min_seen подсказок этого прогона; 4) если все 15
      подсказок начинаются одинаково, точка деления — конец общего начала; 5) полный ответ следующего шага делится так же, пока есть полные
      ответы или лимит.
    """
    p = L.job.get('rule') or {}
    ms, depth, lim, name = int(p.get('min_seen', 2)), int(p.get('depth', 6)), int(p.get('limit', 6000)), p.get('name', 'правило')
    M = Lab(L.seed, {'cap': lim}, L.send)
    P = places(M, p.get('places') or ['перед'])
    await M.go(f'{name}: буквы и пары', [R(pre + x, right, 'rule') for _n, pre, right in P for x in lefts()])
    front = [(i, pre + x) for i, (_n, pre, right) in enumerate(P) for x in lefts() if len(x) == 2 and len(M.a(pre + x, right)) >= FULL]
    step = 1
    while front and not M.stop and step <= depth and len(M.rows) < lim:
        starts = living(M, (t for v in M.ans.values() for t in v))
        reqs = set()
        for i, f in front:
            _n, pre, right = P[i]
            for x in M.kids(f, M.a(f, right), pre=pre, stop=right.split()[0] if right else ''):
                n = starts[x[len(pre):]]
                if n >= ms and (x, right, ()) not in M.ans:
                    reqs.add((-n, x, i))
        reqs = sorted(reqs)
        await M.go(f'{name}: шаг {step}, делится {len(front)}', [R(x, P[i][2], 'rule') for _n, x, i in reqs])
        front = sorted({(i, x) for _n, x, i in reqs if len(M.a(x, P[i][2])) >= FULL})
        step += 1
    L.rows += [(f'rule:{name}',) + r[1:] for r in M.rows]
    L.stop = L.stop or M.stop
    print(f"  {name}: запросов {len(M.rows)}, разных подсказок {len({norm(t) for v in M.ans.values() for t in v})}", flush=True)


async def b_tri(L):
    """Третья буква на чужих сидах: выборка случайная, поэтому видно и то, что правило бы не взяло."""
    rnd = random.Random(11)
    P = places(L, ['перед', 'внутри', 'после'])
    await L.go('все места: буквы и пары', [R(pre + x, right, 'tri0') for _n, pre, right in P for x in lefts()])
    names = collections.Counter(n.split()[0] for n, _p, _r in P)
    for n, pre, right in P:
        cap_f, cap_s = (int(L.job.get(k) or d) // names[n.split()[0]] // 26 for k, d in (('tri_full', 4000), ('tri_short', 1000)))
        pairs = [x for x in lefts() if len(x) == 2]
        full = [x for x in pairs if len(L.a(pre + x, right)) >= FULL]
        short = [x for x in pairs if 0 < len(L.a(pre + x, right)) < FULL]
        A, B = rnd.sample(full, min(cap_f, len(full))), rnd.sample(short, min(cap_s, len(short)))
        print(f'  {n}: полных пар {len(full)}, неполных {len(short)}, пустых {676 - len(full) - len(short)}; взято {len(A)} и {len(B)}', flush=True)
        await L.go(f'{n}: третья буква', [R(pre + x + c, right, 'tri') for x in A + B for c in ABC])


async def b_heads(L):
    """Может ли набор слева от сида вообще показать пропущенный ключ — без перебора букв, по готовому началу."""
    from parser.merge_en import canon
    from parser.planner_deep_en import unbox
    box = unbox(os.path.join(L.job['out_base'], 'planner_deep', 'inbox.pem'), os.path.join(ROOT, 'ops', 'limit_heads_en_inbox.json')).get(L.seed) or {}
    K = [(name, *row) for name in ('missed', 'control') for row in box.get(name) or ()]
    # 0.6: начало набиралось целиком — тогда запрос совпадает с самим ключом, а сам набранный запрос Google не подсказывает
    # await L.go('начало ключа целиком | сид', [R(h, right, f'head:{name}') for name, _k, h, right, _s in K if h])
    K = [(name, k, h[:-1].rstrip() if len(h) > 2 else h, right, s) for name, k, h, right, s in K]
    await L.go('начало ключа без последней буквы | сид', [R(h, right, f'head:{name}') for name, _k, h, right, _s in K if h])
    back = lambda k, *q: canon(k) in {canon(t) for t in L.a(*q)}
    rest = [x for x in K if not x[2] or not back(x[1], x[2], x[3])]
    c, r = collections.Counter((x[0], x[4]) for x in K if x[2]), collections.Counter((x[0], x[4]) for x in K if x[2] and back(x[1], x[2], x[3]))
    print('  вернулся сам ключ: ' + '; '.join(f'{a}, {b}: {r[(a, b)]} из {n}' for (a, b), n in sorted(c.items())), flush=True)
    await L.go('остальные — обычным набором без последней буквы', [R(x[1][:-1].rstrip(), '', f'typed:{x[0]}') for x in rest if len(x[1]) > 3])
    c, r = collections.Counter(x[0] for x in rest), collections.Counter(x[0] for x in rest if back(x[1], x[1][:-1].rstrip(), ''))
    print('  из них Google дописал сам: ' + '; '.join(f'{a}: {r[a]} из {n}' for a, n in sorted(c.items())), flush=True)


BLOCKS = {'heads': b_heads, 'tri': b_tri, 'base': b_base, 'again': b_again, 'ips': b_ips, 'gl': b_gl, 'hl': b_hl, 'tails': b_tails, 'forms': b_forms, 'crawl': b_crawl,
          'word': b_word, 'wtail': b_wtail, 'win': b_win, 'rule': b_rule}


# ── отправка ──────────────────────────────────────────────────────────────
def google(job):
    """Отправитель этапов через общую очередь EN-парсеров."""
    from parser.send_pool_en import BLOCK_STATUSES, get_sender
    from parser.suffix_parser_en import SuffixParserEN, _resolve_geo
    P = SuffixParserEN(lang=job['language'])
    _c, uule, _x = _resolve_geo(job['country'], job.get('city'))

    async def send(name, reqs):
        sender, out = get_sender(), []

        async def fetch(r, client, agent, last, label):
            res, st, _h = await P.fetch_suggestions_ex(r.query, job['country'], job['language'], client, agent, len(r.left) if r.right else len(r.query),
                                                       uule=uule, extra_params=r.extra or None)
            if (st in BLOCK_STATUSES or st.startswith('error:')) and not last:
                return st
            meta = getattr(res, 'meta', None) or []
            out.append((r, st, [str(x) for x in (res or [])], ['.'.join(str(z) for z in (m[1] or ())) if len(m) > 1 else '' for m in meta], label))
            return st

        def unsent(r, agent, st):
            out.append((r, st, [], [], ''))

        run = sender.open_run(fetch, unsent, name=f'limit: {name}'[:60], prio=1, fail_share=0.05, planned=lambda: max(200, len(reqs)))
        try:
            await run.submit('chrome', reqs, name[:40]).wait()
        finally:
            run.close()
        rest = sum(1 for v in (sender.status().get('resting') or {}).values() if v > 90)
        why = run.aborted or ({'reason': f'отдыхает адресов {rest}'} if rest > 6 else None)
        return out, why
    return send


# ── когда можно ───────────────────────────────────────────────────────────
def running():
    """Идёт ли прогон EN-парсеров: пул адресов один (как deep_prefix_en.busy)."""
    out = []
    for p, env in RUNS_ENV.items():
        for path in glob.glob(os.path.join(os.environ.get(env, ''), '*', 'meta.json')):
            try:
                if time.time() - os.path.getmtime(path) < 6 * 3600 and json.load(open(path, encoding='utf-8')).get('status') == 'running':
                    out.append(p)
            except Exception:                                 # noqa: BLE001
                pass
    return out


def active(unit):
    try:
        return subprocess.run(['systemctl', 'is-active', '--quiet', unit], timeout=10).returncode == 0
    except Exception:                                         # noqa: BLE001
        return True


def pool_free(out_base):
    """→ '' — можно; иначе причина. Исследование новых сидов должно быть закончено целиком: между его прогонами пул не трогаем."""
    try:
        st = json.load(open(os.path.join(out_base, 'research-new', 'state.json'), encoding='utf-8'))
    except Exception as e:                                    # noqa: BLE001
        return f'состояние исследования не прочиталось: {type(e).__name__}'
    left = [s for s in st.get('seeds') or [] if s not in (st.get('seeds_done') or [])]
    if left:
        return f"исследование: осталось сидов {len(left)}"
    last = (st.get('seeds') or [''])[-1]
    t = str(((st.get('test') or {}).get(last) or {}).get('status') or '')
    if not (t.startswith('done') or t.startswith('ошибка') or st.get('finished')):
        return 'исследование: тестовый парсер последнего сида ещё не прошёл'
    b = running()
    if b:
        return f'идёт прогон {b}'
    if active('fgs-test-parser'):
        return 'идёт тестовый парсер'
    return ''


# ── выгрузка ──────────────────────────────────────────────────────────────
def pack(path):
    S, out = {}, {'rows': []}
    ix = lambda x: S.setdefault(x, len(S))
    with gzip.open(path, 'rt', encoding='utf-8') as f:
        for line in f:
            r = json.loads(line)
            out['rows'].append([r[0], ix(r[1]), ix(r[2]), ix(json.dumps(r[3], sort_keys=True)), ix(r[4]), [ix(x) for x in r[5]], [ix(x) for x in r[6]], ix(r[7])])
    out['S'] = list(S)
    return out


def export(name, obj):
    from parser.export_en import seal
    data = lzma.compress(json.dumps(obj, ensure_ascii=False, separators=(',', ':')).encode('utf-8'), preset=6)
    s = seal(data, os.path.join(ROOT, 'ops', 'export_pub_limit.pem'))
    print(f"выгрузка {name}: {len(data) / 1e6:.2f} МБ")
    print(f"#EK {name} {hashlib.sha256(data).hexdigest()} {len(data)} {s['key']}")
    for i in range(0, len(s['data']), WIDTH):
        print(f"#ED {name} {s['data'][i:i + WIDTH]}")
    print(f"#EE {name}", flush=True)


def place_of(e):
    """Тип ошибки и место в коде — без текста: в нём может быть подсказка, а журнал открытый."""
    tb, where = e.__traceback__, ''
    while tb is not None:
        where = f'{os.path.basename(tb.tb_frame.f_code.co_filename)}:{tb.tb_lineno}'; tb = tb.tb_next
    return f'{type(e).__name__} в {where}'


async def work(job, out_dir, send=None):
    os.makedirs(out_dir, exist_ok=True)
    send = send or google(job)
    job = {**job, 'out_base': os.path.dirname(os.path.dirname(os.path.abspath(out_dir)))}
    for it in job['seeds']:
        seed, plan = it['seed'], it['plan']
        L = Lab(seed, {**job, **it}, send)
        print(f"== {LIMIT_LIVE_EN_BUILD}: сид «{seed}», {job['country']}, блоки {plan}", flush=True)
        f, saved = os.path.join(out_dir, slug_of(seed) + '.trace.jsonl.gz'), 0
        if os.path.exists(f):
            os.replace(f, f.replace('.trace.', time.strftime('.old-%H%M%S.', time.gmtime())))
        for b in plan:
            if L.stop:
                break
            name, _, arg = b.partition(':')
            if arg:
                L.job = {**L.job, 'rule': (job.get('rules') or {})[arg]}
            try:
                await BLOCKS[name](L)
            except Exception as e:                            # noqa: BLE001 — один блок не должен уронить весь замер
                print(f'  блок {b}: ошибка {place_of(e)}', flush=True)
            with gzip.open(f, 'at', encoding='utf-8') as g:   # после каждого блока — на диск
                for r in L.rows[saved:]:
                    g.write(json.dumps(r, ensure_ascii=False) + '\n')
            saved = len(L.rows)
        print(f"== {seed}: запросов {len(L.rows)}, разных подсказок {len({norm(t) for r in L.rows for t in r[5]})}; {time.time() - L.t0:.0f} с; остановка {L.stop}", flush=True)
        if L.stop:
            return 1
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    ap.add_argument('--export', action='store_true')
    ap.add_argument('--wait-hours', type=float, default=0)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'limit_live_en_job.json'), encoding='utf-8'))
    out_dir = os.path.join(a.out_base, 'limit-live', job['tag'])
    if a.export:
        for f in sorted(glob.glob(os.path.join(out_dir, '*.trace.jsonl.gz'))):
            export('live-' + job['tag'] + '-' + os.path.basename(f).split('.')[0], pack(f))
        return 0
    t0, said, free_since = time.time(), '', None
    need = float(job.get('cool_sec', 600))
    while True:
        why = pool_free(a.out_base) or ('живое сравнение ещё не прошло' if active('fgs-limit-mix') else '')
        if why:
            free_since = None
            if why != said:
                print(f"{time.strftime('%H:%M:%S')} жду: {why}", flush=True); said = why
        else:
            free_since = free_since or time.time()
            if time.time() - free_since >= need:
                break
            if said != 'отдых':
                print(f"{time.strftime('%H:%M:%S')} пул свободен, адреса отдыхают {need:.0f} с", flush=True); said = 'отдых'
        if time.time() - t0 > a.wait_hours * 3600:
            print('не дождался свободного пула — не запущено', flush=True); return 1
        time.sleep(20)
    print(f"{time.strftime('%H:%M:%S')} старт", flush=True)
    try:
        return asyncio.run(work(job, out_dir))
    except Exception as e:                                    # noqa: BLE001
        print(f'ошибка {place_of(e)}', flush=True)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
