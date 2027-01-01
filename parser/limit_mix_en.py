"""
Limit Mix EN v0.4 — ОПЫТНАЯ очередь: карта тестового парсера (3 000 запросов) + «деление полных ответов» (Andrew 01.01.2027, 05:14: «предложить
точное решение проблемы»). Ни карта, ни очередь parser/request_queue_en.py, ни тестовый парсер не меняются: здесь отдельный класс поверх них.

Правило деления. Ответ на «набрано| слова справа» полный (15 подсказок у chrome) — значит, часть ключей в него не влезла, и порядок внутри ответа
решает, что мы увидим. Такой ответ делится следующей буквой, но не всеми 26, а лучшими по оценке (см. v0.3). Если все 15 подсказок начинаются одинаково («best …»), делится конец общего начала («best a»,
«best b» …), а не третья буква. Если общее начало дошло до слов справа — перед ними делить нечего. Полный ответ следующего шага делится так же,
пока он не станет неполным: тогда Google показал всё, что знает на это начало.
Такие запросы соревнуются с запросами карты за место в тех же 3 000: вперёд идёт тот, от кого ждём больше новых подсказок. Отдача деления учится
по ходу прогона отдельно для каждого места (перед сидом, внутри, после) и для «сколько раз начало уже встречалось». На узком сиде полных ответов
нет — правило не включается и ничего не стоит.

v0.2: слова самого сида не считаются «живой буквой»; места внутри и после сида; отдача учится по местам; кандидаты лежат по корзинам (выбор
следующего запроса не перебирает всех); для разбора пишутся все ответы попытки (answers.jsonl.gz).
v0.3: порядок букв — таблица начал слов × живость. «Живость» видит только то, что уже пришло, а больше половины новых ключей широкого сида
прячется за буквами, которых в ответах ещё не было. Поэтому, как и для пар, есть стартовая таблица: сколько разных слов начинается с этих трёх букв в
подсказках других сидов (parser/limit_starts_en.csv, 12 сидов, без восьми проверяемых; только начала из 1–3 букв, самих слов нет). Оценка третьей
буквы = таблица × (1 + сколько раз это начало уже встретилось в прогоне). Глубже: оценка полного родителя делится между детьми по тому, что уже
встречалось. Корзина оценки даёт и ожидание новых подсказок, и долю ключей с частотой среди них (калибровка — настоящие ответы solicitors).
v0.4: по живым попыткам 01.01 (10 сидов): третья буква приносит 9–10 новых подсказок на запрос, четвёртая — на треть меньше, дальше — вдвое меньше, при той
же оценке. Поэтому корзины делятся ещё и по глубине. После сида среди новых подсказок реже встречаются ключи с частотой — у места свой вес.

    python -m parser.limit_mix_en --out-base ПАПКА           задание — ops/limit_mix_en_job.json: попытки вперемешку, с правилом и без
    python -m parser.limit_mix_en --out-base ПАПКА --export  зашифрованная выгрузка ответов
"""
import argparse
import asyncio
import collections
import csv
import glob
import gzip
import heapq
import json
import math
import os
import sys
import time
from types import SimpleNamespace

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from parser.limit_live_en import ABC, FULL, Lab, export, norm, place_of, pool_free                 # noqa: E402
from parser.request_queue_en import Request, RequestQueue                                             # noqa: E402

# LIMIT_MIX_EN_BUILD = 'limit_mix_en_0.1'
# LIMIT_MIX_EN_BUILD = 'limit_mix_en_0.2'
# LIMIT_MIX_EN_BUILD = 'limit_mix_en_0.3'
LIMIT_MIX_EN_BUILD = 'limit_mix_en_0.4'
# корзина оценки log2(оценка + 1): сколько новых подсказок приносит запрос на широком сиде и насколько часто они с частотой (к доле у пар букв)
YIELD = [5.0, 5.7, 7.7, 9.9, 11.3, 11.6, 12.2, 11.6, 11.2, 10.8, 10.6]
VALUE = [.56, .45, .47, .53, .61, .72, .84, .93, 1.05, 1.2, 1.3]
# DEEP 0.3 = {'places': ['перед', 'внутри', 'после'], 'block': 0.82, 'start': 0.6, 'kappa': 4.0, 'kappa_place': 6.0, 'beta': 10.0, 'depth_chars': 40, 'deep': True, 'weight': 1.0}
DEEP = {'places': ['перед', 'внутри', 'после'], 'block': 0.82, 'start': 0.6, 'kappa': 4.0, 'kappa_place': 6.0, 'beta': 10.0, 'depth_chars': 40, 'deep': True,
        'weight': 1.25, 'by_depth': [1.0, 0.67, 0.45], 'by_place': {'перед': 1.0, 'внутри': 1.1, 'после': 0.75}}

_STARTS = {}


def starts():
    """Таблица начал слов читается один раз на процесс."""
    if not _STARTS:
        with open(os.path.join(ROOT, 'parser', 'limit_starts_en.csv'), encoding='utf-8') as f:
            _STARTS.update((r['start'], int(r['words'])) for r in csv.DictReader(f))
    return _STARTS


class MixQueue(RequestQueue):
    """Очередь карты + деление полных ответов. Интерфейс тот же: next_batch, on_response, on_lost, already_sent."""
    opts = dict(DEEP)

    def __init__(self, seed, requests, tables, rules, limit=3000):
        super().__init__(seed, requests, tables, rules, limit)
        self.o = {**DEEP, **self.opts}
        self.N = starts()
        self.n1 = sum(self.N.get(c, 0) for c in ABC) or 1
        self.sd = norm(seed)
        self.W = self.sd.split()
        self.L = Lab(self.sd, {'cap': 10 ** 9}, None)
        self.live, self.seen = collections.Counter(), set()
        self.cand, self.asked = {}, set()                              # (набрано, справа) → (начало, место, родитель)
        self.by_key = collections.defaultdict(list)                    # начало → кандидаты, которые от него зависят
        self.bucket = collections.defaultdict(list)                    # корзина (место, номер, глубина) → куча (−оценка, кандидат)
        self.by_bin = collections.defaultdict(lambda: [0.0, 0.0])      # корзина → [новых подсказок, ответов]
        self.by_place = collections.defaultdict(lambda: [0.0, 0.0])    # место → [новых подсказок, сколько ждали по таблице]
        self.used = collections.Counter()
        self.pl = []                                                   # места: что набрано из сида до букв, что справа
        for p in self.o['places']:
            if p == 'перед':
                self.pl.append(('', self.sd, p))
            elif p == 'после':
                self.pl.append((self.sd + ' ', '', p))
            else:
                self.pl += [(' '.join(self.W[:g]) + ' ', ' '.join(self.W[g:]), p) for g in range(1, len(self.W))]

    # ── что известно по подсказкам прогона ──
    def _learn(self, texts):
        """Сколько новых; с каких начал идут слова подсказок (слова самого сида на его месте — не в счёт)."""
        new = {norm(t) for t in texts} - self.seen
        self.seen |= new
        W, n, live, by_key = self.W, len(self.W), self.live, self.by_key
        for t in new:
            w, at = t.split(), -1
            for i in range(len(w) - n + 1):
                if w[i:i + n] == W:
                    at = i; break
            for i in range(len(w)):
                if w[i] in W:
                    continue
                s = ' '.join(w[i:min(i + 4, at) if at > i else i + 4])
                for m in range(2, min(len(s), 24) + 1):
                    x = s[:m]
                    live[x] += 1
                    if x in by_key:
                        self._touch(x)
        return len(new)

    def _next(self, key):
        """Вероятность последней буквы начала по таблице: P(буква | начатое слово)."""
        w = key.rsplit(' ', 1)[-1]
        if len(w) <= 1:
            return (self.N.get(w, 0) + .5) / (self.n1 + 13)
        return (self.N.get(w, 0) + .5 / 26) / (self.N.get(w[:-1], 0) + .5)

    def _score(self, k):
        key, _place, parent = self.cand[k]
        if parent is None:                                             # третья буква у полной пары
            return self.N.get(key, 0) * (1 + self.live[key])
        par, s = parent                                                # глубже: доля ребёнка в запасе полного родителя
        b = self.o['beta']
        return s * (self.live[key] + b * self._next(key)) / (self.live[par] + b)

    @staticmethod
    def _bin(s):
        return min(len(YIELD) - 1, int(math.log2(s + 1)))

    @staticmethod
    def _depth(key):
        """0 — третья буква, 1 — четвёртая, 2 — дальше."""
        return min(2, max(0, len(key) - 3))

    def _put(self, k):
        s = self._score(k)
        key, place, _parent = self.cand[k]
        heapq.heappush(self.bucket[(place, self._bin(s), self._depth(key))], (-s, k))

    def _touch(self, key):
        """Начало встретилось ещё раз: оценка выросла — кандидаты переходят в корзину повыше (старая запись отбрасывается при выборе)."""
        alive = [k for k in self.by_key[key] if k in self.cand]
        if not alive:
            del self.by_key[key]; return
        self.by_key[key] = alive
        for k in alive:
            self._put(k)

    def _open(self, left, right, texts, score=None):
        """Полный ответ — поставить в кандидаты его деление. score — оценка самого запроса, если он уже из деления."""
        if len(texts) < FULL or len(left) > self.o['depth_chars'] or (score is not None and not self.o['deep']):
            return
        for pre, r, place in self.pl:
            if r == right and left.startswith(pre) and len(left) - len(pre) >= 2:
                break
        else:
            return
        rel = left[len(pre):]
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
            self.cand[k] = (key, place, parent)
            self.by_key[key].append(k)
            self._put(k)

    def _hope(self, cls):
        """Ценность запроса корзины: новых подсказок (таблица × отдача места в этом прогоне, дальше — своё среднее) × доля ключей с частотой."""
        o, (place, b, d) = self.o, cls
        s0, e0 = self.by_place[place]
        kp = o['kappa_place'] * YIELD[5]
        rate = (s0 + kp * o['start']) / (e0 + kp)
        s, n = self.by_bin[cls]
        return o['weight'] * o['block'] * o['by_place'][place] * VALUE[b] * (s + o['kappa'] * YIELD[b] * o['by_depth'][d] * rate) / (n + o['kappa'])

    def _best(self, want):
        """До want лучших кандидатов: [(ценность, кандидат)] — они остаются в корзинах, пока их не взяли."""
        out, back = [], []
        for h, cls in sorted(((self._hope(c), c) for c, b in self.bucket.items() if b), reverse=True):
            b, used = self.bucket[cls], set()
            while b and len(out) < want:
                s, k = heapq.heappop(b)
                if k not in self.cand or k in used or abs(self._score(k) + s) > 1e-9:
                    continue                                           # уже ушёл или оценка изменилась
                used.add(k); out.append((h, k)); back.append((cls, (s, k)))
            if len(out) >= want:
                break
        for cls, e in back:
            heapq.heappush(self.bucket[cls], e)
        return out

    # ── очередь ──
    def next_batch(self, k=None, agents=None):
        want = min(k or self.p['batch'], self.limit - len(self.order))
        if want <= 0:
            return []
        v = self.scores()
        top = sorted(heapq.nlargest(want, v[v > 0].tolist()), reverse=True)
        kids = self._best(want)
        i = j = 0
        while i + j < want and (i < len(top) or j < len(kids)):
            if j < len(kids) and (i >= len(top) or kids[j][0] >= top[i]):
                j += 1
            else:
                i += 1
        out = super().next_batch(i, agents) if i else []
        for _h, c in kids[:j]:
            s = self._score(c)
            key, place, _parent = self.cand.pop(c)
            self.asked.add(c)
            left, right = c
            q = f'{left} {right}' if right else left
            r = Request('prefix' if place == 'перед' else 'infix' if place == 'внутри' else 'suffix', 'chrome', 'PDEEP', f'деление\tchrome\tPDEEP\t{place}\tafter',
                        f'{place}|{self._bin(s)}|{s:.1f}|{len(key)}', left, q, len(left),
                        source=SimpleNamespace(query=q, cp_override=len(left), extra_params=None, right=right, cls=(place, self._bin(s), self._depth(key)), score=s))
            self.order.append(-2)
            self.used[place] += 1
            out.append(r)
        return out

    def on_response(self, r, suggestions):
        if r.block == 'PDEEP':
            new, s = self._learn(suggestions), r.source
            self.known.update(suggestions)
            z = self.by_bin[s.cls]
            z[0] += new; z[1] += 1
            z = self.by_place[s.cls[0]]
            z[0] += new; z[1] += YIELD[s.cls[1]] * self.o['by_depth'][s.cls[2]]
            self._open(r.value, s.right, suggestions, max(s.score, 1.0))
            return new
        y = super().on_response(r, suggestions)
        self._learn(suggestions)
        if r.agent == 'chrome' and not r.extra and r.cursor > 0 and len(suggestions) >= FULL:
            self._open(r.text[:r.cursor], r.text[r.cursor:].strip(), suggestions)
        return y

    def already_sent(self, r, suggestions):
        super().already_sent(r, suggestions)
        self._learn(suggestions)


def recorded(Q, rows):
    """Та же очередь, но все ответы попытки запоминаются — для разбора."""
    class Rec(Q):
        def on_response(self, r, suggestions):
            rows.append([r.parser, r.agent, r.block, str(r.raw), r.text, r.cursor, r.extra, [str(t) for t in suggestions]])
            return super().on_response(r, suggestions)

        def already_sent(self, r, suggestions):
            n = len(rows)
            super().already_sent(r, suggestions)
            if len(rows) == n:
                rows.append([r.parser, r.agent, r.block, str(r.raw), r.text, r.cursor, r.extra, [str(t) for t in suggestions]])
    return Rec


async def work(job, out_base):
    import parser.test_parser_en as T
    plain, res = T.RequestQueue, []
    out_dir = os.path.join(out_base, 'limit-mix', job['tag'])
    os.makedirs(out_dir, exist_ok=True)
    P = T.SuffixParserEN(lang=job['language'])
    for n, it in enumerate(job['runs']):
        if n and (it.get('pause') or job.get('pause')):
            await asyncio.sleep(it.get('pause') or job['pause'])
        name, seed, lim = it['mode'], it['seed'], int(it.get('limit') or job['limit'])
        last, rows = {}, []
        base = plain if name == 'map' else type('Q', (MixQueue,), {'opts': job['modes'][name]})
        Q = recorded(base, rows)
        T.RequestQueue = lambda *a, _Q=Q, **k: last.setdefault('q', _Q(*a, **k))
        try:
            s = await T.run_seed(seed, job['country'], job['language'], job.get('city'), lim, 0, os.path.join(out_dir, f'{n:02d}-{name}'), P)
        finally:
            T.RequestQueue = plain
        q = last.get('q')
        used = dict(getattr(q, 'used', {})) if q is not None else {}
        res.append(s)
        with gzip.open(os.path.join(out_dir, f'{n:02d}-{name}', s['dir'], 'answers.jsonl.gz'), 'wt', encoding='utf-8') as f:
            f.write(json.dumps({'seed': seed, 'mode': name, 'limit': lim, 'seconds': s['seconds'], 'used': used, 'aborted': s['aborted']}, ensure_ascii=False) + '\n')
            for r in rows:
                f.write(json.dumps(r, ensure_ascii=False) + '\n')
        ok = sum(v for k, v in s['statuses'].items() if k in ('ok', 'empty'))
        print(f"{n:02d} {name:8} «{seed}», лимит {lim}: {s['seconds']} с; запросов {s['sent_by_queue']}, из них деление {used}, ответов {ok}, повторов {s['retried']}, потеряно {s['lost']}; "
              f"подсказок {s['suggestions']}; в пути {s['in_flight']['median']}; с адреса до {s['ip_max']}; остановлен {s['aborted']}", flush=True)
        if s['aborted']:
            return 1
    print('ВСЁ', flush=True)
    return 0


def pack(path):
    S, out = {}, {'rows': []}
    ix = lambda x: S.setdefault(x, len(S))
    with gzip.open(path, 'rt', encoding='utf-8') as f:
        out['head'] = json.loads(next(f))
        for line in f:
            r = json.loads(line)
            out['rows'].append([ix(r[0]), ix(r[1]), ix(r[2]), ix(r[3]), ix(r[4]), r[5], ix(r[6]), [ix(x) for x in r[7]]])
    out['S'] = list(S)
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    ap.add_argument('--export', action='store_true')
    ap.add_argument('--wait-hours', type=float, default=0)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'limit_mix_en_job.json'), encoding='utf-8'))
    if a.export:
        for f in sorted(glob.glob(os.path.join(a.out_base, 'limit-mix', job['tag'], '*', '*', 'answers.jsonl.gz'))):
            export(f"mix-{job['tag']}-{f.split(os.sep)[-3]}", pack(f))
        return 0
    t0, said, free_since, need = time.time(), '', None, float(job.get('cool_sec', 600))
    while True:
        # why = pool_free(a.out_base) or ('идёт живой разбор' if active('fgs-limit-live') else '')
        why = pool_free(a.out_base)                            # сравнение идёт первым, живой разбор ждёт его (limit_live_en 0.6)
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
    print(f"{time.strftime('%H:%M:%S')} старт: {LIMIT_MIX_EN_BUILD}, попыток {len(job['runs'])}, лимит {job['limit']}", flush=True)
    try:
        return asyncio.run(work(job, a.out_base))
    except Exception as e:                                    # noqa: BLE001 — текст ошибки может содержать подсказку
        print(f'ошибка {place_of(e)}', flush=True)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
