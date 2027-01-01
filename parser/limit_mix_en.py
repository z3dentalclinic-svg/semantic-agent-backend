"""
Limit Mix EN v0.2 — ОПЫТНАЯ очередь: карта тестового парсера (3 000 запросов) + «деление полных ответов» (Andrew 01.01.2027, 05:14: «предложить
точное решение проблемы»). Ни карта, ни очередь parser/request_queue_en.py, ни тестовый парсер не меняются: здесь отдельный класс поверх них.

Правило деления. Ответ на «набрано| слова справа» полный (15 подсказок у chrome) — значит, часть ключей в него не влезла, и порядок внутри ответа
решает, что мы увидим. Такой ответ делится следующей буквой, но только «живой»: с «набранное + буква» уже начиналось слово (или продолжение фразы)
хотя бы в min_seen подсказках этого же прогона. Если все 15 подсказок начинаются одинаково («best …»), делится конец общего начала («best a»,
«best b» …), а не третья буква. Если общее начало дошло до слов справа — перед ними делить нечего. Полный ответ следующего шага делится так же,
пока он не станет неполным: тогда Google показал всё, что знает на это начало.
Такие запросы соревнуются с запросами карты за место в тех же 3 000: вперёд идёт тот, от кого ждём больше новых подсказок. Отдача деления учится
по ходу прогона отдельно для каждого места (перед сидом, внутри, после) и для «сколько раз начало уже встречалось». На узком сиде полных ответов
нет — правило не включается и ничего не стоит.

v0.2: слова самого сида не считаются «живой буквой»; места внутри и после сида; отдача учится по местам; кандидаты лежат по корзинам (выбор
следующего запроса не перебирает всех); для разбора пишутся все ответы попытки (answers.jsonl.gz).

    python -m parser.limit_mix_en --out-base ПАПКА           задание — ops/limit_mix_en_job.json: попытки вперемешку, с правилом и без
    python -m parser.limit_mix_en --out-base ПАПКА --export  зашифрованная выгрузка ответов
"""
import argparse
import asyncio
import collections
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

from parser.limit_live_en import FULL, Lab, active, export, norm, place_of, pool_free                 # noqa: E402
from parser.request_queue_en import Request, RequestQueue                                             # noqa: E402

# LIMIT_MIX_EN_BUILD = 'limit_mix_en_0.1'
LIMIT_MIX_EN_BUILD = 'limit_mix_en_0.2'
DEEP = {'min_seen': 2, 'prior': 6.0, 'kappa': 4.0, 'weight': 1.0, 'depth_chars': 40, 'places': ['перед', 'внутри', 'после'], 'tails': False, 'tail_min': 2}


class MixQueue(RequestQueue):
    """Очередь карты + деление полных ответов. Интерфейс тот же: next_batch, on_response, on_lost, already_sent."""
    opts = dict(DEEP)

    def __init__(self, seed, requests, tables, rules, limit=3000):
        super().__init__(seed, requests, tables, rules, limit)
        self.o = {**DEEP, **self.opts}
        self.sd = norm(seed)
        self.W = self.sd.split()
        self.L = Lab(self.sd, {'cap': 10 ** 9}, None)
        self.live, self.heads, self.seen = collections.Counter(), collections.Counter(), set()
        self.cand, self.asked = {}, set()                              # (набрано, справа) → (вид, начало, место)
        self.by_key = collections.defaultdict(list)                    # начало → кандидаты, которые от него зависят
        self.bucket = collections.defaultdict(list)                    # корзина (вид, место, сколько встречалось) → куча (−встречалось, кандидат)
        self.got_by = collections.defaultdict(lambda: [0.0, 0.0])      # корзина → [новых подсказок, ответов]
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
            if at > 0 and len(w) > at + n:
                h = ' '.join(w[:at]); self.heads[h] += 1
                if self.o['tails'] and self.heads[h] >= self.o['tail_min']:
                    self._add((f'{h} {self.sd} ', ''), 'T', h, 'хвост')
            for i in range(len(w)):
                if w[i] in W:
                    continue
                s = ' '.join(w[i:min(i + 4, at) if at > i else i + 4])
                for m in range(3, min(len(s), 24) + 1):
                    x = s[:m]
                    live[x] += 1
                    if x in by_key:
                        self._touch(x)
        return len(new)

    def _count(self, kind, key):
        return self.heads[key] if kind == 'T' else self.live[key]

    def _class(self, kind, key, place):
        return kind, place, min(6, int(math.log2(max(1, self._count(kind, key)))))

    def _put(self, k):
        kind, key, place = self.cand[k]
        n = self._count(kind, key)
        if kind == 'T' or n >= self.o['min_seen']:
            heapq.heappush(self.bucket[self._class(kind, key, place)], (-n, k))

    def _touch(self, key):
        """Начало встретилось ещё раз: его кандидаты переходят в корзину повыше (старая запись отбрасывается при выборе)."""
        alive = [k for k in self.by_key[key] if k in self.cand]
        if not alive:
            del self.by_key[key]; return
        self.by_key[key] = alive
        for k in alive:
            self._put(k)

    def _add(self, k, kind, key, place):
        if k in self.asked or k in self.cand:
            return
        self.cand[k] = (kind, key, place)
        if kind != 'T':
            self.by_key[key].append(k)
        self._put(k)

    def _open(self, left, right, texts):
        """Полный ответ — поставить в кандидаты его деление."""
        if len(texts) < FULL or len(left) > self.o['depth_chars']:
            return
        for pre, r, place in self.pl:
            if r == right and left.startswith(pre) and len(left) - len(pre) >= 2:
                break
        else:
            return
        for x in self.L.kids(left, texts, pre=pre, stop=right.split()[0] if right else ''):
            self._add((x, right), 'L', x[len(pre):], place)

    def _hope(self, cls):
        """Сколько новых подсказок ждём от запроса этой корзины: среднее корзины, пока его мало — среднее места, вначале — стартовая оценка."""
        ka = self.o['kappa']
        s0, n0 = self.got_by[cls[:2]]
        s, n = self.got_by[cls]
        return self.o['weight'] * (s + ka * (s0 + self.o['prior'] * ka) / (n0 + ka)) / (n + ka)

    def _best(self, want):
        """До want лучших кандидатов: [(ожидание, кандидат)] — они остаются в корзинах, пока их не взяли."""
        out, back = [], []
        for h, cls in sorted(((self._hope(c), c) for c, b in self.bucket.items() if b), reverse=True):
            b, used = self.bucket[cls], set()
            while b and len(out) < want:
                n, k = heapq.heappop(b)
                v = self.cand.get(k)
                if v is None or k in used or -n != self._count(v[0], v[1]):
                    continue                                           # уже ушёл или переехал в другую корзину
                used.add(k); out.append((h, k)); back.append((cls, (n, k)))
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
            kind, key, place = self.cand.pop(c)
            self.asked.add(c)
            left, right = c
            q = f'{left} {right}' if right else left
            r = Request('prefix' if place == 'перед' else 'infix' if place == 'внутри' else 'suffix', 'chrome', 'PDEEP', f'деление\tchrome\tPDEEP\t{place}\tafter', kind,
                        left, q, len(left), source=SimpleNamespace(query=q, cp_override=len(left), extra_params=None, key=key, right=right, place=place))
            self.order.append(-2)
            self.used[f'{kind} {place}' if kind == 'L' else place] += 1
            out.append(r)
        return out

    def on_response(self, r, suggestions):
        if r.block == 'PDEEP':
            new, s = self._learn(suggestions), r.source
            self.known.update(suggestions)
            cls = self._class(r.raw, s.key, s.place)
            for z in (self.got_by[cls], self.got_by[cls[:2]]):
                z[0] += new; z[1] += 1
            if r.raw == 'L':
                self._open(r.value, s.right, suggestions)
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
        why = pool_free(a.out_base) or ('идёт живой разбор' if active('fgs-limit-live') else '')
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
