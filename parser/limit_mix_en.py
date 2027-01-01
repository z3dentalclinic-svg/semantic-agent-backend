"""
Limit Mix EN v0.1 — ОПЫТНАЯ очередь: карта тестового парсера (3 000 запросов) + «деление полных ответов» (Andrew 01.01.2027, 05:14: «предложить
точное решение проблемы»). Ни карта, ни очередь parser/request_queue_en.py, ни тестовый парсер не меняются: здесь отдельный класс поверх них.

Правило деления. Ответ на «набрано| сид» полный (15 подсказок у chrome) — значит, часть ключей в него не влезла. Такой ответ делится следующей
буквой, но только «живой»: с «набранное + буква» уже начиналось слово (или продолжение фразы) хотя бы в min_seen подсказках этого же прогона.
Если все 15 подсказок начинаются одинаково («best …»), делится конец общего начала («best a», «best b» …), а не третья буква. Если общее начало уже
включает сид — делить перед сидом нечего. Полный ответ следующего шага делится так же.
Такие запросы соревнуются с запросами карты за место в тех же 3 000: вперёд идёт тот, от кого ждём больше новых подсказок (отдача деления
учится по ходу прогона). На узком сиде полных ответов нет — правило не включается и ничего не стоит.

    python -m parser.limit_mix_en --out-base ПАПКА           задание — ops/limit_mix_en_job.json: попытки вперемешку, с правилом и без
"""
import argparse
import asyncio
import collections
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

from parser.limit_live_en import ABC, FULL, Lab, living, neighbours, norm, pool_free, slug_of      # noqa: E402
from parser.request_queue_en import Request, RequestQueue                                             # noqa: E402

LIMIT_MIX_EN_BUILD = 'limit_mix_en_0.1'
DEEP = {'letters': True, 'words': False, 'min_seen': 2, 'prior': 6.0, 'kappa': 4.0, 'weight': 0.82, 'word_min': 6, 'word_weight': 0.82, 'depth_chars': 24}


class MixQueue(RequestQueue):
    """Очередь карты + деление полных ответов. Интерфейс тот же: next_batch, on_response, on_lost, already_sent."""
    opts = dict(DEEP)

    def __init__(self, seed, requests, tables, rules, limit=3000):
        super().__init__(seed, requests, tables, rules, limit)
        self.o = {**DEEP, **self.opts}
        self.L = Lab(seed, {'cap': 10 ** 9}, None)
        self.tail = ' ' + self.L.seed
        self.live, self.seen, self.cand, self.asked = collections.Counter(), set(), {}, set()
        self.nei, self.taken = collections.Counter(), set()
        self.got_by = collections.defaultdict(lambda: [0.0, 0.0])      # вид запроса → [новых подсказок, ответов]
        self.used = collections.Counter()
        self.turn = 0

    # ── что известно по подсказкам прогона ──
    def _learn(self, texts):
        new = {norm(t) for t in texts} - self.seen
        self.seen |= new
        for t, v in living(self.L, new).items():
            self.live[t] += v
        if self.o['words']:
            self.nei.update(neighbours(self.L, new))
        return len(new)

    def _open(self, left, right, texts):
        """Полный ответ — поставить в кандидаты его деление."""
        if len(texts) < FULL or len(left) < 2 or len(left) > self.o['depth_chars'] or right != self.L.seed or not self.o['letters']:
            return
        for x in self.L.kids(left, texts):
            k = (x, right)
            if k not in self.asked and k not in self.cand:
                self.cand[k] = 'L'

    def _words(self):
        for w, n in self.nei.items():
            if n >= self.o['word_min'] and w not in self.taken:
                self.taken.add(w)
                for c in ABC:
                    self.cand.setdefault((c, f'{w} {self.L.seed}'), 'W')

    def _class(self, k, kind):
        return ('L', min(6, int(math.log2(max(1, self.live[k[0]]))))) if kind == 'L' else ('W', k[1])

    def _hope(self, k, kind):
        """Сколько новых подсказок ждём: среднее по такому же виду запросов этого прогона, вначале — стартовая оценка."""
        o = self.o
        if kind == 'L':
            if self.live[k[0]] < o['min_seen']:
                return -1.0
            s, n = self.got_by[self._class(k, kind)]
            return o['weight'] * (s + o['prior'] * o['kappa']) / (n + o['kappa'])
        s0, n0 = self.got_by[('W', None)]
        base = (s0 + o['prior'] * o['kappa']) / (n0 + o['kappa'])
        s, n = self.got_by[self._class(k, kind)]
        return o['word_weight'] * (s + base * 3) / (n + 3)

    # ── очередь ──
    def next_batch(self, k=None, agents=None):
        want = min(k or self.p['batch'], self.limit - len(self.order))
        if want <= 0:
            return []
        self.turn += 1
        if self.o['words'] and self.turn % 5 == 0:
            self._words()
        v = self.scores()
        top = sorted(heapq.nlargest(want, v[v > 0].tolist()), reverse=True)
        kids = [x for x in heapq.nlargest(want, ((self._hope(c, kd), c) for c, kd in self.cand.items())) if x[0] > 0]
        i = j = 0
        while i + j < want and (i < len(top) or j < len(kids)):
            if j < len(kids) and (i >= len(top) or kids[j][0] >= top[i]):
                j += 1
            else:
                i += 1
        out = super().next_batch(i, agents) if i else []
        for _h, c in kids[:j]:
            kind = self.cand.pop(c)
            self.asked.add(c)
            left, right = c
            r = Request('prefix', 'chrome', 'PDEEP', f'prefix\tchrome\tPDEEP\t{kind}\tafter', kind, left, f'{left} {right}', len(left),
                        source=SimpleNamespace(query=f'{left} {right}', cp_override=len(left), extra_params=None))
            self.order.append(-2)
            self.used[kind] += 1
            out.append(r)
        return out

    def on_response(self, r, suggestions):
        if r.block == 'PDEEP':
            new = self._learn(suggestions)
            self.known.update(suggestions)
            c = (r.value, r.text[len(r.value) + 1:])
            z = self.got_by[self._class(c, r.raw)]
            z[0] += new; z[1] += 1
            if r.raw == 'W':
                z = self.got_by[('W', None)]
                z[0] += new; z[1] += 1
            self._open(c[0], c[1], suggestions)
            return new
        y = super().on_response(r, suggestions)
        self._learn(suggestions)
        if r.agent == 'chrome' and not r.extra and r.cursor > 0 and r.text[r.cursor:] == self.tail:
            self._open(r.text[:r.cursor], self.L.seed, suggestions)
        return y

    def already_sent(self, r, suggestions):
        super().already_sent(r, suggestions)
        self._learn(suggestions)


async def work(job, out_base):
    import parser.test_parser_en as T
    plain, res = T.RequestQueue, []
    out_dir = os.path.join(out_base, 'limit-mix', job['tag'])
    os.makedirs(out_dir, exist_ok=True)
    P = T.SuffixParserEN(lang=job['language'])
    for n, it in enumerate(job['runs']):
        if n and job.get('pause'):
            await asyncio.sleep(job['pause'])
        name, seed = it['mode'], it['seed']
        last = {}
        if name == 'map':
            T.RequestQueue = plain
        else:
            opts = job['modes'][name]

            class Q(MixQueue):
                pass
            Q.opts = opts
            T.RequestQueue = lambda *a, _Q=Q, **k: last.setdefault('q', _Q(*a, **k))
        try:
            s = await T.run_seed(seed, job['country'], job['language'], job.get('city'), int(it.get('limit') or job['limit']), 0,
                                 os.path.join(out_dir, f'{n:02d}-{name}'), P)
        finally:
            T.RequestQueue = plain
        used = dict(last['q'].used) if last.get('q') is not None else {}
        res.append(s)
        ok = sum(v for k, v in s['statuses'].items() if k in ('ok', 'empty'))
        print(f"{n:02d} {name:10} «{seed}»: {s['seconds']} с; запросов {s['sent_by_queue']}, из них деление {used}, ответов {ok}, повторов {s['retried']}, потеряно {s['lost']}; "
              f"подсказок {s['suggestions']}; в пути {s['in_flight']['median']}; с адреса до {s['ip_max']}; остановлен {s['aborted']}", flush=True)
        if s['aborted']:
            break
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'limit_mix_en_job.json'), encoding='utf-8'))
    why = pool_free(a.out_base)
    if why:
        print(f'пул занят: {why} — не запущено'); return 1
    print(f"{LIMIT_MIX_EN_BUILD}: попыток {len(job['runs'])}, лимит {job['limit']}", flush=True)
    try:
        return asyncio.run(work(job, a.out_base))
    except Exception as e:                                    # noqa: BLE001 — текст ошибки может содержать подсказку
        tb, where = e.__traceback__, ''
        while tb is not None:
            where = f'{os.path.basename(tb.tb_frame.f_code.co_filename)}:{tb.tb_lineno}'; tb = tb.tb_next
        print(f'ошибка {type(e).__name__} в {where}', flush=True)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
