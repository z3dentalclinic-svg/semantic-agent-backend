"""
Net Live EN v0.1 — живые тесты пропускной способности (ТЗ Andrew 31.12.2026 «сетевые решения для пропускной способности EN-парсера»).
ОТДЕЛЬНЫЙ запуск: карты, парсеры, фильтры и сервис не меняются. Платных запросов нет, ответы как ключи не сохраняются.

Правила, зашитые в код:
  — рискованные тесты (быстрее нынешнего темпа) идут только на тестовой группе GROUP из шести адресов: трёх чувствительных и трёх выносливых;
  — весь пул — только на нынешнем темпе (_proven_tempo, 2 одновременных запроса на адрес);
    v0.9: быстрый темп всем пулом — отдельный вид теста poolfast, только с ключом ok в задании (разрешение Andrew в чате), первый 403 останавливает весь прогон;
  — первый 403 или пять сбоев подряд на любом адресе останавливают тест;
  — всего не больше 300 000 запросов и не больше 6 заблокированных адресов за всё время (учёт — out/net-live/ledger.json);
  — перед тестом: не идёт ли прогон EN-парсеров, проба пула; после теста — проба ещё раз.
Запросы — обычные запросы карты: 13 рабочих сидов, буквы и пары букв после сида, агенты chrome и firefox, заголовки и параметры парсера.
Маскировки под людей нет: ни подмены отпечатков, ни обхода капчи.
На экран — только числа; адреса — метками ip01…ip50.
Задание — ops/net_live_en_job.json (список tests).
"""
import argparse
import asyncio
import calendar
import collections
import gzip
import hashlib
import json
import os
import random
import re
import ssl
import sys
import time

for _p in (os.environ.get('NET_EXTRA_SITE'),):                                            # h2 для проверки HTTP/2 — отдельной папкой, окружение сервиса не меняется
    if _p and os.path.isdir(_p) and _p not in sys.path:
        sys.path.append(_p)

import httpx
import numpy as np

from parser.deep_prefix_en import ROOT, busy
from parser.suffix_parser_en import FAIL_OK_STATUSES, SuffixParserEN, _resolve_geo
from utils.proxy_pool import ProxyPool

# NET_LIVE_EN_BUILD = 'net_live_en_0.1'
# NET_LIVE_EN_BUILD = 'net_live_en_0.2'
# NET_LIVE_EN_BUILD = 'net_live_en_0.3'
# NET_LIVE_EN_BUILD = 'net_live_en_0.4'
# NET_LIVE_EN_BUILD = 'net_live_en_0.5'
# NET_LIVE_EN_BUILD = 'net_live_en_0.6'
# NET_LIVE_EN_BUILD = 'net_live_en_0.8'
NET_LIVE_EN_BUILD = 'net_live_en_0.9'   # v0.9: один прогон всем пулом на быстрой паузе с разрешения Andrew (poolfast), счёт запросов чужих прогонов за 15 минут, отдельная проба пула (probe)   # v0.7: время ответа по адресам сегодня (byip); v0.8: общая очередь с соединениями, открытыми до старта   # v0.6: сбои сети по адресам из записей всех тестов (errs)   # v0.5: новый клиент на каждый всплеск (fresh), проверка сессии клиента: cookie против соединения (session)   # v0.4: этапы без пересоздания клиентов («этапы+»), расписание запросов на адресе (sched)   # v0.3: разбор сохранённых записей (peek), проба отдыхающих адресов в общем задании   # v0.2: отдых с последнего запроса (rest_since), сравнение библиотек (http), темп безопасных тестов ограничен кодом
GROUP = ('ip02', 'ip22', 'ip40', 'ip12', 'ip14', 'ip19')                                  # три быстрых («чувствительных») и три выносливых
SLOW = set(json.load(open(os.path.join(ROOT, 'ops', 'pace_stats_en_job.json'), encoding='utf-8'))['slow_ips'])
MAX_TOTAL, MAX_BLOCKED, FAILS_ROW = 300_000, 6, 5
ABC = 'abcdefghijklmnopqrstuvwxyz'
med = lambda a: float(np.median(a)) if len(a) else 0.0
pct = lambda a, p: float(np.percentile(a, p)) if len(a) else 0.0


class Ledger:
    """Учёт: сколько отправлено, кто заблокирован, время запросов каждого адреса (для счёта за 15 минут)."""

    def __init__(self, base):
        self.base = base; self.dir = os.path.join(base, 'net-live'); os.makedirs(self.dir, exist_ok=True)
        self.path = os.path.join(self.dir, 'ledger.json')
        try:
            self.d = json.load(open(self.path, encoding='utf-8'))
        except Exception:                                                                 # noqa: BLE001
            self.d = {'total': 0, 'blocked': [], 'tests': [], 'times': {}}
        self.rpath = os.path.join(self.dir, 'recover.json')                               # пишет только фоновая проба восстановления: два процесса не затирают учёт друг друга
        self.merge()

    def merge(self):
        """Подхватить итоги фоновой пробы: кто отошёл."""
        try:
            self.r = json.load(open(self.rpath, encoding='utf-8'))
        except Exception:                                                                 # noqa: BLE001
            self.r = {'sent': 0, 'ips': {}}
        for b in self.d['blocked']:
            b.update(self.r['ips'].get(f"{b['ip']}@{b['at']:.0f}") or {})

    @property
    def total(self):
        return self.d['total'] + self.r['sent']

    def add(self, rec):
        self.d['total'] += len(rec)
        now = time.time()
        for r in rec:
            self.d['times'].setdefault(r['ip'], []).append(round(r['t'], 3))
        for k in list(self.d['times']):
            self.d['times'][k] = sorted(x for x in self.d['times'][k] if x > now - 7200)
        self.save()

    def c900(self, ip, t=None):
        t = t or time.time()
        return sum(1 for x in self.d['times'].get(ip, ()) if t - 900 <= x <= t)

    def blocked_ips(self):
        return {b['ip'] for b in self.d['blocked']}

    def resting(self):
        return {b['ip'] for b in self.d['blocked'] if not b.get('free_at')}

    def save(self):
        tmp = self.path + '.tmp'
        with open(tmp, 'w', encoding='utf-8') as f:
            json.dump(self.d, f)
        os.replace(tmp, self.path)


def queries(offset=0):
    """Обычные запросы карты: по очереди 13 сидов, буква и пара букв после сида; chrome и firefox."""
    seeds = list(json.load(open(os.path.join(ROOT, 'ops', 'chain_en_seeds.json'), encoding='utf-8'))['seeds'])
    tails = [a for a in ABC] + [a + b for a in ABC for b in ABC]
    out = [(f'{s} {t}', ag) for t in tails for ag in ('chrome', 'firefox') for s in seeds]
    k = offset % len(out)
    return out[k:] + out[:k]


class Lab:
    def __init__(self, base):
        self.p = SuffixParserEN(); self.led = Ledger(base)
        px = list(dict.fromkeys(ProxyPool.get_all_proxies()))
        self.px = {f'ip{i + 1:02d}': u for i, u in enumerate(px)}
        _c, self.uule, _n = _resolve_geo('ie', None)
        self.ctx = ssl.create_default_context(cafile=__import__('certifi').where())
        self.stop = None; self.why = ''; self.fails = collections.Counter()

    def client(self, ip, http2=False, shared=True):
        kw = {'proxy': self.px[ip], 'http2': http2}
        if shared:
            kw['verify'] = self.ctx if not http2 else self._ctx2()
        return httpx.AsyncClient(**kw)

    def _ctx2(self):
        c = ssl.create_default_context(cafile=__import__('certifi').where()); c.set_alpn_protocols(['h2', 'http/1.1']); return c

    async def fetch(self, c, q, agent, host='www.google.com', timeout=10.0, gl='ie', extra=None):
        prm = {'q': q, 'client': agent, 'hl': 'en', 'gl': gl, 'ie': 'utf-8', 'oe': 'utf-8'}
        if gl == 'ie' and self.uule:
            prm['uule'] = self.uule
        if agent != 'firefox':
            prm['cp'] = len(q)
        prm.update(extra or {})
        h = self.p._headers_for(c, agent, 'en', gl, None, None)
        t0 = time.time(); p0 = time.perf_counter()
        try:
            r = await c.get(f'https://{host}/complete/search', params=prm, headers=h, timeout=timeout)
        except Exception as e:                                                            # noqa: BLE001
            return {'t': t0, 'd': time.perf_counter() - p0, 'st': f'error:{type(e).__name__}', 'n': 0, 'h': None, 'v': ''}
        d = time.perf_counter() - p0
        if r.status_code != 200:
            return {'t': t0, 'd': d, 'st': 'rate_limit' if r.status_code == 429 else f'http_{r.status_code}', 'n': 0, 'h': None, 'v': r.http_version}
        try:
            it = self.p._parse_suggest_meta(r)
        except Exception:                                                                 # noqa: BLE001
            it = None
        if it is None:
            return {'t': t0, 'd': d, 'st': 'parse_error', 'n': 0, 'h': None, 'v': r.http_version}
        tx = [x['text'] for x in it if not x['trend']]
        return {'t': t0, 'd': d, 'st': 'ok' if tx else 'empty', 'n': len(tx), 'h': hashlib.md5('|'.join(tx).encode()).hexdigest()[:12], 'v': r.http_version}

    def note(self, ip, r, rec, step, ag, q):
        """Запись ответа и правило остановки."""
        r.update(ip=ip, step=step, ag=ag, q=hash((q, ag))); rec.append(r)
        if r['st'] in FAIL_OK_STATUSES:
            self.fails[ip] = 0; return
        if r['st'] == 'http_400':
            return
        self.fails[ip] += 1
        if r['st'] in ('http_403', 'rate_limit') or self.fails[ip] >= FAILS_ROW:
            if r['st'] in ('http_403', 'rate_limit') and ip not in {b['ip'] for b in self.led.d['blocked'] if not b.get('free_at')}:
                self.led.d['blocked'].append({'ip': ip, 'at': r['t'], 'step': step, 'sent_test': sum(1 for x in rec if x['ip'] == ip), 'st': r['st']})
            if not self.stop.is_set():
                self.why = f"{ip}: {r['st']}" + ('' if r['st'] in ('http_403', 'rate_limit') else f' ({FAILS_ROW} сбоев подряд)')
                self.stop.set()

    async def rate(self, ip, c, qs, rate, dur, cap, rec, step, **kw):
        """Ровный ход: запрос каждые 1/rate с, не больше cap одновременно."""
        lp = asyncio.get_running_loop(); t0 = lp.time(); k = 0; run = set(); sem = asyncio.Semaphore(cap)

        async def one(q, ag):
            try:
                self.note(ip, await self.fetch(c, q, ag, **kw), rec, step, ag, q)
            finally:
                sem.release()
        while not self.stop.is_set():
            t = t0 + k / rate
            if t >= t0 + dur:
                break
            if t > lp.time():
                await asyncio.sleep(t - lp.time())
            await sem.acquire()
            if self.stop.is_set() or lp.time() >= t0 + dur:
                sem.release(); break
            q, ag = next(qs); tk = asyncio.ensure_future(one(q, ag)); run.add(tk); tk.add_done_callback(run.discard); k += 1
        if run:
            await asyncio.gather(*list(run), return_exceptions=True)

    async def loop(self, ip, c, qs, pause, dur, conc, rec, step, **kw):
        """Замкнутый ход, как в парсере: conc потоков, пауза перед каждым запросом."""
        lp = asyncio.get_running_loop(); end = lp.time() + dur

        async def w():
            while not self.stop.is_set() and lp.time() < end:
                if pause[1] > 0:
                    await asyncio.sleep(random.uniform(*pause))
                if self.stop.is_set() or lp.time() >= end:
                    break
                q, ag = next(qs); self.note(ip, await self.fetch(c, q, ag, **kw), rec, step, ag, q)
        await asyncio.gather(*[w() for _ in range(conc)])

    async def warm(self, ip, c, n, rec, step):
        """Открыть n соединений заранее: n одновременных запросов."""
        qs = queries(random.randrange(18000))
        rs = await asyncio.gather(*[self.fetch(c, *qs[i]) for i in range(n)])
        for i, r in enumerate(rs):
            self.note(ip, r, rec, step + ':warm', qs[i][1], qs[i][0])

    def table(self, rec, step, dur, base=None):
        """Итог ступени по адресам."""
        rows = [r for r in rec if r['step'] == step]
        out = []
        for ip in dict.fromkeys(r['ip'] for r in rows):
            q = [r for r in rows if r['ip'] == ip]; ok = [r for r in q if r['st'] in FAIL_OK_STATUSES]; d = [r['d'] * 1000 for r in ok]
            out.append(f"{ip}{'*' if ip in SLOW else ''} {len(q)} ({len(q) / max(1e-9, dur):.1f}/с) {med(d):.0f}/{pct(d, 90):.0f} мс, за 15 мин {self.led.c900(ip) + len([r for r in rec if r['ip'] == ip and not r.get('saved')])}")
        st = collections.Counter(r['st'] for r in rows)
        ok = [r for r in rows if r['st'] in FAIL_OK_STATUSES]
        same = ''
        if base is not None:
            pairs = [(base[r['q']], r['h']) for r in ok if r['q'] in base]
            if pairs:
                same = f"; те же запросы, что на первой ступени: {len(pairs)}, ответ совпал полностью у {np.mean([a == b for a, b in pairs]):.0%}"
        print(f"   итого {len(rows)} запросов, {len(rows) / max(1e-9, dur):.0f}/с; ответы {dict(st)}; подсказок на запрос {np.mean([r['n'] for r in ok]) if ok else 0:.2f}, пустых {np.mean([r['st'] == 'empty' for r in ok]) if ok else 0:.1%}{same}", flush=True)
        print('   ' + '; '.join(out), flush=True)

    def flush(self, rec, name):
        new = [r for r in rec if not r.get('saved')]
        self.led.add(new)
        with gzip.open(os.path.join(self.led.dir, f'{name}-{int(time.time())}.jsonl.gz'), 'wt', encoding='utf-8') as f:
            for r in new:
                f.write(json.dumps({k: r[k] for k in ('t', 'd', 'ip', 'st', 'n', 'ag', 'step', 'v')}) + '\n')
        for r in new:
            r['saved'] = 1


async def t_env(lab, t):
    """Без запросов к Google: сервер, IPv6, цена создания соединений, раскладка адресов по подсетям."""
    import socket
    from urllib.parse import urlsplit
    print(f"   процессоров {os.cpu_count()}, загрузка {os.getloadavg()}, httpx {httpx.__version__}", flush=True)
    try:
        import h2
        print(f"   h2 {h2.__version__} — HTTP/2 доступен", flush=True)
    except ImportError:
        print('   h2 нет — HTTP/2 недоступен', flush=True)
    v6 = False
    try:
        s = socket.socket(socket.AF_INET6, socket.SOCK_DGRAM); s.connect(('2001:4860:4860::8888', 53)); a = s.getsockname()[0]; s.close()
        v6 = not a.startswith('fe80')
    except OSError:
        pass
    hosts = [urlsplit(u).hostname for u in lab.px.values()]
    print(f"   IPv6: у сервера {'есть' if v6 else 'нет'}; в пуле адресов IPv6 {sum(':' in (h or '') for h in hosts)} из {len(hosts)}", flush=True)
    for nm, kw in (('как сейчас (сертификаты читаются каждый раз)', {}), ('общий SSL-контекст', {'verify': lab.ctx})):
        t0 = time.perf_counter(); cs = [httpx.AsyncClient(proxy=u, **kw) for u in lab.px.values()]; dt = time.perf_counter() - t0
        t1 = time.perf_counter()
        for c in cs:
            await c.aclose()
        print(f"   создать {len(cs)} клиентов httpx, {nm}: {dt:.2f} с; закрыть {time.perf_counter() - t1:.2f} с", flush=True)
    g24, g16 = collections.defaultdict(list), collections.defaultdict(list)
    for lb, h in zip(lab.px, hosts):
        g24['.'.join(h.split('.')[:3])].append(lb); g16['.'.join(h.split('.')[:2])].append(lb)
    f = lambda g: ' | '.join(','.join(x + ('*' if x in SLOW else '') for x in v) for v in sorted(g.values(), key=len, reverse=True) if len(v) > 1)
    print(f"   подсетей /24: {len(g24)}, /16: {len(g16)}; вместе в одной /24: {f(g24) or 'нет'}; вместе в одной /16: {f(g16) or 'нет'}", flush=True)
    # владелец сети и страна: DNS-справочник Team Cymru, на экран — только счёт
    def asn(h):
        try:
            import subprocess
            r = subprocess.run(['dig', '+short', '+time=3', '+tries=1', 'TXT', '.'.join(reversed(h.split('.'))) + '.origin.asn.cymru.com'], capture_output=True, text=True, timeout=8).stdout
            x = r.strip().split('\n')[0].strip('"').split('|')
            return (x[0].strip().split()[0], x[2].strip()) if len(x) >= 3 else ('?', '?')
        except Exception:                                                                 # noqa: BLE001
            return ('?', '?')
    A = {lb: await asyncio.to_thread(asn, h) for lb, h in zip(lab.px, hosts)}
    by = collections.defaultdict(list)
    for lb, v in A.items():
        by[v].append(lb)
    for (a, cc), v in sorted(by.items(), key=lambda kv: -len(kv[1])):
        print(f"   сеть AS{a} ({cc}): {len(v)} адресов, из них чувствительных {sum(x in SLOW for x in v)}: {','.join(v)}", flush=True)


async def t_ladder(lab, t):
    """Ступени по 20 секунд: от нынешнего темпа вверх, между ступенями отдых."""
    ips = t['ips']; rec, base = [], {}
    cs = {ip: lab.client(ip) for ip in ips}
    try:
        for i, r in enumerate(t['rates']):
            if lab.stop.is_set():
                break
            step = f"{r}/с"; cap = max(2, int(np.ceil(r * t.get('cap_sec', 0.6))))
            if t.get('warm', True):
                await asyncio.gather(*[lab.warm(ip, cs[ip], min(cap, 8), rec, step) for ip in ips])
                await asyncio.sleep(1)
            c0, t0 = time.process_time(), time.time()
            its = {ip: iter(queries(t.get('offset', 0) + j * 900)) for j, ip in enumerate(ips)}    # на каждой ступени — те же запросы с начала списка адреса
            await asyncio.gather(*[lab.rate(ip, cs[ip], its[ip], r, t['dur'], cap, rec, step) for ip in ips])
            cpu, wall = time.process_time() - c0, time.time() - t0
            if i == 0:
                base = {x['q']: x['h'] for x in rec if x['st'] in FAIL_OK_STATUSES}
            n = sum(1 for x in rec if x['step'] == step)
            print(f"   — ступень {r} запр./с на адрес, {t['dur']} с, не больше {cap} сразу; процессор {cpu / max(1, n) * 1000:.2f} мс на запрос, {cpu / wall:.0%} ядра", flush=True)
            lab.table(rec, step, t['dur'], base if i else None)
            lab.flush(rec, t['name'])
            if i + 1 < len(t['rates']) and not lab.stop.is_set():
                await asyncio.sleep(t['rest'])
    finally:
        for c in cs.values():
            await c.aclose()
    return rec


async def t_bursts(lab, t):
    """Повторные всплески, как у пользователей: rate × dur, затем отдых (список отдыхов в секундах)."""
    ips = t['ips']; rec = []
    cs = {ip: lab.client(ip) for ip in ips}
    its = {ip: iter(queries(t.get('offset', 0) + j * 2500)) for j, ip in enumerate(ips)}
    cap = max(2, int(np.ceil(t['rate'] * t.get('cap_sec', 0.6))))
    try:
        for i, rest in enumerate([0] + list(t['rests'])):
            if rest:
                await asyncio.sleep(rest)
            if lab.stop.is_set():
                break
            step = f'всплеск {i + 1}'
            if t.get('fresh') and i:                                                      # v0.5: новый клиент (чистые cookie) на каждый всплеск, как у нового прогона
                for c in cs.values():
                    await c.aclose()
                cs = {ip: lab.client(ip) for ip in ips}
            await asyncio.gather(*[lab.rate(ip, cs[ip], its[ip], t['rate'], t['dur'], cap, rec, step) for ip in ips])
            ck = collections.Counter(len({k.name for k in c.cookies.jar}) for c in cs.values())
            print(f"   — {step} (отдых перед ним {rest} с): {t['rate']} запр./с × {t['dur']} с; {'новый клиент' if t.get('fresh') or not i else 'тот же клиент'}; cookie у клиента: {dict(ck)}", flush=True)
            lab.table(rec, step, t['dur']); lab.flush(rec, t['name'])
    finally:
        for c in cs.values():
            await c.aclose()
    return rec


async def t_budget(lab, t):
    """Ровный ход до первого 403: сколько запросов адрес выдерживает подряд. Соединение меняется каждые 250 запросов, как в парсере."""
    ips = t['ips']; rec = []
    its = {ip: iter(queries(t.get('offset', 0) + j * 5000)) for j, ip in enumerate(ips)}
    cap = max(2, int(np.ceil(t['rate'] * t.get('cap_sec', 0.6))))
    start = {ip: lab.led.c900(ip) for ip in ips}
    print('   за последние 15 минут до теста: ' + ', '.join(f'{ip} {n}' for ip, n in start.items()), flush=True)
    chunk = 250 / t['rate']; t0 = time.time(); k = 0
    while not lab.stop.is_set() and time.time() - t0 < t['max_sec']:
        cs = {ip: lab.client(ip) for ip in ips}; k += 1
        try:
            await asyncio.gather(*[lab.rate(ip, cs[ip], its[ip], t['rate'], min(chunk, t['max_sec'] - (time.time() - t0)), cap, rec, 'ровный ход') for ip in ips])
        finally:
            for c in cs.values():
                await c.aclose()
        lab.flush(rec, t['name'])
        if k % 4 == 0:
            print('   … ' + f"{time.time() - t0:.0f} с: " + ', '.join(f"{ip} {sum(1 for r in rec if r['ip'] == ip)}" for ip in ips), flush=True)
    dur = time.time() - t0
    for ip in ips:
        q = [r for r in rec if r['ip'] == ip]; f = next((i for i, r in enumerate(sorted(q, key=lambda r: r['t'])) if r['st'] in ('http_403', 'rate_limit')), None)
        d = [r['d'] * 1000 for r in q if r['st'] in FAIL_OK_STATUSES]
        t403 = next((r['t'] for r in sorted(q, key=lambda r: r['t']) if r['st'] in ('http_403', 'rate_limit')), None)
        print(f"   {ip}{'*' if ip in SLOW else ''}: отправлено {len(q)} за {dur:.0f} с ({len(q) / dur:.1f}/с), медиана {med(d):.0f} мс; " +
              (f"первый 403 на запросе № {f + 1}, за 15 минут к нему {lab.led.c900(ip, t403)}" if f is not None else f"403 нет, за 15 минут {lab.led.c900(ip)}"), flush=True)
    return rec


async def t_conn(lab, t):
    """Соединения: способы сравниваются вперемешку на одном темпе (не быстрее нынешнего)."""
    ips = t['ips']; rec = []
    res = collections.defaultdict(list); first = collections.defaultdict(list); ver = collections.Counter()
    pool = queries(t.get('offset', 0)); k = 0
    for rnd in range(t['rounds']):
        order = list(t['modes']); random.shuffle(order)
        for mode in order:
            if lab.stop.is_set():
                break
            cs = {ip: lab.client(ip, http2=(mode == 'h2')) for ip in ips}

            async def one(ip, off):
                for i in range(t['n']):
                    if lab.stop.is_set():
                        return
                    q, ag = pool[(off + i) % len(pool)]
                    r = await lab.fetch(cs[ip], q, ag); lab.note(ip, r, rec, mode, ag, q)
                    if r['st'] in FAIL_OK_STATUSES:
                        (res if i else first)[mode].append((ip, r['d'])); ver[(mode, r['v'])] += 1
                    await asyncio.sleep(t['pause'])
            await asyncio.gather(*[one(ip, k + j * 700) for j, ip in enumerate(ips)]); k += t['n']
            for c in cs.values():
                await c.aclose()
    for mode in t['modes']:
        v = [d * 1000 for _, d in res[mode]]; f = [d * 1000 for _, d in first[mode]]
        by = {ip: med([d * 1000 for i, d in res[mode] if i == ip]) for ip in ips}
        print(f"   {mode}: запросов {len(v)}, медиана {med(v):.0f}, 90% {pct(v, 90):.0f} мс; первый запрос соединения {med(f):.0f} мс; протокол {[k[1] for k in ver if k[0] == mode]}; по адресам " + ', '.join(f'{a} {b:.0f}' for a, b in by.items()), flush=True)
    st = collections.Counter(r['st'] for r in rec); print(f"   ответы {dict(st)}", flush=True)
    lab.flush(rec, t['name'])
    return rec


async def t_variants(lab, t):
    """Один и тот же запрос разными вариантами (страна, узел, доп. параметр) вперемешку на темпе не быстрее нынешнего."""
    ips = t['ips']; rec = []; res = collections.defaultdict(list); h = collections.defaultdict(dict)
    cs = {ip: lab.client(ip) for ip in ips}; pool = queries(t.get('offset', 0))

    async def one(ip, off):
        for i in range(t['n']):
            q, ag = pool[(off + i) % len(pool)]
            vs = list(enumerate(t['variants'])); random.shuffle(vs)
            for vi, v in vs:
                if lab.stop.is_set():
                    return
                a = v.get('agent') or ag
                r = await lab.fetch(cs[ip], q, a, host=v.get('host', 'www.google.com'), gl=v.get('gl', 'ie'), extra=v.get('extra'))
                nm = v['name']; lab.note(ip, r, rec, nm, a, q); res[nm].append((ip, r['d'], r['st'], r['n'])); h[nm][(ip, i)] = r['h']
                await asyncio.sleep(t['pause'])
    await asyncio.gather(*[one(ip, j * 900) for j, ip in enumerate(ips)])
    b = t['variants'][0]['name']
    for v in t['variants']:
        nm = v['name']; q = res[nm]; ok = [x for x in q if x[2] in FAIL_OK_STATUSES]
        same = [h[nm][k] == h[b][k] for k in h[nm] if k in h[b] and h[nm][k] and h[b][k]]
        fast = [x[1] * 1000 for x in ok if x[0] in SLOW]; hardy = [x[1] * 1000 for x in ok if x[0] not in SLOW]
        print(f"   {nm}: ответы {dict(collections.Counter(x[2] for x in q))}; медиана {med([x[1] * 1000 for x in ok]):.0f} мс (быстрые {med(fast):.0f}, выносливые {med(hardy):.0f}); подсказок на запрос {np.mean([x[3] for x in ok]) if ok else 0:.1f}; "
              f"ответ как у «{b}» — {np.mean(same) if same else 0:.0%}", flush=True)
    for c in cs.values():
        await c.aclose()
    lab.flush(rec, t['name'])
    return rec


async def t_queue(lab, t):
    """Весь пул на нынешнем темпе: этапы по очереди (как в парсере) против одной общей очереди. Тот же объём запросов."""
    from parser.missed_endpoint_en import _proven_tempo
    tp = _proven_tempo(); live = [ip for ip in lab.px if ip not in lab.led.resting() and ip not in set(t.get('exclude') or ())]
    pause = lambda ip: tp['ip_pause'].get(ip, tp['stage_pause'])
    rec = []; pool = queries(t.get('offset', 0)); k = 0

    async def stage(plan, cs, name, resend=None):
        q = collections.deque(plan)

        async def w(ip):
            while q and not lab.stop.is_set():
                await asyncio.sleep(random.uniform(*pause(ip)))
                if not q:
                    return
                x, ag = q.popleft()
                r = await lab.fetch(cs[ip], x, ag, timeout=resend or 10.0); lab.note(ip, r, rec, name, ag, x)
                if resend and str(r['st']).startswith('error:'):
                    q.append((x, ag))
        await asyncio.gather(*[w(ip) for ip in cs for _ in range(2)])
    for rnd in range(t.get('rounds', 1)):
        for mode in t['modes']:
            if lab.stop.is_set():
                break
            n = t['total']; plan = [pool[(k + i) % len(pool)] for i in range(n)]; k += n
            name = f"{mode} {rnd + 1}"; t0 = time.time()
            if mode == 'этапы+':                                                          # v0.4: те же этапы, но клиенты живут весь прогон, общий SSL-контекст, таймаут 2 с
                m = t['stages']; cs = {ip: lab.client(ip) for ip in live}
                for s in range(m):
                    await stage(plan[s * n // m:(s + 1) * n // m], cs, name, resend=2.0)
                for c in cs.values():
                    await c.aclose()
            elif mode == 'этапы':
                m = t['stages']
                for s in range(m):
                    cs = {ip: httpx.AsyncClient(proxy=lab.px[ip]) for ip in live}         # как в run_stage: новые клиенты на каждый этап
                    await stage(plan[s * n // m:(s + 1) * n // m], cs, name)
                    for c in cs.values():
                        await c.aclose()
            elif mode == 'общая, соединения заранее':                                     # v0.8: по два соединения на адрес открываются до старта лёгким запросом /generate_204 (не подсказки)
                cs = {ip: lab.client(ip) for ip in live}; bad = []

                async def pre(ip):
                    try:
                        await cs[ip].get('https://www.google.com/generate_204', timeout=2.0)
                    except Exception as e:                                                # noqa: BLE001
                        bad.append(type(e).__name__)
                await asyncio.gather(*[pre(ip) for ip in live for _ in range(2)]); lab.led.d['total'] += 2 * len(live)
                print(f"   соединения открыты за {time.time() - t0:.2f} с, не открылось {len(bad)} из {2 * len(live)}", flush=True)
                await asyncio.sleep(0.2); t0 = time.time()
                await stage(plan, cs, name, resend=2.0)
                for c in cs.values():
                    await c.aclose()
            else:
                cs = {ip: lab.client(ip) for ip in live}
                await stage(plan, cs, name, resend=2.0)
                for c in cs.values():
                    await c.aclose()
            dt = time.time() - t0; q = [r for r in rec if r['step'] == name]
            t20 = sum(1 for r in q if r['t'] + r['d'] <= t0 + 20)
            fst = [r['d'] * 1000 for ip in live for r in sorted((x for x in q if x['ip'] == ip), key=lambda x: x['t'])[:2]]
            print(f"   {name}: {len(q)} запросов за {dt:.1f} с ({len(q) / dt:.0f}/с); за первые 20 с готово {t20}; первые два запроса адреса {med(fst):.0f} мс, все {med([r['d'] * 1000 for r in q]):.0f}; ответы {dict(collections.Counter(r['st'] for r in q))}", flush=True)
            await asyncio.sleep(t.get('rest', 20))
    lab.flush(rec, t['name'])
    return rec


async def t_session(lab, t):
    """Что именно считает «предел соединения»: cookie клиента или TCP-соединение. Темп — нынешний (3 запр./с), до первого 403 или до конца.
    cookie: cookie сохраняются, каждое соединение новое; соединение: соединение живёт, cookie стираются после каждого ответа; без cookie: и то и другое новое."""
    rec = []; cs = {}; names = collections.Counter()
    plan = {ip: (v if isinstance(v, list) else [v, t['rate']]) for ip, v in t['plan'].items()}      # адрес → [способ, запросов в секунду]
    for ip, (mode, _r) in plan.items():
        lim = httpx.Limits(max_keepalive_connections=0) if mode in ('cookie', 'без cookie') else httpx.Limits(max_connections=2, keepalive_expiry=600)
        cs[ip] = httpx.AsyncClient(proxy=lab.px[ip], verify=lab.ctx, limits=lim)

    async def one(ip, mode, rate, off):
        its = iter(queries(off)); lp = asyncio.get_running_loop(); t0 = lp.time(); sem = asyncio.Semaphore(3); run = set()

        async def go(q, ag):
            try:
                r = await lab.fetch(cs[ip], q, ag); lab.note(ip, r, rec, mode, ag, q)
                for k in cs[ip].cookies.jar:
                    names[k.name] += 1
                if mode != 'cookie':
                    cs[ip].cookies.clear()
            finally:
                sem.release()
        for k in range(int(t['dur'] * rate)):
            if lab.stop.is_set():
                break
            w = t0 + k / rate - lp.time()
            if w > 0:
                await asyncio.sleep(w)
            await sem.acquire(); q, ag = next(its); tk = asyncio.ensure_future(go(q, ag)); run.add(tk); tk.add_done_callback(run.discard)
        if run:
            await asyncio.gather(*list(run), return_exceptions=True)
    await asyncio.gather(*[one(ip, m, r, 1500 * j) for j, (ip, (m, r)) in enumerate(plan.items())])
    print(f"   имена cookie, которые ставит Google: {sorted(names) or 'нет ни одной'}", flush=True)
    for ip, (mode, rt) in plan.items():
        q = sorted((r for r in rec if r['ip'] == ip), key=lambda r: r['t']); f = next((i + 1 for i, r in enumerate(q) if r['st'] in ('http_403', 'rate_limit')), None)
        print(f"   {ip}{'*' if ip in SLOW else ''} «{mode}», {rt} запр./с: запросов {len(q)} за {q[-1]['t'] - q[0]['t'] if q else 0:.0f} с; первый 403 — {'на № %d, клиенту %.0f с' % (f, q[f - 1]['t'] - q[0]['t']) if f else 'нет'}; ответы {dict(collections.Counter(r['st'] for r in q))}; медиана {med([r['d'] * 1000 for r in q if r['st'] in FAIL_OK_STATUSES]):.0f} мс", flush=True)
    for c in cs.values():
        await c.aclose()
    lab.flush(rec, t['name'])
    return rec


async def t_sched(lab, t):
    """Расписание на адресе при одной и той же частоте: ровный интервал против 1, 2 и 3 потоков с паузой. Не быстрее нынешнего темпа."""
    ips = t['ips']; rec = []; f = t['rate']; k = 0
    lat = {ip: 0.08 if ip in SLOW else 0.17 for ip in ips}
    for rnd in range(t.get('rounds', 1)):
        order = list(t['modes']); random.shuffle(order)
        for mode in order:
            if lab.stop.is_set():
                break
            step = f'{mode}'; cs = {ip: lab.client(ip) for ip in ips}; k += 1
            its = {ip: iter(queries(t.get('offset', 0) + (k * 17 + j) * 131)) for j, ip in enumerate(ips)}
            if mode == 'ровный интервал':
                await asyncio.gather(*[lab.rate(ip, cs[ip], its[ip], f, t['dur'], 4, rec, step) for ip in ips])
            else:
                n = int(mode.split()[0]); ps = {ip: max(0.02, n / f - lat[ip]) for ip in ips}
                await asyncio.gather(*[lab.loop(ip, cs[ip], its[ip], (ps[ip], ps[ip] * 1.05), t['dur'], n, rec, step) for ip in ips])
            for c in cs.values():
                await c.aclose()
            await asyncio.sleep(3)
    for mode in t['modes']:
        q = [r for r in rec if r['step'] == mode]; d = [r['d'] * 1000 for r in q if r['st'] in FAIL_OK_STATUSES]
        print(f"   {mode}: {len(q)} запросов, {len(q) / max(1, t['dur'] * t.get('rounds', 1) * len(ips)):.2f}/с на адрес; медиана {med(d):.0f} мс, 90% {pct(d, 90):.0f}, 99% {pct(d, 99):.0f}; ответы {dict(collections.Counter(r['st'] for r in q))}", flush=True)
    lab.flush(rec, t['name'])
    return rec


async def t_http(lab, t):
    """Сколько процессора стоит один запрос: httpx (как в парсере) против aiohttp. Темп — не быстрее нынешнего."""
    ips = t['ips']; rec = []
    try:
        import aiohttp
    except ImportError:
        aiohttp = None
    for rnd in range(t.get('rounds', 1)):
        for mode in t['modes']:
            if lab.stop.is_set() or (mode == 'aiohttp' and aiohttp is None):
                if aiohttp is None and mode == 'aiohttp':
                    print('   aiohttp не установлен', flush=True)
                continue
            step = f'{mode} {rnd + 1}'
            if mode == 'aiohttp':
                ses = {ip: aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=8, ssl=lab.ctx), timeout=aiohttp.ClientTimeout(total=10)) for ip in ips}
                keep = lab.fetch

                async def fetch(c, q, agent, host='www.google.com', timeout=10.0, gl='ie', extra=None):
                    prm = {'q': q, 'client': agent, 'hl': 'en', 'gl': gl, 'ie': 'utf-8', 'oe': 'utf-8'}
                    if lab.uule:
                        prm['uule'] = lab.uule
                    if agent != 'firefox':
                        prm['cp'] = str(len(q))
                    ip, sess = c
                    h = lab.p._headers_for(sess, agent, 'en', gl, None, None); t0 = time.time(); p0 = time.perf_counter()
                    try:
                        async with sess.get(f'https://{host}/complete/search', params=prm, headers=h, proxy=lab.px[ip]) as r:
                            body = await r.read(); code = r.status
                    except Exception as e:                                                # noqa: BLE001
                        return {'t': t0, 'd': time.perf_counter() - p0, 'st': f'error:{type(e).__name__}', 'n': 0, 'h': None, 'v': ''}
                    d = time.perf_counter() - p0
                    if code != 200:
                        return {'t': t0, 'd': d, 'st': 'rate_limit' if code == 429 else f'http_{code}', 'n': 0, 'h': None, 'v': ''}
                    it = lab.p._parse_suggest_meta(type('R', (), {'text': body.decode('utf-8', 'replace')})()) or []
                    tx = [x['text'] for x in it if not x['trend']]
                    return {'t': t0, 'd': d, 'st': 'ok' if tx else 'empty', 'n': len(tx), 'h': None, 'v': 'HTTP/1.1'}
                lab.fetch = fetch; cs = {ip: (ip, ses[ip]) for ip in ips}
            else:
                cs = {ip: lab.client(ip) for ip in ips}
            its = {ip: iter(queries(t.get('offset', 0) + (rnd * 31 + j) * 211)) for j, ip in enumerate(ips)}
            try:
                await asyncio.gather(*[lab.warm(ip, cs[ip], 2, rec, step) for ip in ips]); await asyncio.sleep(0.5)
                c0, w0 = time.process_time(), time.time()
                await asyncio.gather(*[lab.rate(ip, cs[ip], its[ip], t['rate'], t['dur'], 3, rec, step) for ip in ips])
                cpu, wall = time.process_time() - c0, time.time() - w0
            finally:
                if mode == 'aiohttp':
                    lab.fetch = keep
                    for x in ses.values():
                        await x.close()
                else:
                    for c in cs.values():
                        await c.aclose()
            q = [r for r in rec if r['step'] == step]; d = [r['d'] * 1000 for r in q if r['st'] in FAIL_OK_STATUSES]
            print(f"   {step}: {len(q)} запросов, {len(q) / wall:.0f}/с; процессор {cpu / max(1, len(q)) * 1000:.2f} мс на запрос; медиана {med(d):.0f} мс, 90% {pct(d, 90):.0f}; ответы {dict(collections.Counter(r['st'] for r in q))}", flush=True)
    lab.flush(rec, t['name'])
    return rec


async def t_peek(lab, t):
    """Без запросов: что было перед первым 403 в сохранённом тесте — счёт адреса за короткие окна и сами отказы."""
    import glob
    fs = sorted(f for f in glob.glob(os.path.join(lab.led.dir, t['file'] + '-*.jsonl.gz')))
    rows = []
    for f in fs:
        with gzip.open(f, 'rt', encoding='utf-8') as h:
            rows += [json.loads(x) for x in h]
    rows.sort(key=lambda r: r['t'])
    print(f"   файлов {len(fs)}, записей {len(rows)}", flush=True)
    if not rows:
        return
    t0 = rows[0]['t']
    for ip in dict.fromkeys(r['ip'] for r in rows):
        q = [r for r in rows if r['ip'] == ip]; T = [r['t'] for r in q]
        k = next((i for i, r in enumerate(q) if r['st'] in ('http_403', 'rate_limit')), None)
        if k is None:
            best = {w: max(sum(1 for x in T if y - w < x <= y) for y in T) for w in (1, 5, 10, 20, 30, 60)}
            print(f"   {ip}: 403 нет, запросов {len(q)}; наибольшее за 1/5/10/20/30/60 с: {'/'.join(str(best[w]) for w in best)}", flush=True); continue
        c = {w: sum(1 for x in T[:k + 1] if T[k] - w < x) for w in (1, 5, 10, 20, 30, 60, 120, 300)}
        prev = max((x for x in T[:k] if x < T[k] - 1), default=None)
        same = [r for r in q if abs(r['t'] - T[k]) < 1.5]
        print(f"   {ip}: первый 403 на {T[k] - t0:.1f}-й с, запрос № {k + 1}; до него пауза {T[k] - prev if prev else 0:.1f} с; за 1/5/10/20/30/60/120/300 с: {'/'.join(str(c[w]) for w in c)}; "
              f"одновременно с ним {len(same)}: {', '.join(r['ag'] + ' ' + r['st'] + ' ' + format(r['d'] * 1000, '.0f') + ' мс' for r in same)}", flush=True)


async def t_errs(lab, t):
    """Без запросов: сбои сети и 403 по адресам во всех сохранённых тестах."""
    import glob
    n, e, f, hrs = collections.Counter(), collections.Counter(), collections.Counter(), collections.defaultdict(set)
    kinds = collections.Counter(); lost = 0.0
    for p in glob.glob(os.path.join(lab.led.dir, '*.jsonl.gz')):
        with gzip.open(p, 'rt', encoding='utf-8') as h:
            for x in h:
                r = json.loads(x); n[r['ip']] += 1
                if r['st'].startswith('error:'):
                    e[r['ip']] += 1; kinds[r['st']] += 1; lost += r['d']; hrs[r['ip']].add(int(r['t'] // 60))
                elif r['st'] in ('http_403', 'rate_limit'):
                    f[r['ip']] += 1
    print(f"   записей {sum(n.values())}; сбоев сети {sum(e.values())} ({sum(e.values()) / max(1, sum(n.values())):.2%}): {dict(kinds)}; ждали в сумме {lost:.0f} с", flush=True)
    print('   по адресам (сбоев / запросов, в скольких разных минутах): ' + ', '.join(f"{ip}{'*' if ip in SLOW else ''} {c}/{n[ip]} в {len(hrs[ip])}" for ip, c in e.most_common(16)), flush=True)
    print(f"   403 по адресам: {dict(f) or 'нет'}", flush=True)


async def t_byip(lab, t):
    """Без запросов: время ответа и сбои каждого адреса по записям всех живых тестов — сравнить с декабрьскими журналами."""
    import glob
    d, e = collections.defaultdict(list), collections.Counter()
    for p in glob.glob(os.path.join(lab.led.dir, '*.jsonl.gz')):
        with gzip.open(p, 'rt', encoding='utf-8') as h:
            for x in h:
                r = json.loads(x)
                if r['st'] in FAIL_OK_STATUSES:
                    d[r['ip']].append(r['d'] * 1000)
                elif r['st'].startswith('error:'):
                    e[r['ip']] += 1
    print('   адрес медиана/90%/99% мс (запросов, сбоев): ' + '; '.join(f"{ip}{'*' if ip in SLOW else ''} {med(v):.0f}/{pct(v, 90):.0f}/{pct(v, 99):.0f} ({len(v)}, {e[ip]})" for ip, v in sorted(d.items())), flush=True)


async def t_recover(lab, t):
    """Восстановление: раз в 5 минут по одному запросу с заблокированных адресов, пока не ответят."""
    t0 = time.time()
    while time.time() - t0 < t['max_sec']:
        lab.led = Ledger(lab.led.base)                                                    # учёт перечитывается: за это время мог заблокироваться другой адрес
        todo = [b for b in lab.led.d['blocked'] if not b.get('free_at')]
        if not todo:
            print('   заблокированных нет', flush=True); break
        for b in todo:
            async with lab.client(b['ip']) as c:
                r = await lab.fetch(c, *queries(random.randrange(18000))[0])
            m = (time.time() - b['at']) / 60; lab.led.r['sent'] += 1; o = lab.led.r['ips'].setdefault(f"{b['ip']}@{b['at']:.0f}", {})
            print(f"   {time.strftime('%H:%M:%S', time.gmtime())} {b['ip']}: через {m:.1f} мин после блокировки — {r['st']}", flush=True)
            if r['st'] in FAIL_OK_STATUSES:
                o['free_at'] = time.time(); o['free_min'] = round(m, 1)
            else:
                o['last_blocked_min'] = round(m, 1)
            b.update(o)
            with open(lab.led.rpath + '.tmp', 'w', encoding='utf-8') as f:
                json.dump(lab.led.r, f)
            os.replace(lab.led.rpath + '.tmp', lab.led.rpath)
        if not [b for b in lab.led.d['blocked'] if not b.get('free_at')]:
            print('   все адреса отошли', flush=True); break
        await asyncio.sleep(t.get('every', 300))


def others_900(now):
    """v0.9: сколько запросов отправили с каждого адреса прогоны EN-парсеров за последние 15 минут (по их журналам) и когда был последний запрос."""
    from parser.raw_count_en import RUNS_ENV, run_dirs
    n, last, k, nolog = collections.Counter(), 0.0, 0, 0
    for p in RUNS_ENV:
        for name, d in run_dirs(p).items():
            m = re.match(r'(\d{8})-(\d{6})', name)
            if not m:
                continue
            base = calendar.timegm(time.strptime(m[1] + m[2], '%Y%m%d%H%M%S'))
            if now - base > 4 * 3600:
                continue
            k += 1; path = os.path.join(d, 'request_log.jsonl.gz')
            if not os.path.isfile(path):
                nolog += 1; continue
            with gzip.open(path, 'rt', encoding='utf-8') as f:
                for line in f:
                    try:
                        x = json.loads(line); t = base + float(x['t_start'])
                    except (ValueError, KeyError, TypeError):
                        continue
                    last = max(last, t)
                    if now - 900 < t <= now + 5:
                        n[str(x.get('client_id') or '')] += 1
    return n, last, k, nolog


async def t_probe(lab, t):
    """v0.9: только проба пула, при надобности — через wait секунд после предыдущего теста."""
    if t.get('wait'):
        await asyncio.sleep(t['wait'])
    pr = await probe(lab, t.get('tag', ''))
    for ip in pr['blocked']:
        if ip not in lab.led.resting():
            lab.led.d['blocked'].append({'ip': ip, 'at': time.time(), 'step': t['name'], 'sent_test': 0, 'st': 'проба'})
    lab.led.save()


async def t_poolfast(lab, t):
    """v0.9: ОДИН прогон всем пулом на быстрой паузе, одна общая очередь, два потока на адрес — как будущий парсер. Только с разрешением Andrew (ключ ok).
    Защита: первый 403 останавливает весь прогон; адрес с пятью сбоями сети подряд выходит, его запросы уходят другим; сбоев больше 3% — останов;
    с адреса не больше cap запросов; перед стартом счёт адреса за 15 минут (свой и чужих прогонов) не выше start_max."""
    if not t.get('ok'):
        print('   нет разрешения на быстрый темп всем пулом — пропущен', flush=True); return []
    now = time.time(); oth, last, k, nolog = others_900(now)
    before = {ip: lab.led.c900(ip, now) + oth.get(ip, 0) for ip in lab.px}
    print(f"   прогонов EN-парсеров за 4 часа {k} (без журнала {nolog}), последний их запрос {'%.0f мин назад' % ((now - last) / 60) if last else 'раньше'}; счёт адресов за 15 минут до старта: медиана {med(list(before.values())):.0f}, наибольший {max(before.values())}", flush=True)
    if max(before.values()) > t.get('start_max', 500):
        print('   адреса не отдохнули — тест отложен', flush=True); lab.why = 'адреса не отдохнули'; return []
    live = [ip for ip in lab.px if ip not in lab.led.resting()]
    plan = collections.deque(queries(t.get('offset', 0))[:t['total']]); lo, hi = t['pause']
    cs = {ip: lab.client(ip) for ip in live}; rec, out, sent, errs = [], {}, collections.Counter(), 0
    bad403 = ('http_403', 'rate_limit')
    c0, t0 = time.process_time(), time.time()

    async def w(ip):
        nonlocal errs
        while plan and ip not in out and not lab.stop.is_set():
            await asyncio.sleep(random.uniform(lo, hi))
            if not plan or ip in out or lab.stop.is_set() or time.time() - t0 >= t['dur'] or sent[ip] >= t['cap']:
                return
            x, ag = plan.popleft(); sent[ip] += 1
            r = await lab.fetch(cs[ip], x, ag, timeout=t.get('timeout', 2.0))
            r.update(ip=ip, step='весь пул', ag=ag, q=hash((x, ag))); rec.append(r); st = str(r['st'])
            if st in FAIL_OK_STATUSES or st == 'http_400':
                lab.fails[ip] = 0; continue
            if st in bad403:
                if ip not in lab.led.resting():
                    lab.led.d['blocked'].append({'ip': ip, 'at': r['t'], 'step': t['name'], 'sent_test': sent[ip], 'st': st})
                if not lab.stop.is_set():
                    lab.why = f"{ip}: {st} на {r['t'] - t0:.1f}-й с, запрос адреса № {sent[ip]}"; lab.stop.set()
                continue
            errs += 1; lab.fails[ip] += 1; plan.append((x, ag))                            # сбой сети — запрос уходит в конец очереди, его возьмёт другой адрес
            if lab.fails[ip] >= FAILS_ROW:
                out[ip] = round(r['t'] - t0, 1)
            if errs > 0.03 * max(1000, len(rec)) and not lab.stop.is_set():
                lab.why = f'сбоев сети {errs} из {len(rec)}'; lab.stop.set()
    try:
        await asyncio.gather(*[w(ip) for ip in live for _ in range(t.get('workers', 2))])
        cpu, wall = time.process_time() - c0, time.time() - t0
    finally:
        for c in cs.values():
            await c.aclose()
    done = sum(1 for r in rec if r['t'] + r['d'] <= t0 + 20); ok = [r for r in rec if r['st'] in FAIL_OK_STATUSES]
    print(f"   ИТОГО: отправлено {len(rec)} за {wall:.1f} с; за первые 20 с готово {done}; ответы {dict(collections.Counter(r['st'] for r in rec))}; пустых {np.mean([r['st'] == 'empty' for r in ok]) if ok else 0:.1%}; в очереди осталось {len(plan)}", flush=True)
    print(f"   по 5 секунд: {[sum(1 for r in rec if a <= r['t'] + r['d'] - t0 < a + 5) for a in range(0, 25, 5)]}; процессор {cpu / max(1, len(rec)) * 1000:.2f} мс на запрос, {cpu / wall:.0%} ядра", flush=True)
    for nm, g in (('быстрые', [ip for ip in live if ip in SLOW]), ('остальные', [ip for ip in live if ip not in SLOW])):
        v = [sent[ip] for ip in g]; d = [r['d'] * 1000 for r in ok if r['ip'] in set(g)]
        print(f"   {nm} адреса ({len(g)}): запросов с адреса {min(v)}–{med(v):.0f}–{max(v)}, ответ {med(d):.0f} мс, 90% {pct(d, 90):.0f}, 99% {pct(d, 99):.0f}", flush=True)
    er = collections.Counter(r['ip'] for r in rec if str(r['st']).startswith('error:'))
    print(f"   сбои сети: {dict(er) or 'нет'}; вышли из прогона: {out or 'никто'}; счёт адресов за 15 минут после прогона: наибольший {max(before[ip] + sent[ip] for ip in live)}", flush=True)
    lab.flush(rec, t['name'])
    return rec


RISKY = {'ladder': t_ladder, 'bursts': t_bursts, 'budget': t_budget, 'session': t_session}
SAFE = {'conn': t_conn, 'variants': t_variants, 'http': t_http, 'sched': t_sched}
FREE = {'probe': t_probe, 'env': t_env, 'recover': t_recover, 'peek': t_peek, 'errs': t_errs, 'byip': t_byip}
POOL = {'queue': t_queue, 'poolfast': t_poolfast}


async def probe(lab, tag):
    pr = await lab.p.probe_pool(); lab.led.d['total'] += 2 * pr['ips']; lab.led.save()
    print(f"   проба пула {tag}: адресов {pr['ips']}, отвечают {pr['ok']}, заблокированы {pr['blocked'] or 'нет'}, сбои {pr['errors'] or 'нет'}", flush=True)
    return pr


async def amain(a, job) -> int:
    lab = Lab(a.out_base)
    print(f"{NET_LIVE_EN_BUILD}; адресов в пуле {len(lab.px)}; отправлено за всё время {lab.led.total}, заблокировано {len(lab.led.d['blocked'])}; сейчас {time.strftime('%H:%M:%S', time.gmtime())} UTC", flush=True)
    for t in job['tests']:
        kind = t['kind']; lab.stop = asyncio.Event(); lab.why = ''; lab.fails.clear()
        print(f"== {t['name']} [{kind}]: {t.get('note', '')}", flush=True)
        if kind not in FREE:
            if busy():
                print('   идёт прогон EN-парсеров — останов', flush=True); return 1
            lab.led.merge()
            if lab.led.total >= MAX_TOTAL:
                print('   лимит запросов исчерпан — останов', flush=True); return 1
        if kind in RISKY:
            if 'plan' in t:
                t['plan'] = {ip: m for ip, m in t['plan'].items() if ip not in lab.led.resting()}; t['ips'] = list(t['plan'])
            t['ips'] = [ip for ip in t['ips'] if ip not in lab.led.resting()]
            if not t['ips'] or not set(t['ips']) <= set(GROUP) or len(set(t['ips'])) > 6:
                print('   адреса вне тестовой группы или все отдыхают — тест пропущен', flush=True); continue
            # if len(lab.led.d['blocked']) >= MAX_BLOCKED:                                 # v0.1–v0.4: считались все отказы, а не адреса — строже, чем в ТЗ
            if len(lab.led.blocked_ips()) > MAX_BLOCKED:                                  # v0.5: как в ТЗ — «заблокировано больше 6 адресов»: разные адреса; в группе их всего шесть
                print('   заблокировано больше 6 адресов — рискованные тесты закончены', flush=True); continue
            if any(time.time() - b['at'] > 600 and not b.get('free_at') for b in lab.led.d['blocked']):
                print('   есть адрес, не отошедший за 10 минут (часовая блокировка) — рискованные тесты закончены', flush=True); continue
        if kind in SAFE:
            t['ips'] = [ip for ip in t['ips'] if ip not in lab.led.resting()]
            if t.get('rate', 0) > 3.0 or ('pause' in t and t['pause'] < 0.25):            # один запрос за раз с паузой от 0,25 с или ровный ход до 3 запр./с — не быстрее нынешнего темпа
                print('   темп выше нынешнего для безопасного теста — пропущен', flush=True); continue
        if t.get('rest_since') and t.get('ips'):                                          # отдых считается от последнего запроса этих адресов
            last = max((max(lab.led.d['times'].get(ip) or [0]) for ip in t['ips']), default=0)
            w = t['rest_since'] - (time.time() - last)
            if w > 0:
                await asyncio.sleep(w)
            print(f"   отдых адресов перед тестом: {(time.time() - last) / 60:.1f} мин", flush=True)
        if kind not in FREE and t.get('probe', True):
            pr = await probe(lab, 'до')
            if set(pr['blocked']) - lab.led.resting():
                print('   в пуле есть заблокированные не нами адреса — тест отложен', flush=True); return 1
        fn = {**RISKY, **SAFE, **FREE, **POOL}[kind]
        await fn(lab, t)
        if lab.stop.is_set():
            print(f"   ОСТАНОВКА: {lab.why}", flush=True)
        if kind not in FREE and t.get('probe', True):
            await asyncio.sleep(2); await probe(lab, 'после')
        lab.led.d['tests'].append({'name': t['name'], 'kind': kind, 'at': time.time(), 'stop': lab.why}); lab.led.save()
        if lab.stop.is_set() and not t.get('go_on'):
            break
        await asyncio.sleep(t.get('after', 0))
    print(f"ИТОГ: отправлено за всё время {lab.led.total}, заблокировано {len(lab.led.d['blocked'])} ({', '.join(b['ip'] + ('' if b.get('free_at') else ' отдыхает') for b in lab.led.d['blocked']) or 'никого'})", flush=True)
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--job', default='net_live_en_job.json'); a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', os.path.basename(a.job)), encoding='utf-8'))
    try:
        return asyncio.run(amain(a, job))
    except Exception as e:                                                                # noqa: BLE001 — текст исключения может содержать адрес прокси: печатается только тип
        import traceback
        tb = traceback.extract_tb(e.__traceback__)[-1]
        print(f"ошибка {type(e).__name__} в {os.path.basename(tb.filename)}:{tb.lineno}", flush=True)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
