import asyncio, collections, random, sys, os, statistics as S, tempfile, time as RT
sys.path[:0] = [os.path.dirname(os.path.abspath(__file__)), os.path.dirname(os.path.dirname(os.path.abspath(__file__)))]
import vt
import parser.send_pool_en as SP
random.seed(5)
SLOWSET = {1,2,3,4,7,8,9,11,13,15,17,22,24,25,27,29,32,33,36,40,44,45,48}        # быстрые («чувствительные») — 23
class Client:
    def __init__(self, proxy): self.proxy, self.n, self.closed = proxy, 0, False
    async def aclose(self): self.closed = True
class Google:
    def __init__(self, loop, limit=3005, outages=False, limits=None):
        self.loop, self.limit, self.limits = loop, limit, limits or {}
        self.t = collections.defaultdict(collections.deque); self.block = {}; self.mx = collections.Counter(); self.n403 = collections.Counter(); self.all = []
        self.out = {}
        if outages:
            for ip in (1,3,4,8,9,13,17,22,24,33,36,48):
                t, o = loop.time(), []
                while t < loop.time() + 6*3600:
                    t += random.expovariate(1/2400.0); o.append((t, t+60)); 
                self.out[ip] = o
    async def req(self, client, label):
        ip = int(label[2:]); now = self.loop.time(); client.n += 1
        assert not client.closed, 'запрос через закрытый клиент'
        for a, b in self.out.get(ip, ()):
            if a <= now < b:
                await asyncio.sleep(2.0); return 'error:ConnectTimeout'
        q = self.t[ip]; q.append(now); self.all.append(now)
        while q and q[0] <= now - 900: q.popleft()
        self.mx[ip] = max(self.mx[ip], len(q))
        lat = max(0.03, random.lognormvariate(-2.39 if ip in SLOWSET else -1.74, 0.25)) + (0.28 if client.n <= 2 else 0)
        await asyncio.sleep(lat)
        if self.block.get(ip, 0) > now: self.n403[ip] += 1; return 'http_403'
        if len(q) > self.limits.get(ip, self.limit): self.block[ip] = now + 3660; self.n403[ip] += 1; return 'http_403'
        if client.n > 500 and ip not in SLOWSET: self.n403[ip] += 1; return 'http_403'
        return 'ok' if random.random() > .1 else 'empty'
def pool(tmp): return SP.SendPool(proxies=[f'http://p{i}' for i in range(1, 51)], budget=SP.Budget(tmp), client_factory=Client)
def fetcher(g, sink):
    async def f(sq, c, agent, last, label):
        st = await g.req(c, label)
        if st in ('ok', 'empty') or last: sink.append((sq, st))
        return st
    return f
async def one(s, g, n, name='u', prio=0, stages=5):
    sink, un = [], []
    r = s.open_run(fetcher(g, sink), lambda sq, ag, st: un.append((sq, st)), name=name, prio=prio)
    t0 = g.loop.time()
    hs = [r.submit(f'a{k}', [(k, i) for i in range(n // stages)]) for k in range(stages)]
    for h in hs: await h.wait()
    r.close(); d = g.loop.time() - t0
    assert len(sink) + len(un) == n // stages * stages and len({x[0] for x in sink} | {x[0] for x in un}) == n // stages * stages, (len(sink), len(un))
    return d, sum(1 for x in sink if x[1] not in ('ok', 'empty')) + len(un)
def gaps(v, t0): 
    v = [x for x in v if x >= t0]; return max((b - a for a, b in zip(v, v[1:])), default=0)
async def users(loop, n_users, hours, size, think=(0, 0), outages=False, limits=None, limit=3005, research=0):
    tmp = tempfile.mktemp(); s = pool(tmp); g = Google(loop, limit, outages, limits); T0 = loop.time(); end = T0 + hours * 3600; D, F = [], [0]
    async def user(u):
        await asyncio.sleep(random.uniform(0, 5))
        while loop.time() < end:
            d, f = await one(s, g, size, f'u{u}'); D.append((loop.time(), d)); F[0] += f
            if think[1]: await asyncio.sleep(random.uniform(*think))
    ts = [asyncio.ensure_future(user(u)) for u in range(n_users)]
    rs = asyncio.ensure_future(one(s, g, research, 'иссл', 1)) if research else None
    await asyncio.gather(*ts)
    rr = ''
    if rs:
        rr = f"; исследование {'закончено' if rs.done() else 'идёт, отправлено %d' % next(r.sent for r in s.runs if r.prio)}"; rs.cancel()
    d = [x for t, x in D if t > T0 + 1200] or [x for _, x in D]; dt = loop.time() - T0
    print(f"  пользователей {n_users}, карта {size}, {hours} ч{', отдых %s–%s с' % think if think[1] else ', без остановок'}: прогонов {len(D)} ({len(D) / dt * 3600:.0f} в час), прогон {S.median(d):.0f} с (90% {sorted(d)[int(len(d) * .9)]:.0f}, дольше всего {max(d):.0f}); {len(g.all) / dt:.0f} запр./с; "
          f"наибольший счёт адреса за 15 мин {max(g.mx.values())}; 403 {sum(g.n403.values())}, заблокировано адресов {len(g.block)}; потеряно запросов {F[0]}; самая долгая пауза пула {gaps(g.all, T0 + 60):.1f} с{rr}", flush=True)
    os.remove(tmp) if os.path.exists(tmp) else None
    return s, g
if __name__ == '__main__':
    t = RT.time(); print('первые прогоны после простоя'); 
    async def first(loop):
        s = pool(tempfile.mktemp()); g = Google(loop)
        for k in range(6): d, f = await one(s, g, 3200); print(f'   прогон {k + 1}: {d:.1f} с, сбоев {f}', end=';')
        await asyncio.sleep(40); d, f = await one(s, g, 3200); print(f' после 40 с простоя: {d:.1f} с'); d, f = await one(pool(tempfile.mktemp()), Google(loop), 6500); print(f'   карта 6500 после простоя: {d:.1f} с')
    vt.run(first, SP)
    print('без остановок')
    for u in (1, 2, 3, 5): vt.run(lambda l, u=u: users(l, u, 1.5, 3200), SP)
    vt.run(lambda l: users(l, 1, 1.5, 6500), SP)
    print('с паузами между прогонами')
    for u, th in ((3, (30, 60)), (5, (60, 180)), (10, (60, 300))): vt.run(lambda l, u=u, th=th: users(l, u, 1.5, 3200, th), SP)
    print('сеть барахлит: 12 адресов пропадают на минуту'); vt.run(lambda l: users(l, 2, 2, 3200, outages=True), SP)
    print('у десяти адресов предел ниже: 2400'); vt.run(lambda l: users(l, 2, 6, 3200, limits={i: 2400 for i in range(5, 15)}), SP)
    print('исследование 100 000 запросов и пользователи с паузами'); vt.run(lambda l: users(l, 2, 1, 3200, (20, 60), research=100000), SP)
    print(f'({RT.time() - t:.0f} с)')
