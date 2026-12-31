"""Сколько запросов русский поиск (/api/light-search) отправляет с каждого адреса пула за один прогон. Google поддельный, сети нет. Число запросов сверить с живым замером 29.12 (light-search-count)."""
import asyncio, collections, hashlib, os, random, sys, time
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, ROOT); os.chdir(ROOT)
os.environ['PROXY_POOL'] = ','.join(f'http://u:p@10.0.{i}.1:80' for i in range(50)); os.environ.pop('PROXY_LIST_URL', None)
import httpx, json
C = collections.Counter(); T = {}
_init = httpx.AsyncClient.__init__
def init(self, *a, **k): self._px = str(k.get('proxy')); _init(self, *a, **{x: v for x, v in k.items() if x != 'proxy'})
class R:
    status_code = 200
    def __init__(s, q, p): s.q, s.p = q, p; s.headers = {}; s.text = json.dumps(s.json(), ensure_ascii=False)
    def json(s):
        h = int(hashlib.md5(s.q.encode()).hexdigest(), 16); base = ' '.join(s.q.replace('*', ' ').split()); W = 'цена киев отзывы недорого срочно рядом днепр купить фото своими руками дома услуги стоимость мастер форум'.split()
        return [s.q, [f'{base} {W[(h >> (3 * i)) % len(W)]}' for i in range(10 if h % 4 else h % 7)], [], {}]
async def get(self, url, params=None, headers=None, timeout=None, **k):
    if 'google' in str(url): C[self._px] += 1; T.setdefault(self._px, []).append(time.time())
    await asyncio.sleep(random.uniform(0.08, 0.18)); return R((params or {}).get('q', ''), params)
httpx.AsyncClient.__init__ = init; httpx.AsyncClient.get = get
from parser.suffix_parser import SuffixParser; from parser.prefix_parser import PrefixParser; from parser.infix_parser import InfixParser; from utils.proxy_pool import ProxyPool, ROLE_SLOTS
role = {i: r for r, (s, n) in ROLE_SLOTS.items() for i in range(s, s + n)}
async def main():
    for seed in (sys.argv[1] if len(sys.argv) > 1 else 'доставка цветов').split('|'):
        C.clear(); T.clear(); b = ProxyPool._current_batch; t = time.time()
        r = await asyncio.gather(SuffixParser().parse(seed=seed, country='ua', language='ru', parallel_limit=5, include_numbers=False), PrefixParser().parse(seed=seed, operator='купить', country='ua', language='ru'), InfixParser().parse(seed=seed, country='ua', language='ru'), return_exceptions=True)
        err = [type(x).__name__ + ': ' + str(x)[:120] for x in r if isinstance(x, Exception)]
        per = collections.defaultdict(list)
        for i in range(50):
            n = C.get(f'http://u:p@10.0.{i}.1:80', 0)
            if n: per[role[i % 25]].append(n)
        print(f"«{seed}»: запросов {sum(C.values())} ({[getattr(x, 'total_queries', None) for x in r]}), адресов {len([k for k in C if k != 'None'])}, за {time.time() - t:.0f} с; батч {b} → {ProxyPool._current_batch}; без адреса {C.get('None', 0)}; по ролям (запросов с адреса): " + '; '.join(f'{k} {v}' for k, v in per.items()) + (f"; ошибки {err}" if err else ''), flush=True)
        await asyncio.sleep(8)
asyncio.run(main())
