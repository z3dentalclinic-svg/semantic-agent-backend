"""Ветка выкладки: каждый из четырёх EN-эндпоинтов запускает прогон на поддельном Google — старт, снимок по ходу, итог, файлы, режим."""
import asyncio, importlib, json, os, sys, tempfile, time, collections
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, ROOT); os.chdir(ROOT); ONLY = sys.argv[1] if len(sys.argv) > 1 else 'suffix,prefix,infix,missed'
T = tempfile.mkdtemp()
os.environ['PROXY_POOL'] = ','.join(f'http://u:p@10.0.{i}.1:80' for i in range(50)); os.environ['EN_SEND_BUDGET_PATH'] = T + '/b.bin'
for n in ('SUFFIX', 'PREFIX', 'INFIX', 'MISSED'): os.environ[f'{n}_EN_RUNS_DIR'] = f'{T}/{n.lower()}'
import httpx
from fastapi import FastAPI
import parser.send_pool_en as SP
SP.PAUSE_SEC = 0.0
_B = SP.Budget
class FastBudget(_B):
    def __init__(self, path=None, burst=1e6, rate=1e6): super().__init__(path, 1e6, 1e6)
SP.Budget = FastBudget
import hashlib
NAMES = {'suffix': 'SuffixParserEN', 'prefix': 'PrefixParserEN', 'infix': 'InfixParserEN', 'missed': 'MissedParserEN'}
N = collections.Counter()
def fake(mod, nm):
    async def f(self, query, country, language, client, google_client='firefox', cursor_position=None, uule=None, extra_params=None, ua_family=None, extra_headers=None):
        N[nm] += 1; h = int(hashlib.md5(f'{query}|{google_client}|{cursor_position}'.encode()).hexdigest(), 16); await asyncio.sleep(0.002)
        q = ' '.join(query.replace('*', ' ').split()); out = mod._Suggestions()
        for x in dict.fromkeys(f'{q} t{(h >> (4 * i)) % 60}' for i in range(10 if h % 3 else h % 10)): out.append(x); out.meta.append([0, [], None])
        return out, ('ok' if out else 'empty'), 200
    return f
async def main():
    app = FastAPI(); eps = {}
    for nm in NAMES:
        m = importlib.import_module(f'parser.{nm}_endpoint_en'); getattr(m, f'register_{nm}_en_endpoint')(app); eps[nm] = m
        p = importlib.import_module(f'parser.{nm}_parser_en'); getattr(p, NAMES[nm]).fetch_suggestions_ex = fake(p, nm)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://t', timeout=600) as c:
        for nm in ONLY.split(','):
            r = (await c.get(f'/api/{nm}-map-en', params={'seed': 'iphone repair', 'include_extra_agents': 'true', 'extra_agents': 'safari', 'include_morph': 'false', 'include_human': 'false', 'include_mobile': 'false'})).json()
            if r.get('status') != 'running': print(nm, 'старт', str(r)[:400]); continue
            rid, t0, snaps, busy = r['run_id'], time.time(), [], None
            other = 'prefix' if nm == 'suffix' else 'suffix'
            while True:
                await asyncio.sleep(0.5)
                s = (await c.get(f'/api/{nm}-map-en/status', params={'run_id': rid, 'full': 0})).json()
                if s['status'] != 'running': break
                if s.get('progress'): snaps.append(s['progress'])
                if busy is None: busy = (await c.get(f'/api/{nm}-map-en', params={'seed': 'x test'})).json().get('status')
                if time.time() - t0 > 400: print(nm, 'долго'); break
            full = (await c.get(f'/api/{nm}-map-en/status', params={'run_id': rid})).json(); h = full.get('health') or {}
            sq = h.get('sequential') or {}
            mid = snaps[len(snaps) // 2] if snaps else {}
            print(f"{nm}: {s['status']}, версии {r['builds']}; запросов {N[nm]}, ключей {s.get('total')}; режим {h.get('run_mode')}, отправка {sq.get('send_mode')} {sq.get('send_pool')}; снимков {len(snaps)}, посередине: "
                  f"{ {k: mid.get(k) for k in ('stage', 'planned', 'recorded', 'keywords') if k in mid} }; второй запуск во время прогона: {busy}; остановлен {sq.get('aborted')}; файлы {sorted((full.get('files') or {}).keys()) if isinstance(full.get('files'), dict) else full.get('files')}; {time.time() - t0:.0f} с", flush=True)
            if s['status'] == 'error': print('   ошибка', str(s)[:600])
        sn = SP.get_sender(); print('в отправителе прогонов осталось', len(sn.runs), '; адресов отдано блокам', sum(a.leased for a in sn.addrs), '; общий файл', bool(sn.budget.path))
asyncio.run(main())
