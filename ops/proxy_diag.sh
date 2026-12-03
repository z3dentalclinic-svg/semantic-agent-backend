#!/usr/bin/env bash
# Диагностика прокси из PROXY_POOL / GOOGLE_PROXY_URL: по каждому — хост (без логина/пароля/порта),
# тип ошибки, повтор через 10 с (отличить «временно» от «мёртв»). Значения секретов не печатаются.
set -uo pipefail
cat > /tmp/pdiag.py <<'PY'
import os, json, time, urllib.request, urllib.error, collections
from urllib.parse import urlsplit
U = "https://suggestqueries.google.com/complete/search?client=chrome&hl=ru&q=%D1%80%D0%B5%D0%BC%D0%BE%D0%BD%D1%82"
# pool = [p.strip() for p in os.environ.get("PROXY_POOL", "").split(",") if p.strip()]
# v2: проверяем рабочий пул — как его собирает сам сервис (PROXY_POOL + свежий список по PROXY_LIST_URL)
import sys; sys.path.insert(0, "/opt/fgs/app")
from utils.proxy_pool import ProxyPool
pool = ProxyPool.get_all_proxies()
_st = ProxyPool.status()
print(f"пул: источник={_st.get('source')}, ссылка провайдера задана={_st.get('list_url_set')}, обновление={_st.get('refresh')}")
items = [(f"P{i}", p) for i, p in enumerate(pool)]
if os.environ.get("GOOGLE_PROXY_URL"): items.append(("GOOGLE_PROXY_URL", os.environ["GOOGLE_PROXY_URL"]))
def test(p):
    o = urllib.request.build_opener(urllib.request.ProxyHandler({"http": p, "https": p}))
    t = time.time()
    try:
        with o.open(urllib.request.Request(U, headers={"User-Agent": "Mozilla/5.0"}), timeout=15) as r:
            json.loads(r.read()); return "OK", time.time() - t
    except urllib.error.HTTPError as e: return f"HTTP {e.code}", time.time() - t
    except Exception as e:
        s = str(e)
        for k in ("407", "403", "timed out", "refused", "reset", "Name or service", "SSL", "502", "503"):
            if k in s: return k, time.time() - t
        return type(e).__name__ + ":" + s[:40], time.time() - t
res = {}
for n, p in items:
    u = urlsplit(p)
    # лог Actions публичный: вместо адреса — отпечаток; провайдерский хост (не IP) печатаем как есть
    import hashlib, re as _re
    host = u.hostname or "?"
    if _re.match(r"^\d+\.\d+\.\d+\.\d+$", host): host = "ip#" + hashlib.sha256(f"{u.hostname}:{u.port}".encode()).hexdigest()[:10]
    r1, t1 = test(p)
    r2 = r1
    if r1 != "OK": time.sleep(2); r2, _ = test(p)
    res[n] = (host, u.scheme, bool(u.username), r1, r2, round(t1, 1))
by = collections.defaultdict(lambda: collections.Counter())
for n, (h, sch, auth, r1, r2, t) in res.items():
    by[(h, sch, "логин/пароль" if auth else "без логина")][("OK" if r2 == "OK" or r1 == "OK" else r2)] += 1
print("== итог по типу адреса ==")
agg = collections.Counter()
for (h, sch, au), c in by.items():
    for st, n in c.items(): agg[("IP" if h.startswith("ip#") else h, st)] += n
for k, n in sorted(agg.items()): print(" ", k, n)
print("== не работают (номер: хост, ошибка 1-я / повтор) ==")
for n, (h, sch, auth, r1, r2, t) in res.items():
    if r1 != "OK" and r2 != "OK": print(f"  {n}: {h} | {r1} / {r2}")
print("== работают нестабильно (1-я ошибка, повтор OK) ==")
for n, (h, sch, auth, r1, r2, t) in res.items():
    if r1 != "OK" and r2 == "OK": print(f"  {n}: {h} | {r1}")
print(f"ИТОГ: всего {len(items)}, мёртвых {sum(1 for v in res.values() if v[3]!='OK' and v[4]!='OK')}")
PY
chmod 644 /tmp/pdiag.py
systemd-run --quiet --wait --pipe --collect -p User=fgs -p EnvironmentFile=/opt/fgs/.env /opt/fgs/venv/bin/python /tmp/pdiag.py
rm -f /tmp/pdiag.py
echo "== рабочий сервис: состояние пула (без адресов) =="
KEY=$(grep -m1 '^ACCESS_OWNER_KEY=' /opt/fgs/.env | cut -d= -f2-)
curl -s -H "Authorization: Bearer $KEY" http://127.0.0.1:8000/debug/proxy-status | /opt/fgs/venv/bin/python -c 'import json,sys; d=json.load(sys.stdin); print({k: d.get(k) for k in ("status","version","total_proxies","total_batches","source","list_url_set","refresh")})'
