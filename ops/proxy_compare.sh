#!/usr/bin/env bash
# Сверка PROXY_POOL с текущим списком Webshare (50 static, снят из кабинета 03.12.2026) по отпечаткам sha256("ip:port")[:10].
# Печатает только номера и да/нет — без адресов и учётных данных.
set -uo pipefail
cat > /tmp/pcmp.py <<'PY'
import os, hashlib
from urllib.parse import urlsplit
WS = set("9f37165c4d,1231973556,72897826e4,9ba41fc5cc,4ea0789d72,ba21d28ca7,91a1b3c6c2,28fce99a8e,5f3eb96ff2,b5ed8e2392,7a102e7aea,a2cd4c2646,781c672dce,ab10c96395,38cb99f292,a8a2ce8532,e6b52f9f78,c2ad41742a,5d21859f58,930c16beff,216722fa7d,af554db354,a505c99020,b6c3518447,1586d7c119,53e6a30fad,0caea50e05,e47ca57aa1,f42475facc,df291c1806,92ac6475dc,62fe23d806,fc8d34ed99,9fc49d6475,1080c6f873,890b9949f0,0871b2f03b,2c9d7f0f06,7073e75dcd,5b1bc9793b,2704cd99cc,3ef56fb031,7bf07afee1,51fd71607a,30a67cdff2,d3529ac4ee,b54f055d49,8cdf23b9e5,5fad3194ae,f2a46b02f5".split(","))
pool = [p.strip() for p in os.environ.get("PROXY_POOL", "").split(",") if p.strip()]
h = lambda u: hashlib.sha256(f"{u.hostname}:{u.port}".encode()).hexdigest()[:10]
inws, notws, users = [], [], set()
for i, p in enumerate(pool):
    u = urlsplit(p); users.add((u.username, u.password))
    (inws if h(u) in WS else notws).append(i)
mine = {h(urlsplit(p)) for p in pool}
print(f"в PROXY_POOL: {len(pool)}; есть в текущем списке Webshare: {len(inws)}; НЕТ в списке: {len(notws)} -> номера {notws}")
print(f"в Webshare, но нет в PROXY_POOL (новые адреса взамен заменённых): {len(WS - mine)}")
print(f"разных пар логин/пароль в PROXY_POOL: {len(users)}")
PY
chmod 644 /tmp/pcmp.py
systemd-run --quiet --wait --pipe --collect -p User=fgs -p EnvironmentFile=/opt/fgs/.env /opt/fgs/venv/bin/python /tmp/pcmp.py
rm -f /tmp/pcmp.py
