#!/usr/bin/env bash
# Только чтение: отпечатки адресов пула по меткам ip40, ip42, ip43 (Andrew 31.12.2026, 22:53: заменить ip42 и ip43 в Webshare до запуска исследования).
# Метка ipNN — место адреса в ProxyPool.get_all_proxies(), как в трассах парсеров. Отпечаток — sha256("ip:порт")[:10], как в ops/proxy_compare.sh.
# Адреса, логины и пароли не печатаются. Ничего не шлёт в Google, ничего не пишет, сервис не трогает.
set -uo pipefail
cat > /tmp/ip_marks.py <<'PY'
import hashlib, os, sys
from urllib.parse import urlsplit
sys.path.insert(0, "/opt/fgs/app")
from utils.proxy_pool import ProxyPool
pool = ProxyPool.get_all_proxies()
st = ProxyPool.status()
env = [p for p in os.environ.get("PROXY_POOL", "").split(",") if p.strip()]
rf = st.get("refresh") or {}
print(f"адресов в пуле: {len(pool)}; в PROXY_POOL: {len(env)}; источник: {st.get('source')}; список провайдера: получен={rf.get('ok')}, адресов={rf.get('fresh')}, заменено на местах={rf.get('replaced')}")
fp = lambda p: hashlib.sha256(f"{urlsplit(p).hostname}:{urlsplit(p).port}".encode()).hexdigest()[:10]
print(f"разных адресов: {len({fp(p) for p in pool})}")
for n in (40, 42, 43):
    print(f"ip{n:02d}: {fp(pool[n - 1])}" if len(pool) >= n else f"ip{n:02d}: нет такого места")
# все метки: нужны, чтобы после замены адресов проверить, что метки остальных адресов не сдвинулись (по меткам задан медленный темп 23 адресов).
# «env» — адрес стоит на своём месте из PROXY_POOL, «new» — место занято адресом из свежего списка провайдера.
envfp = {fp(p.strip()) for p in env}
print("ВСЕ " + " ".join(f"{i + 1:02d}:{fp(p)}:{'env' if fp(p) in envfp else 'new'}" for i, p in enumerate(pool)))
PY
chmod 644 /tmp/ip_marks.py
systemd-run --quiet --wait --pipe --collect -p User=fgs -p EnvironmentFile=/opt/fgs/.env /opt/fgs/venv/bin/python /tmp/ip_marks.py
rm -f /tmp/ip_marks.py
echo "сервис: $(systemctl is-active fgs-backend || true), запущен $(systemctl show fgs-backend -p ActiveEnterTimestamp --value); выложено: $(cut -c1-7 /opt/fgs/DEPLOYED 2>/dev/null || echo '?')"
echo "процессы опытов на сервере: $(systemctl list-units --type=service --state=running --no-pager 2>/dev/null | grep -c '^ *run-')"
exit 0
