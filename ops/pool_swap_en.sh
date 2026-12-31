#!/usr/bin/env bash
# После замены ip42 и ip43 в кабинете Webshare (Andrew 31.12.2026, 22:53: «делай, но только до запуска ресерча это задача номер один»):
# 1) убедиться, что прогонов нет; 2) перезапустить fgs-backend, чтобы он скачал свежий список адресов (сам он обновляет его раз в сутки);
# 3) напечатать отпечатки всех меток — сверка с тем, что было до замены; 4) проба пула обычным эндпоинтом исследовательского парсера.
# Код, карты и фильтры не меняются. На экран — только числа, метки ipNN и отпечатки sha256("ip:порт")[:10]; адреса и ключи не печатаются.
set -uo pipefail
SERVICE=fgs-backend
KEY=$(grep -m1 '^ACCESS_OWNER_KEY=' /opt/fgs/.env | cut -d= -f2-)
PY=/opt/fgs/venv/bin/python
busy=0
for p in suffix prefix infix missed; do
  s=$(curl -s -m 15 -H "Authorization: Bearer $KEY" "http://127.0.0.1:8000/api/${p}-map-en/batch/status" | $PY -c 'import json,sys
try:
    d=json.load(sys.stdin); print(d.get("status"), "идёт_прогон" if d.get("run") else "прогона_нет")
except Exception as e: print("не_прочиталась", type(e).__name__)' 2>/dev/null || echo "?")
  echo "очередь $p: $s"
  case "$s" in running*|*идёт_прогон*) busy=1 ;; esac
done
L1=$(journalctl -u $SERVICE --since "1 min ago" --no-pager -o cat 2>/dev/null | wc -l)
echo "строк журнала сервиса за последнюю минуту: $L1; процессов опытов: $(systemctl list-units --type=service --state=running --no-pager 2>/dev/null | grep -c '^ *run-')"
if [ "$busy" = 1 ] || [ "$L1" -gt 60 ]; then echo "сервис занят — НЕ перезапускаю"; exit 0; fi

START=$(date '+%F %T')
systemctl restart $SERVICE
waited=0
until curl -fs -o /dev/null http://127.0.0.1:8000/; do
  sleep 5; waited=$((waited + 5)); [ $waited -lt 300 ] || { echo "сервис не поднялся за 300 с"; journalctl -u $SERVICE -n 30 --no-pager -o cat | cut -c1-200; exit 1; }
done
sleep 8
echo "сервис перезапущен, ответил через ${waited} с; состояние: $(systemctl is-active $SERVICE); выложено: $(cut -c1-7 /opt/fgs/DEPLOYED 2>/dev/null || echo '?')"

cat > /tmp/ip_marks.py <<'PY'
import hashlib, os, sys
from urllib.parse import urlsplit
sys.path.insert(0, "/opt/fgs/app")
from utils.proxy_pool import ProxyPool
pool = ProxyPool.get_all_proxies(); st = ProxyPool.status(); rf = st.get("refresh") or {}
env = [p for p in os.environ.get("PROXY_POOL", "").split(",") if p.strip()]
fp = lambda p: hashlib.sha256(f"{urlsplit(p).hostname}:{urlsplit(p).port}".encode()).hexdigest()[:10]
envfp = {fp(p.strip()) for p in env}
print(f"адресов в пуле: {len(pool)}; разных: {len({fp(p) for p in pool})}; источник: {st.get('source')}; список провайдера: получен={rf.get('ok')}, адресов={rf.get('fresh')}, заменено на местах={rf.get('replaced')}")
print("ВСЕ " + " ".join(f"{i + 1:02d}:{fp(p)}:{'env' if fp(p) in envfp else 'new'}" for i, p in enumerate(pool)))
PY
chmod 644 /tmp/ip_marks.py
systemd-run --quiet --wait --pipe --collect -p User=fgs -p EnvironmentFile=/opt/fgs/.env $PY /tmp/ip_marks.py
rm -f /tmp/ip_marks.py

echo "== проба пула (эндпоинт /api/suffix-map-en/probe, страна gb) =="
curl -s -m 120 -H "Authorization: Bearer $KEY" "http://127.0.0.1:8000/api/suffix-map-en/probe?country=gb&language=en" | $PY -c 'import json,sys
try:
    d=json.load(sys.stdin)
    print({k: (v if not isinstance(v,(list,dict)) or len(json.dumps(v))<600 else f"<{len(v)}>") for k,v in d.items()})
except Exception as e: print("проба не прочиталась", type(e).__name__)'
exit 0
