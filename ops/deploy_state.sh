#!/usr/bin/env bash
# Состояние сервера после деплоя: какой коммит выложен, отвечает ли сервис, зависимости = lock, Natasha.
set -uo pipefail
cd /opt/fgs/app
echo "DEPLOYED:  $(cat /opt/fgs/DEPLOYED 2>/dev/null)"
echo "git HEAD:  $(git rev-parse HEAD) ($(git log -1 --format=%s | cut -c1-70))"
echo "сервис:    $(systemctl is-active fgs-backend), запущен $(systemctl show fgs-backend -p ActiveEnterTimestamp --value)"
echo "health:    локально HTTP $(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8000/), снаружи HTTP $(curl -s -o /dev/null -w '%{http_code}' https://api.fgstools.io/)"
echo "pip check: $(/opt/fgs/venv/bin/pip check 2>&1 | tail -1)"
/opt/fgs/venv/bin/python - <<'PY'
import importlib.metadata as m, re
norm = lambda n: re.sub(r"[-_.]+", "-", n).lower()
have = {norm(d.name): d.version for d in m.distributions()}
want = {}
for l in open("requirements.lock", encoding="utf-8"):
    l = l.split("#")[0].strip()
    if "==" in l: n, v = l.split("==", 1); want[norm(n)] = v.strip()
bad = [f"{n} {have.get(n)}≠{v}" for n, v in want.items() if have.get(n) != v]
print("lock:      " + ("совпадает (%d пакетов)" % len(want) if not bad else "РАСХОЖДЕНИЕ: " + ", ".join(bad)))
PY
echo "natasha:   $(journalctl -u fgs-backend --since "$(systemctl show fgs-backend -p ActiveEnterTimestamp --value)" --no-pager | grep -ioE 'Natasha (NER initialized|initialization failed)[^|]*' | tail -1)"
echo "--- последние записи deploy.log ---"; tail -8 /opt/fgs/deploy.log
