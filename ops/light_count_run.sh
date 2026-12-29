#!/usr/bin/env bash
# Счёт запросов прямого поиска русского парсера через новый эндпоинт /api/light-search-count
# (Andrew 29.12.2026: «сделай вывод лайт серч отдельным апи и посчитай запросы»).
# Один обычный вызов рабочего сервиса на этом же сервере. Фильтры не запускаются, платных моделей нет;
# запросы к Google идут через прокси сервиса, как при обычном прогоне. На экран — только числа.
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/light_count_run.sh
set -uo pipefail
echo "до: сервис: $(systemctl is-active fgs-backend || true); выложен $(cut -c1-7 /opt/fgs/DEPLOYED 2>/dev/null)"
cat > /tmp/light_count.py <<'PY'
import json, os, time, urllib.error, urllib.parse, urllib.request

KEY = os.environ["ACCESS_OWNER_KEY"].strip()
SEED, COUNTRY = "установка кондиционера цена", "kz"
q = urllib.parse.urlencode({"seed": SEED, "country": COUNTRY})
req = urllib.request.Request(f"http://127.0.0.1:8000/api/light-search-count?{q}", headers={"Authorization": f"Bearer {KEY}", "User-Agent": "fgs-light-count"})
t = time.time()
try:
    with urllib.request.urlopen(req, timeout=900) as r:
        d = json.loads(r.read())
except urllib.error.HTTPError as e:
    print(f"HTTP {e.code}"); raise SystemExit(0)
except Exception as e:
    print(f"ошибка {type(e).__name__}"); raise SystemExit(0)
print(f"сид: {d.get('seed')} → отправлен как: {d.get('seed_sent')}; страна {d.get('country')}; язык {d.get('language')}; сборка {d.get('build')}; {time.time() - t:.0f} с")
h, hp = d.get("http_requests") or {}, d.get("http_requests_process") or {}
print(f"HTTP-ЗАПРОСОВ УШЛО (счёт на уровне отправки): {h.get('total')}; из них к Google {h.get('google')}; по адресам: {json.dumps(h.get('by_host'), ensure_ascii=False)}")
print(f"все HTTP-запросы процесса за время вызова: {hp.get('total')}; по адресам: {json.dumps(hp.get('by_host'), ensure_ascii=False)}")
for name, title in (("suffix", "суффикс"), ("prefix", "префикс"), ("infix", "инфикс")):
    print(f"== {title}: {json.dumps((d.get('parsers') or {}).get(name), ensure_ascii=False)}")
print(f"ВМЕСТЕ: {json.dumps(d.get('total'), ensure_ascii=False)}")
PY
systemd-run --quiet --wait --pipe --collect -p User=fgs -p EnvironmentFile=/opt/fgs/.env -p RuntimeMaxSec=1200 \
  /opt/fgs/venv/bin/python -u /tmp/light_count.py 2>&1 || echo "вызов завершился с ошибкой"
rm -f /tmp/light_count.py
echo "подключение эндпоинта в журнале сервиса: $(journalctl -u fgs-backend --since "$(systemctl show fgs-backend -p ActiveEnterTimestamp --value)" --no-pager -o cat 2>/dev/null | grep -c 'light-search-count\] не подключён') сообщений об ошибке"
echo "после: сервис: $(systemctl is-active fgs-backend || true)"
exit 0
