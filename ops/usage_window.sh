#!/usr/bin/env bash
# Запросы к серверу в окне 22.12 17:45–17:55 UTC: время, пользователь, роль, путь, статус, длительность, ожидание очереди.
# Без сидов. И сводка по ресурсам/логам службы в это окно (только строки с длительностью/ошибками, без ключей). Только чтение.
set -uo pipefail
sudo -u fgs /opt/fgs/venv/bin/python - <<'PY'
import datetime, sqlite3
db = sqlite3.connect("file:/var/data/access.sqlite?mode=ro", uri=True, timeout=30)
f = lambda t: datetime.datetime.fromtimestamp(float(t or 0), datetime.timezone.utc).strftime("%H:%M:%S")
a, b = 1797961500, 1797962100   # 17:45–17:55 UTC 22.12
rows = db.execute("SELECT ts, user_id, role, method, path, status, wall_ms, queue_ms FROM usage WHERE ts BETWEEN ? AND ? ORDER BY ts", (a, b)).fetchall()
print("запросов в окне:", len(rows))
for r in rows:
    print(f"   {f(r[0])} u{r[1]} {r[2]} {r[3]} {r[4]} {r[5]} {r[6]} мс, очередь {r[7]} мс")
PY
echo "журнал службы 17:49:30–17:51:10 (строки про время, ошибки, блокировки):"
journalctl -u fgs-backend --since "2026-12-22 17:49:30" --until "2026-12-22 17:51:10" --no-pager -o short-iso 2>/dev/null \
  | grep -iE "locked|timeout|error|warn|geo_garbage|geobase|load|slow|took|секунд|[0-9]+\.[0-9]+s" | sed -E "s/'[^']{0,200}'/'…'/g; s/\"[^\"]{0,200}\"/\"…\"/g" | cut -c1-220 | head -40
echo "нагрузка в 17:50 (sar, если есть):"; (sar -u -s 17:45:00 -e 17:55:00 2>/dev/null || echo "sar нет") | tail -8
