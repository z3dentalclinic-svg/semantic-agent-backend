#!/usr/bin/env bash
# Страна у прогонов кабинета: probe-cc, probe-ab и 8 последних прогонов (id, пользователь, страна, режим, время). Без сидов.
set -uo pipefail
sudo -u fgs /opt/fgs/venv/bin/python - <<'PY'
import datetime, sqlite3
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True, timeout=30)
f = lambda t: datetime.datetime.fromtimestamp(float(t or 0), datetime.timezone.utc).strftime("%d.%m %H:%M:%S")
for r in db.execute("SELECT id, user_id, region, mode, updated_at FROM runs WHERE id IN ('probe-cc', 'probe-ab')"):
    print("probe:", r[0], "user", r[1], "region", repr(r[2]), r[3], f(r[4]))
for r in db.execute("SELECT id, user_id, region, mode, updated_at FROM runs ORDER BY updated_at DESC LIMIT 8"):
    print("last:", r[0][:24], "user", r[1], "region", repr(r[2]), r[3], f(r[4]))
PY
