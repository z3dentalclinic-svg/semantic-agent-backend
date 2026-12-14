#!/usr/bin/env bash
# Записи таблицы районов общей базы по нескольким названиям (только чтение).
set -uo pipefail
cat > /tmp/gb_dp.py <<'PY'
import sqlite3
b = sqlite3.connect("file:/var/data/geobase.sqlite?mode=ro&immutable=1", uri=True)
for k in ["ленинский район", "ленинский", "первомайский район", "свердловский район", "шевченковский район"]:
    rows = b.execute("SELECT cc, COALESCE(city_key, ''), src FROM district WHERE key = ?", (k,)).fetchall()
    ccs = sorted({r[0] for r in rows}); cities = sorted({r[1] for r in rows})
    print(f"{k}: строк {len(rows)}, страны {ccs}, городов {len(cities)}: {cities[:12]}, источники {sorted({r[2] for r in rows})}")
PY
chmod 644 /tmp/gb_dp.py
systemd-run --quiet --wait --pipe --collect -p User=fgs -p Nice=10 /opt/fgs/venv/bin/python /tmp/gb_dp.py 2>&1 | tail -8
rm -f /tmp/gb_dp.py
