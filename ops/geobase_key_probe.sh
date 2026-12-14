#!/usr/bin/env bash
# Строки общей базы по нескольким названиям: место, класс, население, язык, пометки (только чтение).
set -uo pipefail
cat > /tmp/gb_kp.py <<'PY'
import sqlite3
b = sqlite3.connect("file:/var/data/geobase.sqlite?mode=ro&immutable=1", uri=True)
for k in ["жума шаары", "жума-шаары", "жума", "ош", "джума"]:
    rows = b.execute("SELECT p.gid, p.cc, p.fclass, p.fcode, p.pop, n.lang, n.flags FROM name n JOIN place p ON p.gid = n.gid "
                     "WHERE n.key = ? ORDER BY p.pop DESC LIMIT 6", (k,)).fetchall()
    print(k, rows)
print("хвосты шаары по языкам:", b.execute("SELECT lang, COUNT(*) FROM name WHERE key LIKE '% шаары' OR key LIKE '%-шаары' GROUP BY lang").fetchall())
print("хвосты қаласы по языкам:", b.execute("SELECT lang, COUNT(*) FROM name WHERE key LIKE '% қаласы' OR key LIKE '%-қаласы' GROUP BY lang").fetchall())
PY
chmod 644 /tmp/gb_kp.py
systemd-run --quiet --wait --pipe --collect -p User=fgs -p Nice=10 /opt/fgs/venv/bin/python /tmp/gb_kp.py 2>&1 | tail -12
rm -f /tmp/gb_kp.py
