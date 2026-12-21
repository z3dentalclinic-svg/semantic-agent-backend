#!/usr/bin/env bash
# Схема кабинета и сводка прогонов по пользователям за 7 дней (только числа и служебные поля, без почты и сидов). Только чтение.
set -uo pipefail
sudo -u fgs /opt/fgs/venv/bin/python - <<'PY'
import sqlite3
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True, timeout=30)
for (t,) in db.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"):
    cols = [r[1] for r in db.execute(f"PRAGMA table_info({t})")]
    n = db.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
    print(f"{t} ({n}): {cols}")
print("created_at примеры:", [r[0] for r in db.execute("SELECT created_at FROM runs ORDER BY rowid DESC LIMIT 3")])
ucols = [r[1] for r in db.execute("PRAGMA table_info(users)")] if db.execute("SELECT 1 FROM sqlite_master WHERE name='users'").fetchone() else []
safe = [c for c in ucols if c in ("id", "role", "is_owner", "is_admin", "owner", "status", "kind", "created_at", "markup", "tester")]
print("users (служебные поля):", safe)
if safe:
    for r in db.execute(f"SELECT {', '.join(safe)} FROM users ORDER BY id LIMIT 40"):
        print("  ", r)
print("прогоны по user_id (все / с 14.12 по created_at как текст):")
for r in db.execute("SELECT user_id, COUNT(*), MIN(created_at), MAX(created_at) FROM runs GROUP BY user_id ORDER BY user_id"):
    print("  ", r)
PY
