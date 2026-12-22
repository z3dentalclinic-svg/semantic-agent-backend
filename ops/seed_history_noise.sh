#!/usr/bin/env bash
# Тот же сид, что у прогона RID, во всех прогонах кабинета (пользователи 0 и 14): дата, страна, сколько ключей на входе
# фильтров, VALID, сколько VALID без слова «английский» в любой форме (англ/english/ағылш/агылш/инглиш) и кто их
# пропустил (L3 или раньше), модель L3. Сид и ключи не печатаются. Только чтение.
set -uo pipefail
RID="r_b1a04c0a6375221d2e"
sudo -u fgs /opt/fgs/venv/bin/python - "$RID" <<'PY'
import datetime, gzip, json, os, re, sqlite3, sys
RID = sys.argv[1]
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True, timeout=30); db.row_factory = sqlite3.Row
norm = lambda s: re.sub(r"\s+", " ", (s or "").lower().replace("ё", "е")).strip()
seed = norm(db.execute("SELECT seed FROM runs WHERE id = ?", (RID,)).fetchone()["seed"])
f = lambda t: datetime.datetime.fromtimestamp(float(t or 0), datetime.timezone.utc).strftime("%d.%m.%y %H:%M")
W = ("англ", "english", "ағылш", "агылш", "инглиш")
rows = [r for r in db.execute("SELECT * FROM runs WHERE user_id IN (0, 14) ORDER BY created_at") if norm(r["seed"]) == seed]
print("прогонов с тем же сидом:", len(rows))
for r in rows:
    for o in db.execute("SELECT * FROM run_ops WHERE run_id = ? AND op = 'filters' ORDER BY id", (r["id"],)).fetchall():
        try:
            with gzip.open(os.path.join("/var/data/runs", str(r["user_id"]), r["id"], o["file"]), "rt", encoding="utf-8") as fh:
                d = json.load(fh)
        except Exception:  # noqa: BLE001
            continue
        tr = d.get("_trace") or {}
        valid = [k if isinstance(k, str) else (k or {}).get("keyword", "") for k in (d.get("keywords") or [])]
        l3v = {x.get("keyword") for x in (d.get("_l3_trace") or []) if isinstance(x, dict) and x.get("label") == "VALID"}
        lack = [k for k in valid if not any(w in k.lower() for w in W)]
        print(f"   {f(o['ts'])} {r['id'][:16]} u{r['user_id']} страна {tr.get('country') or r['region'] or '?'} | вход {tr.get('input_count')} | VALID {len(valid)} | "
              f"без «английский» {len(lack)} (из них от L3 {sum(1 for k in lack if k in l3v)}) | L3 {(d.get('l3_stats') or {}).get('model')} "
              f"вход {(d.get('l3_stats') or {}).get('input_grey')} VALID {(d.get('l3_stats') or {}).get('l3_valid')}")
PY
