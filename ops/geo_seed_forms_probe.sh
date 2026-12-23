#!/usr/bin/env bash
# Падежи города сида со сменой основы (23.12, ОАЭ): «дубай» → «в дубае». Бесплатно, без LLM, мои фразы.
# 1) схема и индексы таблиц name / name_infl / place; 2) строки базы для форм; 3) как geo_garbage режет пары
#    «сид — ключ» по городам со сменой основы и по контрольным городам.
set -uo pipefail
W=$(mktemp -d /tmp/gsf-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
cat > "$W/p.py" <<'PY'
import io, logging, sqlite3, sys, time
sys.path.insert(0, "/opt/fgs/app")
buf = io.StringIO()
h = logging.StreamHandler(buf); h.setLevel(logging.INFO)
logging.getLogger().addHandler(h); logging.getLogger().setLevel(logging.INFO)
from filters import geo_garbage_filter as G
con = sqlite3.connect(f"file:{G.GEO_SQLITE_PATH}?mode=ro&immutable=1", uri=True)
print("источник:", G.GEO_SQLITE_PATH, len(G._GEO_FROMS))
for (sql,) in con.execute("SELECT sql FROM sqlite_master WHERE tbl_name IN ('name','name_infl','place') AND sql IS NOT NULL"):
    print("схема:", " ".join(sql.split())[:230])
for k in ("дубай", "дубае", "дубаи", "орел", "орле", "елец", "ельце", "аксай", "аксае", "бахчисарай", "бахчисарае"):
    rows = con.execute("SELECT 'name', x.key, p.gid, p.cc, p.pop, p.fclass, p.fcode FROM name x JOIN place p ON p.gid=x.gid "
                       "WHERE x.key=? AND p.fclass IN ('P','A','T') UNION ALL "
                       "SELECT 'infl', x.key, p.gid, p.cc, p.pop, p.fclass, p.fcode FROM name_infl x JOIN place p ON p.gid=x.gid "
                       "WHERE x.key=? AND p.fclass IN ('P','A','T') ORDER BY 5 DESC LIMIT 4", (k, k)).fetchall()
    print("база", k, rows)
t = time.time()
print("имён у gid Дубая:", con.execute("SELECT count(*) FROM name WHERE gid=(SELECT p.gid FROM name x JOIN place p ON p.gid=x.gid "
      "WHERE x.key='дубай' AND p.fclass='P' ORDER BY p.pop DESC LIMIT 1)").fetchone(), f"{time.time()-t:.3f}s")
PAIRS = [
    ("аренда авто дубай", "аренда авто в дубае недорого", "ae"),
    ("купить квартиру в дубае", "купить квартиру дубай марина", "ae"),
    ("купить квартиру в дубае", "купить квартиру в дубае недорого", "ae"),
    ("доставка цветов орел", "доставка цветов в орле", "ru"),
    ("доставка цветов елец", "доставка цветов в ельце", "ru"),
    ("доставка цветов аксай", "доставка цветов в аксае", "kz"),
    ("такси бахчисарай", "такси в бахчисарае недорого", "ua"),
    ("доставка цветов кривой рог", "доставка цветов в кривом роге", "ua"),
    ("доставка цветов набережные челны", "доставка цветов в набережных челнах", "ru"),
    ("доставка цветов тверь", "доставка цветов в твери", "ru"),
    ("доставка цветов гомель", "доставка цветов в гомеле", "by"),
    ("доставка цветов днепр", "доставка цветов в днепре", "ua"),
    ("доставка цветов шарджа", "доставка цветов в шардже", "ae"),
    ("доставка цветов абу даби", "доставка цветов в абу даби", "ae"),
    ("доставка цветов лиепая", "доставка цветов в лиепае", "lv"),
    ("доставка цветов ереван", "доставка цветов в ереване", "am"),
    ("доставка цветов кишинев", "доставка цветов в кишиневе", "md"),
    ("доставка цветов брест", "доставка цветов в бресте", "by"),
]
for seed, kw, cc in PAIRS:
    buf.truncate(0); buf.seek(0)
    out = G.filter_geo_garbage({"keywords": [kw], "anchors": []}, seed, cc)
    cut = [(a.get("anchor_reason") or a.get("reason")) for a in out.get("anchors") or []]
    sc = [l.split("seed_city:")[1].strip() for l in buf.getvalue().splitlines() if "seed_city:" in l]
    print(f"{'ок  ' if kw in (out.get('keywords') or []) else 'РЕЖЕТ'} {cc} | {seed} → {kw} | город сида {sc} | {cut}")
PY
chown -R fgs:fgs "$W"
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env -p MemoryMax=3G \
  -p WorkingDirectory=/opt/fgs/app /opt/fgs/venv/bin/python -u "$W/p.py" 2>&1 | grep -v "^\s*$" | grep -v "^\[" | tail -60
