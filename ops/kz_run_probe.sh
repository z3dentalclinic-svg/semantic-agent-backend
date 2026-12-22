#!/usr/bin/env bash
# Прогон Andrew 22.12 (KZ): 1) время geo_garbage в последних прогонах (из сохранённых ответов, только числа);
# 2) повтор pre+geo на тех же ключах дважды (бесплатно) — время geo_garbage холодное/тёплое; 3) планировщик Google:
# сколько идей даёт его сид (берётся из кабинета, не печатается) по KZ и UA и мои фразы по KZ. Только чтение кабинета.
set -uo pipefail
RID="r_b1a04c0a6375221d2e"
echo "служба: $(systemctl show fgs-backend -p ActiveEnterTimestamp -p NRestarts | tr '\n' ' ')"
W=$(mktemp -d /tmp/kzp-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
cat > "$W/p.py" <<'PY'
import asyncio, datetime, gzip, json, logging, os, sqlite3, sys, time, urllib.request
sys.path.insert(0, "/opt/fgs/app"); logging.disable(logging.WARNING)
RID = sys.argv[1]
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True, timeout=30); db.row_factory = sqlite3.Row
f = lambda t: datetime.datetime.fromtimestamp(float(t or 0), datetime.timezone.utc).strftime("%d.%m %H:%M")
print("1) время фильтров в последних прогонах (users 0/14, не повторы):")
rows = db.execute("SELECT r.id, r.user_id, r.region, o.file, o.ts FROM runs r JOIN run_ops o ON o.run_id = r.id "
                  "WHERE o.op = 'filters' AND r.user_id IN (0, 14) AND o.ts >= 1797638400 ORDER BY o.ts DESC").fetchall()
n = 0
for r in rows:
    if not (r["id"].startswith("r_") or r["id"].startswith("probe")):
        continue
    try:
        with gzip.open(os.path.join("/var/data/runs", str(r["user_id"]), r["id"], r["file"]), "rt", encoding="utf-8") as fh:
            d = json.load(fh)
    except Exception:  # noqa: BLE001
        continue
    ft = d.get("_filter_timings") or {}
    tr = d.get("_trace") or {}
    print(f"   {f(r['ts'])} {r['id'][:14]} u{r['user_id']} {tr.get('country')} вход {tr.get('input_count')} | geo_garbage {ft.get('geo_garbage_filter')} "
          f"| bpf {ft.get('batch_post_filter')} | l0 {ft.get('l0_filter')} | l2.5+l3 {ft.get('l2_5_filter')} | всего {tr.get('total_time')}")
    n += 1
    if n >= 25:
        break
run = db.execute("SELECT * FROM runs WHERE id = ?", (RID,)).fetchone()
op = db.execute("SELECT file FROM run_ops WHERE run_id = ? AND op = 'parse'", (RID,)).fetchone()
with gzip.open(os.path.join("/var/data/runs", str(run["user_id"]), RID, op["file"]), "rt", encoding="utf-8") as fh:
    parse = json.load(fh)
seed, kws = parse.get("seed") or run["seed"], parse.get("keywords") or []
print(f"2) повтор pre+geo (без LLM) на {len(kws)} ключах прогона, KZ:")
KEY = os.environ["ACCESS_OWNER_KEY"].strip()
for i in (1, 2):
    body = json.dumps({"keywords": kws, "seed": seed, "country": "kz", "language": "ru", "filters": "pre,geo,nogeoexist",
                       "planner": False}, ensure_ascii=False).encode()
    req = urllib.request.Request("http://127.0.0.1:8000/api/apply-filters", data=body, method="POST",
                                 headers={"Authorization": "Bearer " + KEY, "Content-Type": "application/json",
                                          "X-Run": "probe-gt", "User-Agent": "fgs-probe"})
    t0 = time.time()
    d = json.loads(urllib.request.urlopen(req, timeout=600).read().decode())
    print(f"   повтор {i}: geo_garbage {(d.get('_filter_timings') or {}).get('geo_garbage_filter')} с, весь запрос {time.time() - t0:.1f} с")
print("3) планировщик Google, идей:")
from utils import keyword_planner as KP
async def go():
    for s, cc, label in ((seed, "kz", "сид Andrew, KZ"), (seed, "ua", "сид Andrew, UA"),
                         ("школа английского языка", "kz", "«школа английского языка», KZ"),
                         ("курсы английского языка", "kz", "«курсы английского языка», KZ"),
                         ("английский язык", "kz", "«английский язык», KZ")):
        r = await KP.planner_ideas(s, cc, "ru")
        st = r.get("stats") or {}
        print(f"   {label}: идей {len(r.get('ideas') or [])}, страниц {st.get('pages')}, гео {st.get('geo')}, язык {st.get('language')}, ошибка {r.get('error')}")
asyncio.run(go())
PY
chown -R fgs:fgs "$W"
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env \
  -p MemoryMax=2G -p WorkingDirectory=/opt/fgs/app /opt/fgs/venv/bin/python -u "$W/p.py" "$RID" 2>&1 | tail -200
