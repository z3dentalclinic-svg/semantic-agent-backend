#!/usr/bin/env bash
# Сверка: индекс городов батч-фильтра (geonamescache, как сейчас) против того же индекса из общей гео-базы.
# Только чтение, сервис не трогает.
set -uo pipefail
AVAIL=$(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo)
echo "свободно памяти: ${AVAIL} МБ"
if [ "${AVAIL:-0}" -lt 1500 ]; then echo "мало памяти — не запускаю"; exit 0; fi
cat > /tmp/geobase_cmp.py <<'PY'
import sys, io, re, contextlib, logging, sqlite3, time, collections
sys.path.insert(0, "/opt/fgs/app")
logging.disable(logging.CRITICAL)
t0 = time.time()
with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
    from geo.blacklist import generate_geo_blacklist_full
    from filters import DISTRICTS_EXTENDED, BatchPostFilter
    from filters.geo_garbage_filter import _GEO_POPULATION_CACHE
    acg = generate_geo_blacklist_full()
    B = BatchPostFilter(all_cities_global=acg, forbidden_geo=set(), districts=DISTRICTS_EXTENDED,
                        population_threshold=5000, population_cache=_GEO_POPULATION_CACHE)
old_w, old_multi = B.all_cities_global, B._name_country_pop
print("старый индекс:", len(old_w), "имён, многострановых", len(old_multi), round(time.time()-t0,1), "с")
APOS = str.maketrans({"’": "'", "ʼ": "'", "`": "'", "ʹ": "'", "´": "'"})
def norm(s):
    s = s.lower().replace("ё", "е").translate(APOS)
    s = re.sub(r"[\-‐-―]", " ", s)
    return re.sub(r"\s+", " ", s).strip()
def alpha_ok(k):
    if not (3 <= len(k) <= 50): return False
    a = False
    for ch in k:
        if ch.isalpha():
            a = True
            o = ord(ch)
            if not (o < 0x80 or 0x400 <= o <= 0x4FF): return False
        elif ch not in " '0123456789": return False
    return a
con = sqlite3.connect("file:/var/data/geobase.sqlite?mode=ro&immutable=1", uri=True)
new_w, best, multi = {}, {}, {}
for key, cc, pop in con.execute("SELECT n.key, p.cc, p.pop FROM place p JOIN name n ON n.gid=p.gid WHERE p.fclass='P' AND p.pop>=1000"):
    if not cc or not alpha_ok(key): continue
    cc = cc.lower(); pop = int(pop or 0)
    pc = new_w.get(key)
    if pc is None:
        new_w[key] = cc; best[key] = pop; continue
    m = multi.get(key)
    if m is None and pc != cc:
        m = multi[key] = {pc: best[key]}
    if m is not None and pop > m.get(cc, -1): m[cc] = pop
    if pop > best[key]: new_w[key] = cc; best[key] = pop
print("новый индекс:", len(new_w), "имён, многострановых", len(multi), round(time.time()-t0,1), "с")
CYR = re.compile("[а-яіїєґ]")
RU15 = {"ua","ru","by","kz","uz","kg","tj","tm","az","am","ge","md","lt","lv","ee"}
old_n = {}
for k, v in old_w.items():
    nk = norm(k)
    if nk not in old_n: old_n[nk] = v
oc = {k for k in old_n if CYR.search(k)}; nc = {k for k in new_w if CYR.search(k)}
print("кириллица: старый", len(oc), "новый", len(nc), "только в старом", len(oc-nc), "только в новом", len(nc-oc))
def own_set(w, m, k):
    s = {w.get(k)} if w.get(k) else set()
    for cc, p in (m.get(k) or {}).items():
        if p >= 50000: s.add(cc)
    return s
old_multi_n = {norm(k): v for k, v in old_multi.items()}
chg = []
for k in oc & nc:
    if old_n[k] != new_w[k]:
        chg.append((k, old_n[k], new_w[k], best.get(k, 0), sorted(((c, p) for c, p in (multi.get(k) or {}).items()), key=lambda x: -x[1])[:4]))
print("кириллица: страна-победитель сменилась у", len(chg))
ru = [c for c in chg if c[1] in RU15 or c[2] in RU15]
print("  из них затрагивают 15 стран RU-версии:", len(ru))
for c in sorted(ru, key=lambda c: -c[3])[:80]: print("  ", c)
print("== только в старом (кириллица, примеры)")
for k in sorted(oc - nc)[:60]: print("  ", k, old_n[k])
print("== только в новом (кириллица, крупные, 15 стран)")
xs = sorted((k for k in nc - oc if new_w[k] in RU15), key=lambda k: -best.get(k, 0))
print("  всего в 15 странах:", len(xs))
for k in xs[:60]: print("  ", k, new_w[k], best.get(k))
print("готово за", round(time.time()-t0,1), "с")
PY
nice -n 15 systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory=/opt/fgs/app \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env -E HOME=/opt/fgs/home \
  -p MemoryMax=3G /opt/fgs/venv/bin/python /tmp/geobase_cmp.py 2>&1 | grep -v DIAG
