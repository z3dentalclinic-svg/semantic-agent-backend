#!/usr/bin/env bash
# Живая проверка платных слоёв на сервере (стоит центы): по одному прогону каждого пути.
#   1) /api/light-search — полный прямой путь: парсеры + pre,geo(+geo_exist LLM),bpf,rel,l0,l15v2,l2,L2.5,L3
#      (L3 = gpt-5.6-sol medium, как в autopilot; сид с городом, чтобы сработал geo_exist)
#   2) /api/relevant-search — генерация вариантов + парсинг + фильтры + перекрёстный L2.5 + кластеризация + планировщик
#   3) бесплатные GET: статус планировщика, списки моделей модулей, админ-сводка ворот, кабинет
# Ищет в ответах любые поля error/filter_error и печатает сводку по стоимости и времени.
# Запуск: Actions → Server task → ops/smoke_llm.sh (на VPS от root, запросы идут через nginx на этом же сервере).
set -uo pipefail
cat > /tmp/smoke.py <<'PY'
import json, os, sys, time, urllib.parse, urllib.request
KEY = os.environ["ACCESS_OWNER_KEY"].strip()
BASE = "http://127.0.0.1"
H = {"Authorization": f"Bearer {KEY}", "Content-Type": "application/json", "User-Agent": "fgs-smoke"}
FAIL = []

def call(path, body=None, timeout=900):
    req = urllib.request.Request(BASE + path, data=json.dumps(body).encode() if body is not None else None, headers=H,
                                 method="POST" if body is not None else "GET")
    t = time.time()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read(); st = r.status
    except urllib.error.HTTPError as e:
        raw = e.read(); st = e.code
    dt = time.time() - t
    try: data = json.loads(raw)
    except Exception: data = {"_raw": raw[:300].decode("utf-8", "replace")}
    return st, data, dt

def errors(o, path=""):
    out = []
    if isinstance(o, dict):
        for k, v in o.items():
            empty = v in (None, "", [], {}, 0, False) or (isinstance(v, list) and all(x in (None, "", 0) for x in v))
            if isinstance(k, str) and ("error" in k.lower()) and not empty:
                out.append(f"{path}/{k}: {json.dumps(v, ensure_ascii=False)[:200]}")
            out += errors(v, f"{path}/{k}")
    elif isinstance(o, list):
        for i, v in enumerate(o[:2000]): out += errors(v, f"{path}[{i}]")
    return out

def report(name, st, data, dt, need=()):
    errs = errors(data)
    miss = [k for k in need if not data.get(k)]
    ok = st == 200 and not errs and not miss
    print(f"\n{'OK  ' if ok else 'FAIL'} | {name} | HTTP {st} | {dt:.1f}s")
    if not ok: FAIL.append(name)
    for e in errs[:15]: print(f"       ошибка: {e}")
    for k in miss: print(f"       пусто: {k}")
    return ok

# 1) прямой путь, полная цепочка
q = urllib.parse.urlencode({"seed": "ремонт пылесосов днепр", "country": "ua", "language": "ru",
                            "filters": "pre,geo,bpf,rel,l0,l15v2,l2,l25,l3"})
st, d, dt = call(f"/api/light-search?{q}")
report("light-search: парсинг + полная цепочка (geo_exist, L2.5, L3 gemini по умолчанию)", st, d, dt, need=("keywords",))
print(f"       VALID {len(d.get('keywords') or [])}, GREY {len(d.get('keywords_grey') or [])}, TRASH {len(d.get('anchors') or [])}")
print(f"       слои: {d.get('_filters_enabled')}")
print(f"       время слоёв: {d.get('_filter_timings')}")
for k in ("l2_5_stats", "l3_stats", "_geo_exist_stats", "geo_exist_stats"):
    if d.get(k): print(f"       {k}: {json.dumps(d[k], ensure_ascii=False)[:400]}")

# 1b) те же ключи через apply-filters с L3 как в autopilot (gpt-5.6-sol, medium)
raw = list(dict.fromkeys((d.get("keywords") or []) + (d.get("keywords_grey") or [])))[:400]
st, d2, dt = call("/api/apply-filters", {"keywords": raw, "seed": "ремонт пылесосов днепр", "country": "ua", "language": "ru",
                  "filters": "pre,geo,bpf,l0,l15v2,l2,l25,l3", "l3_model": "gpt-5.6-sol", "l3_effort": "medium", "planner": True})
report("apply-filters: L3 = gpt-5.6-sol medium (как autopilot) + планировщик Google", st, d2, dt, need=("keywords",))
for k in ("l2_5_stats", "l3_stats", "planner"):
    if d2.get(k): print(f"       {k}: {json.dumps(d2[k], ensure_ascii=False)[:400]}")

# 2) релевантный режим целиком
q = urllib.parse.urlencode({"seed": "доставка цветов", "country": "ua", "language": "ru", "clustering": "true",
                            "cluster_model": "gemini-3.1-flash-lite-preview", "l3_model": "gpt-5.6-sol", "l3_effort": "medium"})
st, d, dt = call(f"/api/relevant-search?{q}", timeout=1200)
report("relevant-search: генерация + парсинг + фильтры + кросс-L2.5 + кластеризация", st, d, dt)
print(f"       верхние поля: {sorted(d.keys())[:40]}")
print(f"       источники: {json.dumps(d.get('sources') or d.get('variants'), ensure_ascii=False)[:400]}")
print(f"       VALID {len(d.get('keywords') or [])}, GREY {len(d.get('keywords_grey') or [])}, кластеров: {len((d.get('clustering') or {}).get('clusters') or d.get('clusters') or [])}")

# 3) бесплатные GET
for name, path in [("планировщик Google: статус", "/api/keyword-planner/status"),
                   ("кластеризация: модели", "/api/test-clustering/models"),
                   ("карта интентов: модели", "/api/intent-map/models"),
                   ("портрет клиента: модели", "/api/client-portrait/models"),
                   ("карта контента: модели", "/api/content-map/models"),
                   ("минус-слова: модели", "/api/minus-test/models"),
                   ("минус из семантики: модели", "/api/minus-semantics/models"),
                   ("доступ: health", "/access/health"),
                   ("админка: сводка (база пользователей)", "/access/admin/overview"),
                   ("оплата: конфиг", "/cabinet/pay/config"),
                   ("прокси: статус пула", "/debug/proxy-status")]:
    st, d, dt = call(path)
    report(name, st, d, dt)
    # лог Actions публичный: только структура ответа, без значений (там пользователи, адреса прокси)
    shape = {k: (f"list[{len(v)}]" if isinstance(v, list) else f"dict[{len(v)}]" if isinstance(v, dict) else type(v).__name__)
             for k, v in d.items()} if isinstance(d, dict) else type(d).__name__
    print(f"       поля: {shape}")

print(f"\n== ИТОГ: FAIL {len(FAIL)} ==")
for n in FAIL: print("FAIL:", n)
sys.exit(1 if FAIL else 0)
PY
chmod 644 /tmp/smoke.py
systemd-run --quiet --wait --pipe --collect -p User=fgs -p EnvironmentFile=/opt/fgs/.env /opt/fgs/venv/bin/python -u /tmp/smoke.py
rc=$?
rm -f /tmp/smoke.py
echo; echo "== журнал сервиса за прогон: ошибки =="
journalctl -u fgs-backend --since "-25 min" --no-pager | grep -iE 'traceback|error|exception' | grep -viE 'error_count|errors=0|"error": null|ERROR: 0|error=0|_error: 0' | tail -40 || true
exit $rc
