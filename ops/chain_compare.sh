#!/usr/bin/env bash
# Сверка цепочки фильтров: Render против сервера на ОДНИХ И ТЕХ ЖЕ ключах.
#   1) сырьё по каждому сиду парсится один раз на сервере (/api/light-search, filters=none);
#   2) это же сырьё отправляется в /api/apply-filters на Render и на сервер;
#   3) сравниваются вердикты по каждому ключу: VALID / GREY / TRASH.
# Только детерминированные слои (без LLM, без планировщика): pre, geo, bpf, l0, l15v2, l2
# (+ шаг «действие сида»). geo_exist выключен флагом nogeoexist — он LLM.
# Сырьё и ответы сохраняются в /opt/fgs/home/chain-compare-<время>/.
# Запуск: Actions → Server task → ops/chain_compare.sh (на VPS от root).
set -uo pipefail
OUT=/opt/fgs/home/chain-compare-$(date -u +%Y%m%d-%H%M)   # папка fgs: /opt/fgs/backup для него закрыт
install -d -o fgs -g fgs -m 700 "$OUT"

cat > /tmp/chain_compare.py <<'PY'
import json, os, sys, time, urllib.parse, urllib.request

OUT = sys.argv[1]
KEY = os.environ["ACCESS_OWNER_KEY"].strip()
VPS = "http://127.0.0.1"
RENDER = "https://semantic-agent-backend.onrender.com"
FILTERS = "pre,geo,nogeoexist,bpf,l0,l15v2,l2"
SEEDS = [
    ("ремонт пылесосов днепр", "ua", "ru"),
    ("доставка цветов киев", "ua", "ru"),
    ("имплантация зубов", "ua", "ru"),
    ("доставка буковель", "ua", "ru"),
    ("купить айфон 16", "ua", "ru"),
    ("нимесил", "ua", "ru"),
    ("ремонт холодильников", "ua", "ru"),
]
H = {"Authorization": f"Bearer {KEY}", "Content-Type": "application/json", "User-Agent": "fgs-chain-compare"}


def call(url, body=None, timeout=900):
    req = urllib.request.Request(url, data=json.dumps(body).encode() if body is not None else None, headers=H,
                                 method="POST" if body is not None else "GET")
    t = time.time()
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read()), time.time() - t


def kw(x):
    return (x if isinstance(x, str) else (x.get("query") or x.get("keyword") or "")).lower().strip()


def verdicts(res):
    v = {}
    for k in res.get("anchors", []) or []:
        v[kw(k)] = "TRASH"
    for k in res.get("keywords_grey", []) or []:
        v[kw(k)] = "GREY"
    for k in res.get("keywords", []) or []:
        v[kw(k)] = "VALID"
    return v


total_diff = 0
for seed, country, lang in SEEDS:
    print(f"\n== {seed} ==", flush=True)
    q = urllib.parse.urlencode({"seed": seed, "country": country, "language": lang, "filters": "none"})
    raw_res, t_parse = call(f"{VPS}/api/light-search?{q}")
    raw = [kw(k) for k in raw_res.get("keywords", [])]
    raw = [k for k in dict.fromkeys(raw) if k]
    print(f"сырьё: {len(raw)} ключей (парсинг на сервере {t_parse:.0f}s)", flush=True)
    if not raw:
        print("ПУСТО — пропуск"); continue
    body = {"keywords": raw, "seed": seed, "country": country, "language": lang, "filters": FILTERS, "planner": False}
    r_vps, t_vps = call(f"{VPS}/api/apply-filters", body)
    r_ren, t_ren = call(f"{RENDER}/api/apply-filters", body)
    with open(f"{OUT}/{seed.replace(' ', '_')}.json", "w", encoding="utf-8") as f:
        json.dump({"seed": seed, "raw": raw, "vps": r_vps, "render": r_ren}, f, ensure_ascii=False)
    a, b = verdicts(r_vps), verdicts(r_ren)
    cnt = lambda v, s: sum(1 for x in v.values() if x == s)  # noqa: E731
    print(f"сервер: VALID {cnt(a,'VALID')} GREY {cnt(a,'GREY')} TRASH {cnt(a,'TRASH')}  ({t_vps:.1f}s)")
    print(f"Render: VALID {cnt(b,'VALID')} GREY {cnt(b,'GREY')} TRASH {cnt(b,'TRASH')}  ({t_ren:.1f}s)")
    diff = sorted(k for k in set(a) | set(b) if a.get(k) != b.get(k))
    total_diff += len(diff)
    if diff:
        print(f"РАСХОЖДЕНИЙ: {len(diff)}")
        for k in diff[:25]:
            print(f"   {k!r}: сервер={a.get(k)} Render={b.get(k)}")
    else:
        print("ИДЕНТИЧНО: все вердикты совпали")
    ta, tb = r_vps.get("_filter_timings") or {}, r_ren.get("_filter_timings") or {}
    if ta or tb:
        print("время по слоям (сервер / Render):", ", ".join(f"{k} {ta.get(k, '-')}/{tb.get(k, '-')}" for k in (ta or tb)))

print(f"\n== ИТОГ: расхождений по всем сидам: {total_diff} ==")
sys.exit(1 if total_diff else 0)
PY
chmod 644 /tmp/chain_compare.py
systemd-run --quiet --wait --pipe --collect -p User=fgs -p EnvironmentFile=/opt/fgs/.env \
  /opt/fgs/venv/bin/python -u /tmp/chain_compare.py "$OUT"
rc=$?
rm -f /tmp/chain_compare.py
echo "файлы сверки: $OUT"
exit $rc
