#!/usr/bin/env bash
# Мои проверочные фразы (не данные прогонов) через /api/apply-filters сервера — решения и причины по каждой.
# Пункты 23–24 (районы диаспоры, «баден баден», чужие регионы). Цепочка — бесплатная (без LLM).
set -uo pipefail
W=$(mktemp -d /tmp/fp-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
cat > "$W/p.py" <<'PY'
import json, os, urllib.request
KEY = os.environ["ACCESS_OWNER_KEY"].strip()
FILTERS = "pre,geo,nogeoexist,bpf,l0"
CASES = [
    ("ремонт телефонов", "ua", ["ремонт телефонов бавария", "ремонт телефонов в баварии", "ремонт телефонов мюнхен бавария",
                                "ремонт телефонов брайтон бич", "ремонт телефонов на брайтон бич", "ремонт телефонов норт йорк",
                                "ремонт телефонов баден баден", "ремонт телефонов в баден бадене", "ремонт телефонов киев",
                                "ремонт телефонов тироль", "ремонт телефонов в тироле", "ремонт телефонов каталония"]),
    ("отели", "ru", ["отели баден баден", "отели в баден бадене", "отели брайтон бич", "отели бавария", "отели сочи"]),
]
def kt(k):
    return k if isinstance(k, str) else (k.get("keyword") or k.get("query") or "")
for seed, cc, kws in CASES:
    body = json.dumps({"keywords": kws, "seed": seed, "country": cc, "language": "ru", "filters": FILTERS}, ensure_ascii=False).encode()
    req = urllib.request.Request("http://127.0.0.1:8000/api/apply-filters", data=body, method="POST",
                                 headers={"Authorization": "Bearer " + KEY, "Content-Type": "application/json", "X-Run": "probe-p23",
                                          "User-Agent": "fgs-probe"})
    d = json.loads(urllib.request.urlopen(req, timeout=300).read().decode())
    dec = {}
    for k in d.get("keywords") or []:
        dec[kt(k)] = "VALID"
    for k in d.get("keywords_grey") or []:
        dec[kt(k)] = "GREY"
    bl = (d.get("_trace") or {}).get("blocked_keywords") or {}
    for kw, b in bl.items():
        r = (b or {}).get("reason")
        if isinstance(r, dict):
            r = r.get("reason")
        dec[kw] = f"TRASH {(b or {}).get('blocked_by')}: {str(r)[:150]}"
    c5 = set(d.get("_c5_intl_keywords") or [])
    print(f"== {seed} ({cc})")
    for k in kws:
        print(f"   {k}: {dec.get(k, '?')}{'  [С5]' if k in c5 else ''}")
PY
chown -R fgs:fgs "$W"
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env \
  -p WorkingDirectory=/opt/fgs/app /opt/fgs/venv/bin/python -u "$W/p.py" 2>&1 | tail -40
