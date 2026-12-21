#!/usr/bin/env bash
# Мои проверочные фразы (не данные прогонов) через /api/apply-filters сервера — решения и причины по каждой.
# Пункты 23–24 (районы диаспоры, «баден баден», чужие регионы). Цепочка — бесплатная (без LLM).
# 21.12: «мкр джал» (KG) после П7. 21.12: П19 «старый город».
set -uo pipefail
W=$(mktemp -d /tmp/fp-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
cat > "$W/p.py" <<'PY'
import json, os, urllib.request
KEY = os.environ["ACCESS_OWNER_KEY"].strip()
FILTERS = "pre,geo,nogeoexist,bpf,l0,l15v2"
# CASES = [
#     ("аккумулятор на скутер", "ua", ["аккумулятор на скутер хонда", "аккумулятор скутер хонда дио", "аккумулятор хонда дио 18",
#                                      "аккумулятор хонда дио 27", "аккумулятор honda dio 34", "аккумулятор дио 27",
#                                      "аккумулятор цена", "аккумулятор скутер цена"]),
#     ("купить ртх 3060", "uz", ["купить ртх 3060", "rtx 3060 цена ташкент", "сколько стоит ртх 3060", "ртх 3060 б у",
#                                "rtx 3060 аналоги", "купить ртх 3060 ti"]),
#     ("установка кондиционера цена", "ru", ["установка кондиционера в приору", "установка кондиционера на гранту",
#                                            "установка кондиционера в приору цена", "установка кондиционера на гранту цена",
#                                            "установка кондиционера приора", "установка кондиционера в горячим"]),
# ]
# # 21.12: «мкр» — первое слово района «мкр …» не обрывок города (П7, 20.12); контроль — обрывок составного города
# CASES = [
#     ("купить квартиру в джале", "kg", ["купить квартиру мкр джал", "купить квартиру в мкр джал", "мкр джал купить квартиру",
#                                      "купить квартиру джал", "купить квартиру мкр джал цена", "купить квартиру йошкар"]),
# ]
# 21.12 П19: общее название района без города в гео-базе («старый город», «сохо») — не чужой город; контроль —
# настоящие чужие города и общее название, которое само город («заречный»)
CASES = [
    ("такси из аэропорта", "am", ["такси из аэропорта в старый город", "трансфер в старый город", "отель в старом городе",
                                 "экскурсия по старому городу", "такси из аэропорта барселона",
                                 "отель старый город барселона", "такси из аэропорта заречный"]),
    ("купить квартиру", "kz", ["квартира в сохо купить", "аренда квартиры сохо астана", "купить квартиру в лондоне"]),
    ("отель", "ua", ["отель в старом городе", "отель старый город львов", "отель в старом городе барселоны"]),
]
def kt(k):
    return k if isinstance(k, str) else (k.get("keyword") or k.get("query") or "")
for seed, cc, kws in CASES:
    body = json.dumps({"keywords": kws, "seed": seed, "country": cc, "language": "ru", "filters": FILTERS}, ensure_ascii=False).encode()
    req = urllib.request.Request("http://127.0.0.1:8000/api/apply-filters", data=body, method="POST",
                                 headers={"Authorization": "Bearer " + KEY, "Content-Type": "application/json", "X-Run": "probe-ab",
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
