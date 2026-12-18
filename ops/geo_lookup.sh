#!/usr/bin/env bash
# Справка по общей гео-базе и решениям geo_garbage на проверочных фразах (мои фразы, не данные прогонов) —
# для разбора ложных «городов» (название места совпадает с обычным словом, валютой, брендом, районом).
# Код берётся из ветки (по умолчанию c5-wip) во временную папку; сервис не трогается. Вывод открытый.
# Запуск: Actions → Server task → ops/geo_lookup.sh (на VPS от root).
set -euo pipefail
REF=c5-wip
APP=/opt/fgs/app
W=$(mktemp -d /tmp/geolook-XXXXXX); chmod 755 "$W"
trap 'rm -rf "$W"' EXIT
git -C "$APP" fetch --quiet origin "+refs/heads/$REF:refs/remotes/origin/$REF"
SHA=$(git -C "$APP" rev-parse "refs/remotes/origin/$REF")
git -C "$APP" archive "$SHA" | tar -x -C "$W"
for f in districts.json brands.json retailers.json; do
  [ -f "$APP/$f" ] && [ ! -f "$W/$f" ] && cp -a "$APP/$f" "$W/$f" || true
done
chown -R fgs:fgs "$W"
echo "ветка $REF = ${SHA:0:12}; DEPLOYED $(cut -c1-12 /opt/fgs/DEPLOYED)"
cat > "$W/_look.py" <<'PY'
import logging, os, sys
sys.path.insert(0, os.environ["PROBE_DIR"])
logging.disable(logging.WARNING)
from geo import geobase
NAMES = ["душанбе", "алиф", "сомон", "сомони", "ширак", "каменная горка", "шереметьево", "домодедово", "балашиха", "утена",
         "тарту", "мустакиви", "ачапняк", "сокол", "машине", "казанского", "один", "лида", "нарва", "austin", "oakland",
         "calabasas", "dallas", "houston", "nokia"]
res = geobase.lookup(NAMES)
for n in NAMES:
    rows = sorted(res.get(n, []), key=lambda r: -r["pop"])
    print(f"{n}: {len(rows)} мест")
    for r in rows[:6]:
        print(f"    {r['cc']} {r['fclass']}/{r['fcode']} нас.{r['pop']} город:{r['city']} язык:{r['lang']} флаги:{r['flags']}")
try:
    from geo import districts as gd
    for n in ["каменная горка", "ширак", "мустакиви", "ачапняк", "сокол", "арабкир"]:
        print(f"район «{n}»: страны {sorted(gd.countries(n))} города {sorted(gd.cities(n))[:5]} общий={gd.is_generic(n)}")
except Exception as e:
    print("районы:", e)
w, multi, best = geobase.city_index(1000)
for n in ["душанбе", "алиф", "сомон", "ширак", "шереметьево", "утена", "austin", "oakland", "calabasas", "nokia"]:
    print(f"city_index «{n}»: {w.get(n)} нас.{best.get(n)} мульти {multi.get(n)}")
try:
    from filters.batch_post_filter import _RU_LANG_AREA as _Z
    for n in ["душанбе", "бишкек", "алматы"]:
        print(f"own_countries «{n}»:", sorted(geobase.own_countries(n, w, multi, _Z)))
    _wk = geobase.weak_city_index(1000)
    print("weak «душанбе»:", _wk.get("душанбе"))
except Exception as e:
    print("own_countries:", e)
from filters.geo_garbage_filter import filter_geo_garbage
CASES = [
    ("алиф кредит", "tj", ["алиф кредит онлайн", "алиф кредит 1000 рублей в сомони", "алиф кредит душанбе"]),
    ("ремонт телевизоров гюмри", "am", ["ремонт телевизоров гюмри ширак", "ремонт телевизоров гюмри ширакская область"]),
    ("ремонт телевизоров ванадзор", "am", ["ремонт телевизоров ванадзор ширак", "ремонт телевизоров ванадзор лори"]),
    ("доставка тортов минск", "by", ["доставка тортов минск каменная горка", "доставка тортов минск сухарево",
        "доставка тортов минск малиновка"]),
    ("трансфер шереметьево", "ru", ["трансфер шереметьево балашиха", "трансфер шереметьево домодедово",
        "трансфер из шереметьево в балашиху"]),
    ("трансфер вильнюс", "lt", ["трансфер вильнюс утена", "трансфер вильнюс каунас", "трансфер из вильнюса в утену"]),
    ("ремонт планшетов мустамяэ", "ee", ["ремонт планшетов мустамяэ таллин", "ремонт планшетов ласнамяэ",
        "ремонт планшетов мустамяэ минск", "ремонт планшетов"]),
    ("доставка тортов таллин", "ee", ["доставка тортов таллин мустамяэ", "доставка тортов таллин в ласнамяэ",
        "доставка тортов таллин тарту", "доставка тортов таллин хельсинки"]),
]
for seed, cc, kws in CASES:
    r = filter_geo_garbage({"keywords": list(kws)}, seed, cc)
    kept, br = set(r["keywords"]), r.get("_blocked_reasons", {})
    print(f"[{cc}] {seed} | города сида {r.get('_geo_seed_cities')}")
    for k in kws:
        print("    " + ("PASS " if k in kept else "CUT  ") + k + ("" if k in kept else "  | " + str(br.get(k, "?"))))
PY
chown fgs:fgs "$W/_look.py"
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env \
  -p MemoryMax=2500M -p WorkingDirectory="$W" -E PROBE_DIR="$W" \
  /opt/fgs/venv/bin/python -u "$W/_look.py" 2>&1 | grep -vE "DIAG|SharedModel|CategoryMismatch|^\[E5|^\[L0_|^\[L0 " | tail -300
