#!/usr/bin/env bash
# Проба гео-фильтров из ветки (по умолчанию c5-wip) БЕЗ выкладки: код ветки распаковывается во временную папку,
# отдельный процесс Python (от fgs, с окружением сервиса и общей гео-базой) прогоняет на нём geo_garbage
# и (если указано) батч-фильтр на проверочных фразах. Сервис не перезапускается и не трогается.
# Фразы — мои проверочные (не данные прогонов), вывод открытый.
# Запуск: Actions → Server task → ops/probe_branch.sh (на VPS от root).
set -euo pipefail
REF=c5-wip
STAGES="geo"            # geo | geo,bpf
APP=/opt/fgs/app
W=$(mktemp -d /tmp/probe-XXXXXX); chmod 755 "$W"
trap 'rm -rf "$W"' EXIT
git -C "$APP" fetch --quiet origin "+refs/heads/$REF:refs/remotes/origin/$REF"
SHA=$(git -C "$APP" rev-parse "refs/remotes/origin/$REF")
git -C "$APP" archive "$SHA" | tar -x -C "$W"
# данные приложения, которых нет в git (если есть): берём из рабочей копии сервиса
for f in districts.json brands.json retailers.json "cis_extended_cities..json"; do
  [ -f "$APP/$f" ] && [ ! -f "$W/$f" ] && cp -a "$APP/$f" "$W/$f" || true
done
chown -R fgs:fgs "$W"
echo "ветка $REF = ${SHA:0:12}; DEPLOYED $(cut -c1-12 /opt/fgs/DEPLOYED)"
cat > "$W/_probe.py" <<'PY'
import json, logging, os, sys, time
sys.path.insert(0, os.environ["PROBE_DIR"])
logging.disable(logging.WARNING)
stages = os.environ.get("PROBE_STAGES", "geo").split(",")
CASES = [
    ("доставка подарков ереван", "am", ["доставка подарков ереван москва", "доставка подарков из еревана в москву",
        "доставка подарков ереван в москве", "доставка подарков москва", "доставка подарков yerevan",
        "доставка подарков из армении в россию", "доставка подарков ереван гюмри", "доставка подарков ереван россия",
        "доставка подарков в москву", "доставка подарков и цветов yerevan армения"]),
    ("доставка подарков москва", "ru", ["доставка подарков москва химки", "доставка подарков в россию",
        "доставка подарков москва киев", "доставка подарков москва в киев", "доставка подарков киев",
        "доставка подарков москва южное бутово", "доставка подарков москва внуково", "доставка подарков зеленоград"]),
    ("доставка подарков минск", "by", ["доставка подарков по минскому району", "доставка подарков минский район",
        "доставка подарков минская область", "доставка подарков минск москва", "доставка подарков минск в москву",
        "доставка подарков минская область гомель"]),
    ("аренда квартиры в арабкире", "am", ["аренда квартиры в арабкире ереван", "аренда квартиры ереван арабкир",
        "аренда квартиры в арабкире москва", "аренда квартиры арабкир"]),
    ("маршрутка кишинев одесса", "md", ["маршрутка кишинев одесса цена", "маршрутка кишинев киев",
        "маршрутка кишинев бухарест", "маршрутка на одессу из кишинева", "маршрутка бельцы одесса"]),
    ("ремонт техники ереван", "am", ["ремонт техники ереван оболонь", "ремонт техники ереван чиланзар",
        "ремонт техники ереван московская область", "ремонт техники ереван киевская область"]),
    ("билеты киев варшава", "ua", ["билеты киев варшава поезд", "билеты варшава киев", "билеты киев краков",
        "билеты киев львов", "билеты киев варшава в берлин"]),
    ("услуги юриста лондон", "ua", ["услуги юриста лондон бридж", "услуги юриста лондон киев",
        "услуги юриста в лондоне", "услуги юриста москва"]),
    ("ремонт ноутбуков мустамяэ", "ee", ["ремонт ноутбуков мустамяэ минск", "ремонт ноутбуков мустамяэ таллин",
        "ремонт ноутбуков мустамяэ чкалова"]),
]
out = []
t0 = time.time()
if "geo" in stages:
    from filters.geo_garbage_filter import filter_geo_garbage, GEO_SQLITE_PATH
    print("geo_garbage: источник", GEO_SQLITE_PATH, "| загрузка", round(time.time() - t0, 1), "с")
    for seed, cc, kws in CASES:
        r = filter_geo_garbage({"keywords": list(kws)}, seed, cc)
        kept, br = set(r["keywords"]), r.get("_blocked_reasons", {})
        print(f"[{cc}] {seed} | города сида {r.get('_geo_seed_cities')}")
        for k in kws:
            print("    " + ("PASS " if k in kept else "CUT  ") + k + ("" if k in kept else "  | " + str(br.get(k, "?"))))
if "bpf" in stages:
    from filters.batch_post_filter import BatchPostFilter
    t1 = time.time()
    B = BatchPostFilter()
    print("bpf: загрузка", round(time.time() - t1, 1), "с")
    for seed, cc, kws in CASES:
        r = B.filter_batch(list(kws), seed, cc, "ru")
        kept, br = set(r["keywords"]), r.get("blocked_reasons", {})
        print(f"[{cc}] bpf {seed}")
        for k in kws:
            print("    " + ("PASS " if k in kept else "CUT  ") + k + ("" if k in kept else "  | " + str(br.get(k, "?"))))
print("готово за", round(time.time() - t0, 1), "с")
PY
chown fgs:fgs "$W/_probe.py"
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env \
  -p MemoryMax=2500M -p WorkingDirectory="$W" -E PROBE_DIR="$W" -E PROBE_STAGES="$STAGES" \
  /opt/fgs/venv/bin/python -u "$W/_probe.py" 2>&1 | grep -vE "DIAG|SharedModel|CategoryMismatch|^\[E5" | tail -120
