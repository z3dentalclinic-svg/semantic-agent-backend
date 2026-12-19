#!/usr/bin/env bash
# Проба гео-фильтров из ветки (по умолчанию c5-wip) БЕЗ выкладки: код ветки распаковывается во временную папку,
# отдельный процесс Python (от fgs, с окружением сервиса и общей гео-базой) прогоняет на нём geo_garbage
# и (если указано) батч-фильтр на проверочных фразах. Сервис не перезапускается и не трогается.
# Фразы — мои проверочные (не данные прогонов), вывод открытый.
# Запуск: Actions → Server task → ops/probe_branch.sh (на VPS от root).
set -euo pipefail
REF=c5-wip
STAGES="geo,bpf,l0"     # geo | geo,bpf | geo,bpf,l0
ONLY="билеты на самолет|починка телефонов"   # только случаи с этими сидами (через |); пусто — все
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
    ("авиабилеты", "uz", ["авиабилеты ташкент москва", "авиабилеты в москву", "авиабилеты москва",
        "авиабилеты в москве", "авиабилеты из москвы в ташкент", "авиабилеты в баку"]),
    ("денежные переводы", "tj", ["денежные переводы в россию", "денежные переводы россия",
        "денежные переводы в россии", "денежные переводы из россии в таджикистан"]),
    ("грузоперевозки украина германия", "ua", ["грузоперевозки киев гамбург", "грузоперевозки харьков мюнхен",
        "грузоперевозки украина германия цена", "грузоперевозки польша", "грузоперевозки в польшу"]),
    ("прокат машин", "lt", ["прокат машин в германии", "прокат машин в германию", "прокат машин германия",
        "прокат машин вильнюс", "прокат машин вильнюс минск"]),
    ("купить смартфон", "kz", ["купить смартфон в украине", "купить смартфон из америки", "купить смартфон в америке",
        "купить смартфон алматы"]),
    ("квартиры посуточно", "az", ["квартиры посуточно 520 микрорайон харьков", "квартиры посуточно баку",
        "квартиры посуточно в москве", "квартиры посуточно баку москва"]),
    ("квартиры посуточно", "am", ["квартиры посуточно арабкир москва", "квартиры посуточно в арабкире москва",
        "квартиры посуточно москва", "квартиры посуточно в арабкире"]),
    ("купить смартфон", "tj", ["купить смартфон в алматы", "купить смартфон из алматы",
        "смартфон из москвы в алматы", "купить смартфон в спб"]),
    ("ремонт телевизоров", "kg", ["ремонт телевизоров в душанбе", "ремонт телевизоров душанбе",
        "ремонт телевизоров в бишкеке"]),
    ("чехол на телефон", "uz", ["чехол на телефон бишкек", "чехол на телефон в бишкеке", "чехол на телефон ташкент"]),
    ("протезирование зубов", "am", ["протезирование зубов в армении цена", "протезирование зубов ереван армения"]),
    ("ремонт холодильников", "by", ["ремонт холодильников в орле", "ремонт холодильников орехово зуево",
        "ремонт холодильников в комсомольске на амуре", "ремонт холодильников в москве", "ремонт холодильников орел"]),
    ("продажа квартир", "ru", ["продажа квартир с котлована алматы", "продажа квартир алматы",
        "продажа квартир с котлована в москве"]),
    ("трансфер", "am", ["трансфер из аэропорта тбилиси", "трансфер с аэропорта тбилиси",
        "трансфер от аэропорта праги до центра", "трансфер с минского аэропорта"]),
    ("аренда квартиры в ласнамяэ", "ee", ["аренда квартиры в ласнамяэ центрум", "аренда квартиры в ласнамяэ гате",
        "аренда квартиры ласнамяэ иванов"]),
    ("трансфер аэропорт баку", "az", ["трансфер от аэропорта баку до старого города",
        "трансфер аэропорт баку в старый город"]),
    ("ремонт телевизоров", "tj", ["ремонт телевизоров в душанбе", "ремонт телевизоров душанбе",
        "ремонт телевизоров в бишкеке"]),
    ("доставка тортов", "am", ["доставка тортов армавир", "доставка тортов в армавире", "доставка тортов гюмри"]),
    ("монтаж кондиционера", "am", ["монтаж сплит системы", "монтаж сплит системы цена", "сплит система цена",
        "купить сплит систему", "сплит системы отзывы", "монтаж мульти сплит системы", "сплит система для дома",
        "ремонт сплит системы", "чистка сплит системы", "сплит система инверторная", "внутренний блок сплит системы",
        "сплит системы рейтинг", "монтаж кондиционера сплит", "монтаж кондиционера в сплите",
        "монтаж кондиционера москва", "монтаж кондиционера ереван"]),
    ("отправка подарков", "am", ["отправка подарков в сша из россии", "отправка подарков из китая в россию",
        "отправка подарков в германию из украины", "отправка подарков из армении в россию",
        "отправка подарков из еревана в москву", "отправка подарков в москву", "отправка подарков в китае из казахстана",
        "подарки в сша из россии", "подарки из китая в россию", "подарки в москву"]),
    ("трансфер шереметьево", "ru", ["трансфер шереметьево домодедово", "трансфер шереметьево внуково цена",
        "трансфер домодедово", "трансфер шереметьево"]),
    ("доставка подарков", "ru", ["доставка подарков дзержинск", "доставка подарков в дзержинске",
        "доставка подарков донецк", "доставка подарков мирный", "доставка подарков михайловка",
        "доставка подарков севастополь"]),
    ("доставка подарков", "ua", ["доставка подарков дзержинск", "доставка подарков мирный"]),
    ("доставка подарков", "by", ["доставка подарков дзержинск"]),
    ("билеты на самолет", "uz", ["билеты на самолет в москву", "билеты на самолет в казань",
        "билеты на самолет в стамбул", "билеты на самолет в германию", "билеты на самолет в турцию",
        "билеты на самолет в новосибирск", "билеты на самолет в баку", "билеты на самолет в сочи",
        "билеты на самолет баку"]),
    ("починка телефонов", "uz", ["починка телефонов в москве", "починка телефонов в казани",
        "починка телефонов в стамбуле", "починка телефонов в германии", "починка телефонов в турции",
        "починка телефонов в новосибирске", "починка телефонов в баку", "починка телефонов в сочи"]),
    ("доставка тортов москва", "ru", ["доставка тортов москва балашиха", "доставка тортов москва химки",
        "доставка тортов москва минск", "доставка тортов москва"]),
]
out = []
try:
    from geo import geobase as _gbx
    _ri = _gbx.region_index(("ADM1",))
    print("регионы базы: всего", len(_ri), "| «душанбе»", _ri.get("душанбе"), "| «армавир»", _ri.get("армавир"),
          "| «бишкек»", _ri.get("бишкек"))
except Exception as _e:
    print("регионы базы:", _e)
GG_INTL = {}   # С5 шаг 4: метка geo_garbage по сидам
GG_OWN = {}    # С5 19.12: метка «своё место рядом» geo_garbage по сидам
GG_FIXD = {}   # П9 19.12: пакет «куда» по ответу geo_garbage
t0 = time.time()
ONLY = [x for x in os.environ.get("PROBE_ONLY", "").split("|") if x]
if ONLY:
    CASES = [c for c in CASES if c[0] in ONLY]
if "geo" in stages:
    from filters.geo_garbage_filter import filter_geo_garbage, GEO_SQLITE_PATH
    print("geo_garbage: источник", GEO_SQLITE_PATH, "| загрузка", round(time.time() - t0, 1), "с")
    for seed, cc, kws in CASES:
        r = filter_geo_garbage({"keywords": list(kws)}, seed, cc)
        kept, br = set(r["keywords"]), r.get("_blocked_reasons", {})
        GG_INTL[(seed, cc)] = set(r.get("_c5_intl_keywords") or [])
        GG_OWN[(seed, cc)] = set(r.get("_c5_own_keywords") or [])
        GG_FIXD[(seed, cc)] = r.get("_c5_fixd_dir")
        print(f"[{cc}] {seed} | города сида {r.get('_geo_seed_cities')}")
        for k in kws:
            print("    " + ("PASS " if k in kept else "CUT  ") + k + ("" if k in kept else "  | " + str(br.get(k, "?")))
                  + ("  [метка С5]" if k in GG_INTL[(seed, cc)] else ""))
if "bpf" in stages:
    t1 = time.time()
    from geo import generate_geo_blacklist_full
    from config import FORBIDDEN_GEO
    from filters import BatchPostFilter, DISTRICTS_EXTENDED
    from filters.geo_garbage_filter import _GEO_POPULATION_CACHE
    B = BatchPostFilter(all_cities_global=generate_geo_blacklist_full(), forbidden_geo=FORBIDDEN_GEO,
                        districts=DISTRICTS_EXTENDED, population_threshold=5000,
                        population_cache=_GEO_POPULATION_CACHE)
    print("bpf: загрузка", round(time.time() - t1, 1), "с")
    for seed, cc, kws in CASES:
        r = B.filter_batch(list(kws), seed, cc, "ru")
        kept, br = set(r["keywords"]), r.get("blocked_reasons", {})
        _bi = set(r.get("c5_intl_keywords") or [])
        print(f"[{cc}] bpf {seed}")
        for k in kws:
            print("    " + ("PASS " if k in kept else "CUT  ") + k + ("" if k in kept else "  | " + str(br.get(k, "?")))
                  + ("  [метка С5]" if k in _bi else ""))
if "l0" in stages:
    # L0 — как в приложении (main.py): GEO_DB из общей базы (места от 15 тыс.) + районы, бренды, ритейлеры;
    # метка own_geo — из батч-фильтра. На вход L0 идут ВСЕ фразы (без отсева предыдущими фильтрами),
    # чтобы увидеть решение L0 само по себе.
    t2 = time.time()
    from geo import geobase as _geobase
    from filters.batch_post_filter import _RU_LANG_AREA as _GB_ZONE
    from filters import DISTRICTS_EXTENDED as _DX
    from filters.l0_filter import apply_l0_filter
    from databases import load_brands_db, load_retailers_db
    GEO_DB = _geobase.l0_geo_db(15000, _GB_ZONE)
    try:
        from geo import districts as _gbd
        if _gbd.source() != "geobase":
            _gbd = None
    except Exception:
        _gbd = None
    for _dn, _dc in _DX.items():
        _c = (_dc or "").lower().strip()
        if not _c or _c == "unknown":
            continue
        GEO_DB.setdefault(_dn, set()).add(_dc.upper())
        if _gbd is not None and not _gbd.is_generic(_dn):
            for _x in _gbd.countries(_dn):
                GEO_DB[_dn].add(_x.upper())
    BR, RT = load_brands_db(), load_retailers_db()
    if "bpf" not in stages:
        B = None
    print("l0: загрузка", round(time.time() - t2, 1), "с")
    import inspect as _insp
    _has_intl = "c5_intl_keywords" in _insp.signature(apply_l0_filter).parameters
    _has_own = "c5_own_keywords" in _insp.signature(apply_l0_filter).parameters
    _has_fixd = "c5_fixd_dir" in _insp.signature(apply_l0_filter).parameters
    for seed, cc, kws in CASES:
        own, intl, c5own = set(), set(), set()
        if B is not None:
            if "c5_fixd_dir" in _insp.signature(B.filter_batch).parameters:
                _br = B.filter_batch(list(kws), seed, cc, "ru", c5_fixd_dir=GG_FIXD.get((seed, cc)))
            else:
                _br = B.filter_batch(list(kws), seed, cc, "ru")
            own = _br.get("own_geo_keywords", set()) or set()
            intl = _br.get("c5_intl_keywords", set()) or set()
            c5own = _br.get("c5_own_keywords", set()) or set()
        intl = set(intl) | GG_INTL.get((seed, cc), set())
        c5own = set(c5own) | GG_OWN.get((seed, cc), set())
        _kw = dict(own_geo_keywords=own)
        if _has_intl:
            _kw["c5_intl_keywords"] = intl
        if _has_own:
            _kw["c5_own_keywords"] = c5own
        if _has_fixd:
            _kw["c5_fixd_dir"] = GG_FIXD.get((seed, cc))
        r = apply_l0_filter({"keywords": list(kws), "anchors": []}, seed=seed, target_country=cc, geo_db=GEO_DB,
                            brand_db=BR, retailer_db=RT, **_kw)
        tr = {t.get("keyword"): t for t in r.get("_l0_trace", [])}
        print(f"[{cc}] l0 {seed}")
        for k in kws:
            t = tr.get(k, {})
            print(f"    {t.get('label', '?'):5} {k}  | {t.get('signals')} {str(t.get('reason') or '')[:120]}")
print("готово за", round(time.time() - t0, 1), "с")
PY
chown fgs:fgs "$W/_probe.py"
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env \
  -p MemoryMax=2500M -p WorkingDirectory="$W" -E PROBE_DIR="$W" -E PROBE_STAGES="$STAGES" -E PROBE_ONLY="$ONLY" \
  /opt/fgs/venv/bin/python -u "$W/_probe.py" 2>&1 | grep -vE "DIAG|SharedModel|CategoryMismatch|^\[E5|^\[L0_|^\[L0 " | tail -1500
