#!/usr/bin/env bash
# Общая гео-база (gb_0.3): скачать дампы GeoNames и собрать /var/data/geobase.sqlite.
# Сборка идёт в фоне (systemd-unit geobase-build), скрипт сразу возвращается.
# Ход сборки: Actions → Server task → ops/geobase_status.sh
# Приложение эту базу пока НЕ читает — ничего не меняет в работе сервиса.
set -uo pipefail
# ── Диагностика SSH-подключений (только чтение, на сборку не влияет) ─────────────────────────────
# Иногда машины GitHub не могут подключиться к серверу по SSH (таймаут на порту 22). Смотрим, есть ли
# на самом сервере то, что могло бы их блокировать. Печатаются только настройки и счётчики, без IP.
{
  echo "== диагностика SSH"
  echo "ufw: $(ufw status 2>/dev/null | head -1)"; ufw status verbose 2>/dev/null | grep -E "^(Default|Logging)|22|OpenSSH|LIMIT" | head -8
  for s in fail2ban crowdsec sshguard denyhosts; do printf "%s: %s\n" "$s" "$(systemctl is-active $s 2>/dev/null || true)"; done
  echo "правила DROP/REJECT/limit в iptables: $(iptables -S 2>/dev/null | grep -cE 'DROP|REJECT|limit')"
  echo "из них с портом 22: $(iptables -S 2>/dev/null | grep -E 'DROP|REJECT|limit' | grep -c -- '--dport 22')"
  echo "nft-цепочек с drop: $(nft list ruleset 2>/dev/null | grep -c drop)"
  echo "hosts.deny (непустых строк): $(grep -cvE '^\s*(#|$)' /etc/hosts.deny 2>/dev/null)"
  sshd -T 2>/dev/null | grep -iE "^(port|maxstartups|logingracetime|perSourceMaxStartups|persourcepenalties|usedns) " | tr '\n' ';'; echo
  echo "за 3 ч: входов по ключу $(journalctl -u ssh -u sshd --since '-3h' --no-pager 2>/dev/null | grep -c 'Accepted publickey')," \
       "чужих попыток входа $(journalctl -u ssh -u sshd --since '-3h' --no-pager 2>/dev/null | grep -cE 'Invalid user|Failed password|preauth')," \
       "«drop connections»/MaxStartups $(journalctl -u ssh -u sshd --since '-3h' --no-pager 2>/dev/null | grep -ciE 'beginning to drop|MaxStartups|penalt')," \
       "UFW BLOCK на порт 22: $(journalctl -k --since '-3h' --no-pager 2>/dev/null | grep 'UFW BLOCK' | grep -c 'DPT=22 ')"
  echo "SYN-очередь: syncookies=$(sysctl -n net.ipv4.tcp_syncookies 2>/dev/null) backlog=$(sysctl -n net.ipv4.tcp_max_syn_backlog 2>/dev/null) сейчас SYN-RECV на 22: $(ss -Htn state syn-recv '( sport = :22 )' 2>/dev/null | wc -l)"
  echo "== конец диагностики"
} || true

SRC=/var/data/geobase_src
mkdir -p "$SRC" /var/data/geobase_export
chown fgs:fgs /var/data/geobase_export 2>/dev/null || true
if systemctl is-active --quiet geobase-build; then echo "сборка уже идёт"; systemctl status geobase-build --no-pager | head -5; exit 0; fi
cat > "$SRC/geobase_build.py" <<'GBPY_EOF'
#!/usr/bin/env python3
"""Общая гео-база (gb_0.1, 2026-12-13): одна база географии для всех фильтров.

Источник — дампы GeoNames (download.geonames.org/export/dump):
  allCountries.zip      — все места: класс, код, страна, admin1/admin2, население, координаты
  alternateNamesV2.zip  — названия по языкам (ru, uk, en, …) с пометками «историческое», «разговорное»
  countryInfo.txt       — страны
  admin1CodesASCII.txt  — регионы первого уровня
Плюс districts.json из репозитория (районы с городом) — отдельной таблицей.

Что внутри geobase.sqlite:
  place(gid, fclass, fcode, cc, a1, a2, pop, lat, lon, name, city, wd)
        city — gid крупного города (от 50 тыс.) в пределах 25 км для районов (PPLX и ADM3+/ADMD)
        wd   — Wikidata QID (для главного значения названия, задача С4)
  name(key, gid, lang, flags)   key — название в нижнем регистре и его варианты (ё→е, дефис↔пробел, без апострофа)
        flags: 1 preferred, 2 short, 4 colloquial, 8 historic, 16 main name, 32 ascii name
  district(key, cc, city_key, city_gid, src)   районы из districts.json и из GeoNames
  name_infl(key, gid)   падежные формы русских названий («москве», «киевской области») — только для geo_garbage
  вид geo(name, country, pop, admin1, fclass)  — формат старой /var/data/geo.sqlite
  country(cc, iso3, name, capital, pop, continent, gid)
  admin1(code, name, ascii, gid)
  meta(k, v)

Берутся только названия латиницей и кириллицей. Классы мест: P (населённые пункты и их части),
A (страны и административные единицы), T (горы, острова и т.п.), L только RGN* (регионы вроде Коста-Бланки).

Запуск: python3 geobase_build.py <src_dir> <out.sqlite> [districts.json]
"""
import io
import json
import math
import os
import re
import sqlite3
import sys
import time
import unicodedata
import zipfile

BUILD = "gb_0.11"
T0 = time.time()


def log(*a):
    print(f"[{time.time() - T0:7.1f}s]", *a, flush=True)


# ── нормализация названий ─────────────────────────────────────────────────────
_APOS = str.maketrans({"’": "'", "ʼ": "'", "`": "'", "ʹ": "'", "´": "'"})
_DASH = re.compile(r"[\-‐-―]")
_SPACES = re.compile(r"\s+")


def norm(s: str) -> str:
    """Простая нормализация для сравнения городов (districts.json): нижний регистр, ё→е, дефис→пробел."""
    s = s.lower().replace("ё", "е").translate(_APOS)
    s = _DASH.sub(" ", s)
    s = _SPACES.sub(" ", s).strip()
    return s


_LAT2CYR = str.maketrans({"a": "а", "e": "е", "o": "о", "p": "р", "c": "с", "x": "х", "y": "у", "k": "к"})


def keys_for(name: str):
    """Ключи для одного названия — те же варианты, что были в индексе батч-фильтра, чтобы поиск
    по сырому слову запроса работал как раньше: исходная форма в нижнем регистре (с ё и дефисами),
    вариант ё→е, дефис↔пробел, без апострофа, латиница без диакритики. Смешанные латиница+кириллица:
    похожие латинские буквы заменяются кириллицей («Тячeв» с латинской e → «тячев»), иначе имя отбрасывается."""
    base = _SPACES.sub(" ", name.lower().translate(_APOS)).strip()
    base = _DASH.sub("-", base)
    if not base:
        return []
    has_cyr = any("\u0400" <= ch <= "\u052f" for ch in base)
    has_lat = any("a" <= ch <= "z" or 0xC0 <= ord(ch) < 0x250 for ch in base)
    if has_cyr and has_lat:
        base = base.translate(_LAT2CYR)
        if any("a" <= ch <= "z" or 0xC0 <= ord(ch) < 0x250 for ch in base):
            return []
    cands = {base, base.replace("ё", "е")}
    for c in list(cands):
        if "-" in c:
            cands.add(c.replace("-", " "))
        if " " in c:
            cands.add(c.replace(" ", "-"))
    if "'" in base:
        cands |= {c.replace("'", "") for c in list(cands)}
    if any(0x80 <= ord(ch) < 0x250 for ch in base):
        for c in list(cands):
            f = "".join(ch for ch in unicodedata.normalize("NFKD", c) if not unicodedata.combining(ch))
            cands.add(f)
    return sorted(cands)


def script_ok(s: str) -> bool:
    """Только латиница/кириллица (плюс цифры, пробелы, дефисы, апострофы, точки)."""
    has_alpha = False
    for ch in s:
        if ch.isalpha():
            has_alpha = True
            o = ord(ch)
            if o < 0x250:            # базовая и расширенная латиница
                continue
            if 0x0400 <= o <= 0x052F:  # кириллица
                continue
            return False
    return has_alpha and 2 <= len(s) <= 60 and len(s.split()) <= 5


KEEP_L = {"RGN", "RGNE", "RGNH"}
SKIP_LANG = {"link", "wkdt", "post", "iata", "icao", "faac", "tcid", "unlc", "abbr", "fr_1793", "phon", "piny"}
BIG_CITY = {"PPLC", "PPLA", "PPLA2", "PPLA3", "PPLA4", "PPL", "PPLG"}
DISTRICT_CODES = {"PPLX", "ADM3", "ADM4", "ADM5", "ADMD", "ADM3H", "ADM4H", "ADMDH"}
# Районы городов, которые в GeoNames записаны вторым уровнем (районы Киева — ADM2 внутри «Misto Kyiv»):
# ADM2 считается районом, если его центр ближе 15 км к городу от 300 тыс.
CITY_ADM2_KM, CITY_ADM2_POP = 15, 300000
# Родовые слова в конце названия района: «шевченковский район» ищется и как «шевченковский».
_GENERIC_TAIL = ("район", "раён", "мікрорайон", "микрорайон", "округ", "district", "raion", "rayon", "rajon")


def strip_generic(key: str):
    """«шевченковский район» → «шевченковский»; None, если хвоста нет или остаток короче 4 букв."""
    for t in _GENERIC_TAIL:
        for sep in (" ", "-"):
            suf = sep + t
            if key.endswith(suf):
                rest = key[: -len(suf)].strip(" -")
                return rest if len(rest) >= 4 else None
    return None


# ── падежные формы русских названий (gb_0.4, для geo_garbage) ─────────────────────────────────────
# Старая /var/data/geo.sqlite хранила падежные формы названий («москве», «одессы», «киевской области»),
# и geo_garbage узнаёт по ним «в москве», «из одессы». Здесь те же формы строятся pymorphy3 для русских
# названий мест (город от 1000 жителей, регионы ADM1/ADM2, страны) в отдельной таблице name_infl —
# остальные фильтры её не читают. Только формы ё→е: geo_garbage ищет ключи без «ё».
# gb_0.5: и для исторических названий, как в старой базе («в ленинграде», «в чимкенте», «днепропетровске»).
INFL_CASES = ("gent", "datv", "accs", "ablt", "loct", "loc2")
_INFL_RX = re.compile(r"^[а-я]{3,}( [а-я]{2,})?$")


def _infl_noun_parses(morph, word):
    ps = morph.parse(word)
    geo = [p for p in ps if "Geox" in p.tag and p.tag.case == "nomn"]
    if geo:
        return geo[:1]
    known = [p for p in ps if p.tag.POS == "NOUN" and p.tag.case == "nomn" and p.is_known]
    if known:
        return known[:1]
    return [p for p in ps if p.tag.POS == "NOUN" and p.tag.case == "nomn"][:3]  # догадки: до трёх склонений


def _infl_adj(pa, case, fb):
    num = fb.tag.number or "sing"
    gr = {case, num}
    if num == "sing" and fb.tag.gender:
        gr.add(fb.tag.gender)
    fa = pa.inflect(gr | {fb.tag.animacy}) if (case == "accs" and fb.tag.animacy) else None
    return fa or pa.inflect(gr)


def infl_forms(morph, key):
    """Падежные формы названия из одного слова или из двух («белая церковь» → «белой церкви»; «нью йорк» →
    «нью йорке» и «нью-йорке»). Прилагательное согласуется, если его знает словарь; иначе слово не меняется."""
    words = key.split(" ")
    out = set()
    if len(words) == 1:
        for p in _infl_noun_parses(morph, words[0]):
            for c in INFL_CASES:
                f = p.inflect({c})
                if f:
                    out.add(f.word.replace("ё", "е"))
    elif len(words) == 2:
        a, b = words
        pa = next((p for p in morph.parse(a) if p.tag.POS == "ADJF" and p.tag.case == "nomn" and p.is_known), None)
        for pb in _infl_noun_parses(morph, b):
            for c in INFL_CASES:
                fb = pb.inflect({c})
                if not fb:
                    continue
                wa = a
                if pa is not None:
                    fa = _infl_adj(pa, c, fb)
                    if fa:
                        wa = fa.word
                s2 = f"{wa} {fb.word}".replace("ё", "е")
                out.add(s2)
                out.add(s2.replace(" ", "-"))
    out.discard(key)
    out.discard(key.replace(" ", "-"))
    return out


def build_inflections(con):
    try:
        import pymorphy3
    except ImportError:
        log("pymorphy3 не установлен — падежные формы не строятся")
        return 0
    morph = pymorphy3.MorphAnalyzer()
    con.execute("CREATE TABLE name_infl(key TEXT NOT NULL, gid INTEGER NOT NULL)")
    src = con.execute(
        "SELECT DISTINCT n.key, n.gid FROM name n JOIN place p ON p.gid = n.gid "
        "WHERE n.lang IN ('ru', '') AND p.fclass IN ('P', 'A', 'T') "
        "AND (p.pop >= 1000 OR p.fcode IN ('ADM1', 'ADM2') OR p.fcode LIKE 'PCL%')").fetchall()
    cache, rows, n = {}, [], 0
    for key, gid in src:
        if not _INFL_RX.match(key):
            continue
        forms = cache.get(key)
        if forms is None:
            try:
                forms = cache[key] = infl_forms(morph, key)
            except Exception:  # noqa: BLE001
                forms = cache[key] = set()
        for f in forms:
            rows.append((f, gid))
        if len(rows) >= 500_000:
            con.executemany("INSERT INTO name_infl VALUES(?,?)", rows)
            n += len(rows)
            rows.clear()
    con.executemany("INSERT INTO name_infl VALUES(?,?)", rows)
    n += len(rows)
    con.execute("CREATE INDEX name_infl_key ON name_infl(key, gid)")
    con.commit()
    log(f"падежные формы: {n:,} строк, {len(cache):,} названий")
    return n


# ── родовые хвосты названий (gb_0.6) ─────────────────────────────────────────────────────────────
# В GeoNames у многих мест есть названия вида «жума шаары», «жұма қаласы», «киев ош», «абиджан-хот» —
# имя места плюс слово «город» на киргизском, казахском, калмыцком и т.п. Для фильтров это мусор:
# «жума» в запросе «каспи рассрочка жума» L0 принимал за обрезок города «жума шаары». Правило без
# списков слов: название «А Б» убирается, если «А» — тоже название того же места, а слово «Б» стоит
# таким хвостом у 50+ разных мест (значит, оно родовое). «рио де жанейро», «нью йорк» не трогаются:
# «рио», «нью» — не отдельные названия этих мест, а «жанейро» хвостом у других мест не бывает.
GENERIC_TAIL_MIN_PLACES = 50


# gb_0.7: кириллический родовой хвост на языке меньшинства («шаары» — ky, «қаласы» — kk, «хот» — xal)
# убирается у ВСЕХ названий этого языка, а не только там, где без хвоста есть то же название: «жума шаары»
# (город Джума, UZ) по-киргизски есть, а «жума» отдельно — нет, и L0 принимал «жума» (пятница, акция
# «Kaspi Жұма») за обрезок города. Русские, украинские, белорусские и основные названия так не чистятся:
# «шевченковский район» остаётся.
_KEEP_TAIL_LANGS = {"ru", "uk", "be", ""}


def drop_generic_tails(con):
    rows = con.execute("SELECT key, gid, lang FROM name WHERE key LIKE '% %'").fetchall()
    q = "SELECT 1 FROM name WHERE key = ? AND gid = ? LIMIT 1"
    cand, tail_places, tail_lang_places = [], {}, {}
    keep_tail_count = {}  # gb_0.11: сколько русских/украинских/белорусских/основных названий кончается этим словом
    for key, gid, lang in rows:
        first, _, last = key.rpartition(" ")
        if not first or len(last) < 2:
            continue
        if (lang or "") in _KEEP_TAIL_LANGS:
            keep_tail_count[last] = keep_tail_count.get(last, 0) + 1
        if con.execute(q, (first, gid)).fetchone():
            cand.append((key, gid, last, lang or ""))
            tail_places.setdefault(last, set()).add(gid)
            tail_lang_places.setdefault((last, lang or ""), set()).add(gid)
    generic = {t for t, g in tail_places.items() if len(g) >= GENERIC_TAIL_MIN_PLACES}
    # хвосты, родовые и в русском, украинском, белорусском или основных названиях («район», «округ»)
    # majority = {t for (t, lg), g in tail_lang_places.items()                    # до gb_0.11
    #             if lg in _KEEP_TAIL_LANGS and len(g) >= GENERIC_TAIL_MIN_PLACES}
    # gb_0.11: слово хвоста «своё» (русское и т.п.), если им кончаются 50+ названий на этих языках, — без
    # условия «то же место называется и без хвоста»: «ленинский район» у районов Бишкека по-киргизски
    # стоял рядом с «ленинский», и «район» считался хвостом меньшинства.
    majority = {t for t, n in keep_tail_count.items() if n >= GENERIC_TAIL_MIN_PLACES}
    gone = 0
    # gb_0.9 (по повтору t13): «А Б» при «А» убирается только у кириллических названий на языках меньшинств.
    # Латиница остаётся («redwood city» — L0 узнаёт город по полному имени), русские, украинские, белорусские
    # и основные тоже («ленинский район» нужен таблице районов: без него район Бишкека стал чужим).
    # gb_0.10: и только если сам хвост — не русское родовое слово: у районов Бишкека киргизские названия —
    # те же «ленинский район», и их «район» убирать нельзя.
    for key, gid, last, lang in cand:
        if (last in generic and last not in majority and lang not in _KEEP_TAIL_LANGS
                and any("\u0400" <= ch <= "\u052f" for ch in key)):
            cur = con.execute("DELETE FROM name WHERE gid = ? AND key IN (?, ?)", (gid, key, key.replace(" ", "-")))
            gone += cur.rowcount
    # кириллические хвосты на языках меньшинств — у всех названий этого языка
    minority = sorted((t, lg) for (t, lg), g in tail_lang_places.items()
                      if len(g) >= GENERIC_TAIL_MIN_PLACES and lg not in _KEEP_TAIL_LANGS
                      and t not in majority
                      and any("\u0400" <= ch <= "\u052f" for ch in t))
    gone_m = 0
    for t, lg in minority:
        cur = con.execute("DELETE FROM name WHERE lang = ? AND (key LIKE ? OR key LIKE ?)", (lg, "% " + t, "%-" + t))
        gone_m += cur.rowcount
    # gb_0.8: такой хвост встречается и с ошибочной пометкой языка («жума шаары» в GeoNames помечено ru).
    # Хвост от 4 букв, который родовой только в языках меньшинств (в ru/uk/be/основных — нет), убирается
    # у названий на любом языке. Короткие («ош», «сум», «хот») — только в своём языке: «кара-ош» — село.
    for t in sorted({t for t, lg in minority} - majority):
        if len(t) < 4:
            continue
        cur = con.execute("DELETE FROM name WHERE key LIKE ? OR key LIKE ?", ("% " + t, "%-" + t))
        gone_m += cur.rowcount
    con.commit()
    top = sorted(generic, key=lambda t: -len(tail_places[t]))[:40]
    log(f"родовые хвосты: {len(generic)} слов, убрано названий {gone:,}; первые: {top}")
    log(f"кириллические хвосты языков меньшинств: {minority[:40]}, убрано ещё {gone_m:,}")
    return gone + gone_m


def build(src: str, out: str, districts_path: str = None):
    if os.path.exists(out):
        os.remove(out)
    con = sqlite3.connect(out)
    con.execute("PRAGMA journal_mode=OFF")
    con.execute("PRAGMA synchronous=OFF")
    con.execute("PRAGMA temp_store=MEMORY")
    con.execute("PRAGMA cache_size=-400000")
    con.executescript("""
        CREATE TABLE place(gid INTEGER PRIMARY KEY, fclass TEXT, fcode TEXT, cc TEXT, a1 TEXT, a2 TEXT,
                           pop INTEGER, lat REAL, lon REAL, name TEXT, city INTEGER, wd TEXT);
        CREATE TABLE name(key TEXT NOT NULL, gid INTEGER NOT NULL, lang TEXT, flags INTEGER);
        CREATE TABLE district(key TEXT NOT NULL, cc TEXT, city_key TEXT, city_gid INTEGER, src TEXT);
        CREATE TABLE country(cc TEXT PRIMARY KEY, iso3 TEXT, name TEXT, capital TEXT, pop INTEGER,
                             continent TEXT, gid INTEGER);
        CREATE TABLE admin1(code TEXT PRIMARY KEY, name TEXT, ascii TEXT, gid INTEGER);
        CREATE TABLE meta(k TEXT PRIMARY KEY, v TEXT);
    """)

    # ── 1. allCountries: места ─────────────────────────────────────────────────
    kept = bytearray(14_000_000)  # бит «место оставлено» по gid (gid < 14 млн)
    n_rows = n_kept = 0
    places, names = [], []
    with zipfile.ZipFile(os.path.join(src, "allCountries.zip")) as z:
        with z.open("allCountries.txt") as fh:
            for raw in io.TextIOWrapper(fh, encoding="utf-8"):
                n_rows += 1
                f = raw.rstrip("\n").split("\t")
                if len(f) < 15:
                    continue
                fclass, fcode = f[6], f[7]
                if fclass not in ("P", "A", "T") and not (fclass == "L" and fcode in KEEP_L):
                    continue
                gid = int(f[0])
                if gid >= len(kept):
                    kept.extend(bytearray(gid - len(kept) + 1_000_000))
                kept[gid] = 1
                n_kept += 1
                try:
                    pop = int(f[14] or 0)
                except ValueError:
                    pop = 0
                places.append((gid, fclass, fcode, f[8], f[10], f[11], pop,
                               float(f[4] or 0), float(f[5] or 0), f[1]))
                for nm, fl in ((f[1], 16), (f[2], 32)):
                    if fl == 32 and f[2].lower() == f[1].lower():
                        continue
                    if nm and script_ok(nm):
                        for k in keys_for(nm):
                            names.append((k, gid, "", fl))
                if len(places) >= 200_000:
                    con.executemany("INSERT INTO place(gid,fclass,fcode,cc,a1,a2,pop,lat,lon,name) "
                                    "VALUES(?,?,?,?,?,?,?,?,?,?)", places)
                    con.executemany("INSERT INTO name VALUES(?,?,?,?)", names)
                    places.clear(); names.clear()
                if n_rows % 2_000_000 == 0:
                    log(f"allCountries: {n_rows:,} строк, оставлено {n_kept:,}")
    con.executemany("INSERT INTO place(gid,fclass,fcode,cc,a1,a2,pop,lat,lon,name) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?)", places)
    con.executemany("INSERT INTO name VALUES(?,?,?,?)", names)
    places.clear(); names.clear()
    con.commit()
    log(f"allCountries готово: {n_rows:,} строк, мест {n_kept:,}")

    # ── 2. alternateNamesV2: названия по языкам + Wikidata ─────────────────────
    n_alt = n_alt_kept = 0
    wd = []
    with zipfile.ZipFile(os.path.join(src, "alternateNamesV2.zip")) as z:
        with z.open("alternateNamesV2.txt") as fh:
            for raw in io.TextIOWrapper(fh, encoding="utf-8"):
                n_alt += 1
                f = raw.rstrip("\n").split("\t")
                if len(f) < 4:
                    continue
                try:
                    gid = int(f[1])
                except ValueError:
                    continue
                if gid >= len(kept) or not kept[gid]:
                    continue
                lang, nm = f[2], f[3]
                if lang == "wkdt":
                    wd.append((nm, gid))
                    continue
                if lang in SKIP_LANG or not nm or not script_ok(nm):
                    continue
                flags = 0
                if len(f) > 4 and f[4] == "1": flags |= 1
                if len(f) > 5 and f[5] == "1": flags |= 2
                if len(f) > 6 and f[6] == "1": flags |= 4
                if len(f) > 7 and f[7] == "1": flags |= 8
                for k in keys_for(nm):
                    names.append((k, gid, lang, flags))
                    n_alt_kept += 1
                if len(names) >= 500_000:
                    con.executemany("INSERT INTO name VALUES(?,?,?,?)", names)
                    names.clear()
                if n_alt % 4_000_000 == 0:
                    log(f"alternateNames: {n_alt:,} строк, оставлено {n_alt_kept:,}")
    con.executemany("INSERT INTO name VALUES(?,?,?,?)", names)
    names.clear()
    con.executemany("UPDATE place SET wd=? WHERE gid=?", wd)
    con.commit()
    log(f"alternateNames готово: {n_alt:,} строк, названий {n_alt_kept:,}, wikidata {len(wd):,}")

    # ── 3. страны и регионы первого уровня ─────────────────────────────────────
    rows = []
    with open(os.path.join(src, "countryInfo.txt"), encoding="utf-8") as fh:
        for line in fh:
            if line.startswith("#"):
                continue
            f = line.rstrip("\n").split("\t")
            if len(f) > 16:
                try:
                    pop = int(f[7] or 0)
                except ValueError:
                    pop = 0
                rows.append((f[0].lower(), f[1], f[4], f[5], pop, f[8], int(f[16] or 0)))
    con.executemany("INSERT OR REPLACE INTO country VALUES(?,?,?,?,?,?,?)", rows)
    rows = []
    with open(os.path.join(src, "admin1CodesASCII.txt"), encoding="utf-8") as fh:
        for line in fh:
            f = line.rstrip("\n").split("\t")
            if len(f) >= 4:
                rows.append((f[0], f[1], f[2], int(f[3] or 0)))
    con.executemany("INSERT OR REPLACE INTO admin1 VALUES(?,?,?,?)", rows)
    con.commit()
    log(f"страны и admin1 готовы")

    # ── 4. индексы ─────────────────────────────────────────────────────────────
    con.execute("CREATE INDEX name_key ON name(key, gid, lang, flags)")
    con.execute("CREATE INDEX name_gid ON name(gid)")
    con.execute("CREATE INDEX place_cc ON place(cc, fcode)")
    con.commit()
    log("индексы готовы")

    # ── 4б. родовые хвосты названий («жума шаары» при «жума») ──────────────────
    n_tail = drop_generic_tails(con)

    # ── 5. районы → крупный город рядом (до 25 км, город от 50 тыс.) ────────────
    cities = con.execute("SELECT gid, cc, lat, lon, pop FROM place WHERE fclass='P' AND pop>=50000 "
                         "AND fcode IN (%s)" % ",".join("?" * len(BIG_CITY)), sorted(BIG_CITY)).fetchall()
    grid = {}
    for gid, cc, lat, lon, pop in cities:
        grid.setdefault((cc, int(math.floor(lat * 4)), int(math.floor(lon * 4))), []).append((gid, lat, lon, pop))
    upd = []
    q = con.execute("SELECT gid, cc, lat, lon, pop, fcode FROM place WHERE fcode IN (%s)"
                    % ",".join("?" * len(DISTRICT_CODES)), sorted(DISTRICT_CODES))
    for gid, cc, lat, lon, pop, fcode in q:
        gy, gx = int(math.floor(lat * 4)), int(math.floor(lon * 4))
        best = None
        for dy in (-1, 0, 1):
            for dx in (-1, 0, 1):
                for cg, clat, clon, cpop in grid.get((cc, gy + dy, gx + dx), ()):
                    if cg == gid:
                        continue
                    d = _km(lat, lon, clat, clon)
                    if d <= 25 and (best is None or d < best[0]):
                        best = (d, cg)
        if best:
            upd.append((best[1], gid))
    con.executemany("UPDATE place SET city=? WHERE gid=?", upd)
    con.commit()
    log(f"районы с городом: {len(upd):,}")
    upd2 = []
    for gid, cc, lat, lon in con.execute("SELECT gid, cc, lat, lon FROM place WHERE fcode IN ('ADM2','ADM2H')"):
        gy, gx = int(math.floor(lat * 4)), int(math.floor(lon * 4))
        best = None
        for dy in (-1, 0, 1):
            for dx in (-1, 0, 1):
                for cg, clat, clon, cpop in grid.get((cc, gy + dy, gx + dx), ()):
                    if cpop < CITY_ADM2_POP:
                        continue
                    d = _km(lat, lon, clat, clon)
                    if d <= CITY_ADM2_KM and (best is None or d < best[0]):
                        best = (d, cg)
        if best:
            upd2.append((best[1], gid))
    con.executemany("UPDATE place SET city=? WHERE gid=?", upd2)
    con.commit()
    log(f"районы второго уровня в крупных городах: {len(upd2):,}")

    # ── 6. districts.json → district ───────────────────────────────────────────
    n_d = 0
    if districts_path and os.path.exists(districts_path):
        d = json.load(open(districts_path, encoding="utf-8"))
        city_cache = {}
        rows = []
        for nm, v in d.items():
            if not isinstance(v, dict):
                continue
            cc = (v.get("country") or "").lower()
            city = v.get("city") or ""
            ck = norm(city) if city else ""
            if (ck, cc) not in city_cache:
                g = None
                if ck and cc and cc != "unknown":
                    r = con.execute("SELECT p.gid FROM name n JOIN place p ON p.gid=n.gid "
                                    "WHERE n.key=? AND p.cc=? AND p.fclass IN ('P','A') "
                                    "ORDER BY p.pop DESC LIMIT 1", (ck, cc.upper())).fetchone()
                    g = r[0] if r else None
                city_cache[(ck, cc)] = g
            ks = keys_for(nm)
            ks += [x for x in (strip_generic(k) for k in ks) if x]
            for k in dict.fromkeys(ks):
                rows.append((k, cc, ck, city_cache[(ck, cc)], "districts.json"))
                n_d += 1
        con.executemany("INSERT INTO district VALUES(?,?,?,?,?)", rows)
    log(f"districts.json: {n_d:,} ключей")

    # ── 6б. районы из GeoNames (места с привязкой к городу) → district ─────────
    n_g = 0
    rows = []
    q = con.execute("""SELECT n.key, p.cc, c.name, p.city FROM place p
                       JOIN name n ON n.gid = p.gid JOIN place c ON c.gid = p.city
                       WHERE p.city IS NOT NULL""")
    for key, cc, cname, cgid in q:
        cc = (cc or "").lower()
        ck = norm(cname or "")
        for k in (key, strip_generic(key)):
            if k:
                rows.append((k, cc, ck, cgid, "geonames"))
                n_g += 1
        if len(rows) >= 200_000:
            con.executemany("INSERT INTO district VALUES(?,?,?,?,?)", rows)
            rows.clear()
    con.executemany("INSERT INTO district VALUES(?,?,?,?,?)", rows)
    con.execute("CREATE INDEX district_key ON district(key, cc)")
    con.commit()
    log(f"районы из GeoNames: {n_g:,} ключей")

    # ── 6в. вид geo — тот же формат, что у /var/data/geo.sqlite (для geo_garbage) ─
    con.executescript("""
        CREATE VIEW geo AS
        SELECT n.key AS name, p.cc AS country, p.pop AS pop, p.a1 AS admin1,
               CASE WHEN p.fclass = 'A' AND p.fcode LIKE 'PCL%' THEN 'C' ELSE p.fclass END AS fclass
        FROM name n JOIN place p ON p.gid = n.gid
        WHERE p.fclass IN ('P', 'A', 'T');
    """)
    con.commit()
    log("вид geo готов")

    # ── 6г. падежные формы русских названий (для geo_garbage) ──────────────────
    n_infl = build_inflections(con)

    # ── 7. meta ────────────────────────────────────────────────────────────────
    meta = {
        "build": BUILD,
        "built_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "src_allCountries_bytes": str(os.path.getsize(os.path.join(src, "allCountries.zip"))),
        "src_alternateNames_bytes": str(os.path.getsize(os.path.join(src, "alternateNamesV2.zip"))),
        "places": str(n_kept), "name_rows_alt": str(n_alt_kept), "districts_json_keys": str(n_d),
        "districts_geonames_keys": str(n_g), "name_infl_rows": str(n_infl), "generic_tail_names_dropped": str(n_tail),
    }
    for k, v in meta.items():
        con.execute("INSERT OR REPLACE INTO meta VALUES(?,?)", (k, v))
    con.commit()
    con.execute("ANALYZE")
    con.close()
    log("готово:", json.dumps(meta, ensure_ascii=False))


def _km(lat1, lon1, lat2, lon2):
    la1, lo1, la2, lo2 = map(math.radians, (lat1, lon1, lat2, lon2))
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 6371 * 2 * math.asin(math.sqrt(min(1.0, h)))


if __name__ == "__main__":
    build(sys.argv[1], sys.argv[2], sys.argv[3] if len(sys.argv) > 3 else None)

GBPY_EOF
cat > "$SRC/run.sh" <<'RUN_EOF'
#!/usr/bin/env bash
set -uo pipefail
SRC=/var/data/geobase_src
cd "$SRC"
echo "== $(date -u +%FT%TZ) старт сборки"
for f in allCountries.zip alternateNamesV2.zip countryInfo.txt admin1CodesASCII.txt; do
  if [ -s "$f" ] && [ -n "$(find "$f" -mmin -1440)" ]; then echo "есть свежий $f ($(stat -c %s "$f") байт)"; continue; fi
  echo "качаю $f"
  curl -fsSL --retry 3 --retry-delay 10 -o "$f.part" "https://download.geonames.org/export/dump/$f" && mv "$f.part" "$f" || { echo "ОШИБКА скачивания $f"; exit 1; }
  echo "  $(stat -c %s "$f") байт"
done
cp /opt/fgs/app/districts.json "$SRC/districts.json"
/opt/fgs/venv/bin/python "$SRC/geobase_build.py" "$SRC" /var/data/geobase.sqlite.tmp "$SRC/districts.json" || { echo "ОШИБКА сборки"; exit 1; }
mv -f /var/data/geobase.sqlite.tmp /var/data/geobase.sqlite
chown fgs:fgs /var/data/geobase.sqlite
ls -la /var/data/geobase.sqlite
echo "== $(date -u +%FT%TZ) сборка готова"
RUN_EOF
chmod 755 "$SRC/run.sh"
rm -f /var/data/geobase_build.log
systemd-run --unit=geobase-build --collect -p Nice=15 -p IOSchedulingClass=idle -p MemoryMax=3G \
  -p StandardOutput=append:/var/data/geobase_build.log -p StandardError=append:/var/data/geobase_build.log \
  /bin/bash "$SRC/run.sh"
sleep 3
systemctl status geobase-build --no-pager | head -8
echo "== место"; df -h /var/data | tail -1
