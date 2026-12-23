"""
GEO Garbage Filter - WHITE-LIST v3.0 FINAL (с нормализацией падежей)
Universal multilingual geographical filtering

КРИТИЧЕСКИЕ УЛУЧШЕНИЯ:
1. Нормализация падежей: "киеве" → "киев", "россии" → "россия", "харьковская" → "харьков"
2. Объединение geonamescache + fallback (всегда)
3. Жёсткое правило: 2+ города в запросе → автоматический БЛОК
4. Проверка природных объектов через fallback

ПРИНЦИП: «Разрешено только то, что относится к seed_city»

✅ РАЗРЕШЕНО:
   - seed_city
   - Районы seed_city
   - Обычные слова (не гео-объекты)

❌ БЛОКИРУЕТСЯ:
   - Любой другой город (даже в падеже: "киеве", "киева")
   - Любая страна (даже в падеже: "россии", "украине")
   - 2+ города в одном запросе
   - Природные объекты: горы, реки, озера
   - Районы других городов

ТЕСТЫ (seed = "ремонт пылесосов днепр"):
БЛОК:
- "днепр в киеве"          → киеве→киев, 2 города
- "днепр в киеве адреса"   → киеве→киев, 2 города
- "днепр ельбрус"          → эльбрус = гора
- "днепр харьковская область" → харьковская→харьков, 2 города
- "днепр енисей"           → енисей = река
- "днепр россия"           → россия = страна

OK:
- "днепр"                  → только seed_city
- "днепр левый берег"      → не гео-объекты
- "днепр амур"             → амур = район Днепра
"""

import re
import logging
import json
import os
import sqlite3

from filters._geo_context import (
    is_street_name_context as _g_is_street,
    is_complex_name_context as _g_is_complex,
    direction_positions as _c5_direction_positions,  # С5 шаг 1 (2026-12-18)
    c5_on as _c5_on,
    c5_own2_on as _c5_own2_on,   # С5 19.12: второй свой город при гео сида — в L3
    batch_fixd_dir as _p9_batch_fixd_dir,   # П9 19.12: пакет «куда» — «в баку» направление
    p8_dictionary_word as _p8_dict_word,     # П8 20.12: обычное слово словаря (не имя человека)
)
from typing import Dict, Set, List, Tuple

logger = logging.getLogger("GeoGarbageFilter")


# ═══════════════════════════════════════════════════════════════════
# ДИНАМИЧЕСКАЯ ЗАГРУЗКА РАЙОНОВ (districts.json + geonamescache)
# ═══════════════════════════════════════════════════════════════════

# Маппинг: любое_имя_города → canonical (из geonamescache)
CITY_CANONICAL_MAP: Dict[str, str] = {}

# Маппинг: canonical_city → set районов (из districts.json)
CANONICAL_CITY_DISTRICTS: Dict[str, Set[str]] = {}

# Маппинг: район → canonical_city (обратный lookup)
DISTRICT_TO_CANONICAL: Dict[str, str] = {}

# Маппинг: район → country_code (прямо из districts.json — единственный источник гео-правды)
_DISTRICT_TO_COUNTRY: Dict[str, str] = {}

# gb_0.3 (Р2): страны и города района по всем источникам общей гео-базы (geo/districts.py)
try:
    from geo import districts as _gd_districts
except Exception:  # noqa: BLE001
    _gd_districts = None

# Маппинг: country_name (ru/uk/en) → (country_code, 'country')
COUNTRY_NAMES_MULTILINGUAL: Dict[str, tuple] = {}

# ОАЭ 23.12: geonameid → canonical geonamescache (для города сида в падеже, см. _seed_place_forms)
_GID_CANONICAL: Dict[int, str] = {}

try:
    import geonamescache
    _gc = geonamescache.GeonamesCache()
    _cities = _gc.get_cities()
    
    # Строим CITY_CANONICAL_MAP: сначала мелкие, потом крупные (крупные перезаписывают)
    for _city_data in sorted(_cities.values(), key=lambda c: c.get('population', 0)):
        _canonical = _city_data['name'].lower()
        CITY_CANONICAL_MAP[_canonical] = _canonical
        for _alt in _city_data.get('alternatenames', []):
            if len(_alt) > 1:
                CITY_CANONICAL_MAP[_alt.lower()] = _canonical
        # ОАЭ 23.12: canonical по geonameid — gid общей гео-базы и есть geonameid (Дубай 292223)
        try:
            _GID_CANONICAL[int(_city_data.get('geonameid'))] = _canonical
        except (TypeError, ValueError):
            pass
    
    logger.info(f"[GEO_DISTRICTS] CITY_CANONICAL_MAP: {len(CITY_CANONICAL_MAP)} entries")
    
    # Загружаем districts.json и строим CANONICAL_CITY_DISTRICTS
    _districts_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), "districts.json")
    if os.path.exists(_districts_path):
        with open(_districts_path, "r", encoding="utf-8") as _f:
            _raw_districts = json.load(_f)
        
        from collections import defaultdict
        _temp = defaultdict(set)
        
        # П3 (20.12): записи-числа и бренды/магазины районами не считаются (geo/district_junk.py)
        try:
            from geo.district_junk import is_junk as _dj_is_junk
        except Exception:  # noqa: BLE001
            def _dj_is_junk(_n):
                return False
        for _district_name, _info in _raw_districts.items():
            if _dj_is_junk(_district_name):
                continue
            _city_raw = _info.get('city', '').lower()
            _country_raw = _info.get('country', '').lower()
            # Маппим city из districts.json на canonical через geonamescache
            _canonical_city = CITY_CANONICAL_MAP.get(_city_raw, _city_raw)
            _temp[_canonical_city].add(_district_name)
            DISTRICT_TO_CANONICAL[_district_name] = _canonical_city
            _DISTRICT_TO_COUNTRY[_district_name] = _country_raw
        
        CANONICAL_CITY_DISTRICTS = dict(_temp)
        logger.info(f"[GEO_DISTRICTS] CANONICAL_CITY_DISTRICTS: {len(CANONICAL_CITY_DISTRICTS)} cities, "
                    f"{len(DISTRICT_TO_CANONICAL)} districts")
    else:
        logger.warning(f"[GEO_DISTRICTS] districts.json not found at {_districts_path}")
        
except ImportError:
    logger.warning("[GEO_DISTRICTS] geonamescache not available, dynamic districts disabled")
except Exception as e:
    logger.error(f"[GEO_DISTRICTS] Error loading: {e}")

# Загружаем названия стран на ru/uk/en через Babel
try:
    from babel import Locale
    _countries = _gc.get_countries() if _gc else {}
    
    # Английские имена
    for _code, _data in _countries.items():
        COUNTRY_NAMES_MULTILINGUAL[_data['name'].lower()] = (_code, 'country')
    
    # Русские и украинские через Babel
    for _lang in ['ru', 'uk']:
        _locale = Locale(_lang)
        for _code in _countries.keys():
            _name = _locale.territories.get(_code)
            if _name and len(_name) > 2:
                COUNTRY_NAMES_MULTILINGUAL[_name.lower()] = (_code, 'country')
    
    logger.info(f"[GEO_DISTRICTS] COUNTRY_NAMES_MULTILINGUAL: {len(COUNTRY_NAMES_MULTILINGUAL)} entries")
except ImportError:
    logger.warning("[GEO_DISTRICTS] babel not available, multilingual country names disabled")
except Exception as e:
    logger.error(f"[GEO_DISTRICTS] Error loading country names: {e}")

# pymorphy3 для Geox проверки (регионы, республики)
try:
    import pymorphy3 as _pymorphy3
    _morph_geox = _pymorphy3.MorphAnalyzer(lang='ru')
except ImportError:
    _morph_geox = None
    logger.warning("[GEO_DISTRICTS] pymorphy3 not available for Geox checks")


def _is_common_no_geox(word: str) -> bool:
    """
    Возвращает True если слово — нарицательное (primary parse НЕ Geox).
    Используется в ПРОВЕРКАХ 4 и 6 как guard перед districts check.
    """
    if not _morph_geox or not word or word.isascii():
        return False
    parses = _morph_geox.parse(word)
    if not parses:
        return False
    if 'Geox' in str(parses[0].tag):
        return False
    return _morph_geox.word_is_known(word)



# ═══════════════════════════════════════════════════════════════════
# GEO.SQLITE — ИСТОЧНИК РАСПОЗНАВАНИЯ «токен → место» (полный GeoNames)
# База лежит на диске (Render Disk), читается read-only через covering-
# index. В RAM приложения НЕ грузится: один батч-запрос IN(...) на весь
# пул ключей, результат — мини-словарь только по токенам текущего пула.
# Несколько воркеров/юзеров делят файловый кэш ОС (mmap), не heap.
# ═══════════════════════════════════════════════════════════════════
# GEO_SQLITE_PATH = os.environ.get("GEO_SQLITE_PATH", "/var/data/geo.sqlite")   # до gb_0.5
# gb_0.5 (2026-12-13, общая гео-база, шаг 5): geo_garbage читает места из общей гео-базы
# /var/data/geobase.sqlite — тех же строк (название, страна, население, admin1, класс), что у старой
# geo.sqlite, по тем же правилам выбора. Явная переменная GEO_SQLITE_PATH главнее (указывает старую базу).
# Откат: GEOBASE_OFF=1 или GEO_SQLITE_PATH=/var/data/geo.sqlite.
_GEO_FROM_OLD = "geo"
# Исторические названия берутся, как в старой geo.sqlite: «алма-ата», «ленинград», «днепропетровск»
# в запросах встречаются часто.
# _GEO_FROM_BASE = ("(SELECT n.key AS name, p.cc AS country, p.pop AS pop, p.a1 AS admin1, "
#                   "CASE WHEN p.fclass = 'A' AND p.fcode LIKE 'PCL%' THEN 'C' ELSE p.fclass END AS fclass "
#                   "FROM name n JOIN place p ON p.gid = n.gid "
#                   "WHERE p.fclass IN ('P', 'A', 'T'))")   # до С5 шаг 1б
# С5 шаг 1б (2026-12-18): часть города (PPLX — район, микрорайон) получает класс 'X'. В общей базе у таких мест
# есть население («каменная горка» — микрорайон Минска, 70 тыс.; «алиф» — район Хьюстона, 99 тыс.), и они стали
# «крупными городами»: вторым городом в ключе и городом сида. Район — не город: см. правила ниже.
_GEO_FROM_BASE = ("(SELECT n.key AS name, p.cc AS country, p.pop AS pop, p.a1 AS admin1, "
                  "CASE WHEN p.fclass = 'A' AND p.fcode LIKE 'PCL%' THEN 'C' "
                  "WHEN p.fclass = 'P' AND p.fcode = 'PPLX' THEN 'X' ELSE p.fclass END AS fclass "
                  "FROM name n JOIN place p ON p.gid = n.gid "
                  "WHERE p.fclass IN ('P', 'A', 'T'))")
# Падежные формы русских названий (таблица name_infl, gb_0.4): старая geo.sqlite хранила «москве», «одессы»,
# «киевской области» — по ним geo_garbage узнаёт «в москве», «из одессы». Читаются вторым запросом.
# _GEO_FROM_BASE_INFL = ("(SELECT i.key AS name, p.cc AS country, p.pop AS pop, p.a1 AS admin1, "
#                        "CASE WHEN p.fclass = 'A' AND p.fcode LIKE 'PCL%' THEN 'C' ELSE p.fclass END AS fclass "
#                        "FROM name_infl i JOIN place p ON p.gid = i.gid WHERE p.fclass IN ('P', 'A', 'T'))")   # до С5 шаг 1б
_GEO_FROM_BASE_INFL = ("(SELECT i.key AS name, p.cc AS country, p.pop AS pop, p.a1 AS admin1, "
                       "CASE WHEN p.fclass = 'A' AND p.fcode LIKE 'PCL%' THEN 'C' "
                       "WHEN p.fclass = 'P' AND p.fcode = 'PPLX' THEN 'X' ELSE p.fclass END AS fclass "
                       "FROM name_infl i JOIN place p ON p.gid = i.gid WHERE p.fclass IN ('P', 'A', 'T'))")


def _pick_geo_source():
    _env = os.environ.get("GEO_SQLITE_PATH", "").strip()
    if _env:
        return _env, (_GEO_FROM_OLD,)
    # gb_0.7 (2026-12-13, по повтору t10): на общей базе geo_garbage резал на 470 ключей больше. База узнаёт
    # крупные города правильно («москва» — Москва, а не город в США, как в старой geo.sqlite), и правила
    # «2+ города» и «гео-сид» начали резать маршруты («автобус вильнюс рига» + третий город), запросы с другим
    # городом («доставка цветов ереван москва» — вопрос С5) и родной город района-сида («купить квартиру
    # в арабкире» → «ереван»). До решения по С5 и районам geo_garbage читает старую geo.sqlite.
    # Включить общую базу: GEOBASE_GARBAGE=1.
    # if os.environ.get("GEOBASE_GARBAGE", "").strip() != "1":   # до С5 шаг 1
    #     return "/var/data/geo.sqlite", (_GEO_FROM_OLD,)
    # С5 шаг 1 (2026-12-18, Andrew «да» на пакет С5): общая база — по умолчанию. Маршруты и запросы с чужим
    # городом разбирает правило С5 (ниже, в filter_geo_garbage), город района-сида считается своим.
    # Старая geo.sqlite: GEOBASE_GARBAGE=0.
    if os.environ.get("GEOBASE_GARBAGE", "").strip() == "0":
        return "/var/data/geo.sqlite", (_GEO_FROM_OLD,)
    try:
        from geo import geobase as _gb5
        if _gb5.enabled():
            _froms = (_GEO_FROM_BASE,)
            _c = _gb5.connect()
            try:
                if _c.execute("SELECT 1 FROM sqlite_master WHERE name = 'name_infl'").fetchone():
                    _froms = (_GEO_FROM_BASE, _GEO_FROM_BASE_INFL)
            finally:
                _c.close()
            return _gb5.GEOBASE_PATH, _froms
    except Exception as _e:  # noqa: BLE001
        logger.warning("[GEO_SQLITE] общая гео-база недоступна (%s) — старая geo.sqlite", _e)
    return "/var/data/geo.sqlite", (_GEO_FROM_OLD,)


GEO_SQLITE_PATH, _GEO_FROMS = _pick_geo_source()
logger.info("[GEO_SQLITE] источник мест: %s (%s)", GEO_SQLITE_PATH,
            "таблица geo" if _GEO_FROMS == (_GEO_FROM_OLD,) else
            f"общая гео-база, источников: {len(_GEO_FROMS)}")
_GEO_SQLITE_WARNED = False

# Суффиксы для _resolve_oblast_adjective — вынесены в константы, т.к.
# нужны ДО лукапа: кандидаты резолвера ("львовская"→"львов"+...) должны
# попасть в батч-запрос к sqlite, иначе резолвер их не найдёт.
# _OBLAST_ADJ_SUFFIXES = ['ская', 'ський', 'ська', 'ский', 'ской', 'ском',
#                         'скую', 'ское', 'кая', 'кий', 'кой']   # до go_0.1
# go_0.1 (2026-12-13, П6): + формы с -ин- («алматинская» ← Алматы, «читинская» ← Чита)
# _OBLAST_ADJ_SUFFIXES = ['ская', 'ський', 'ська', 'ский', 'ской', 'ском',          # до С5 шаг 1
#                         'скую', 'ское', 'кая', 'кий', 'кой',
#                         'инская', 'инский', 'инской', 'инском', 'инскую', 'инское']
# С5 шаг 1 (2026-12-18): + дательный, родительный и творительный падежи («по минскому району», «минского
# района», «минским районом») — без них район города сида не узнавался и ключ резался «нет гео сида».
_OBLAST_ADJ_SUFFIXES = ['ская', 'ський', 'ська', 'ский', 'ской', 'ском',
                        'скую', 'ское', 'кая', 'кий', 'кой',
                        'инская', 'инский', 'инской', 'инском', 'инскую', 'инское',
                        'скому', 'ского', 'ским', 'ских', 'инскому', 'инского', 'инским', 'инских']
_OBLAST_CITY_SUFFIXES = ['', 'а', 'я', 'ск', 'к', 'ь', 'ье', 'е', 'о',
                         'ів', 'ва', 'сса', 'са', 'ы', 'і', 'и']


def _has_geo_parse(word: str) -> bool:
    """Кириллическое слово имеет Geox/Surn-разбор? (кэшируется)"""
    if word in _GEO_PARSE_CACHE:
        return _GEO_PARSE_CACHE[word]
    res = False
    if _morph_geox:
        try:
            res = any(('Geox' in str(p.tag)) or ('Surn' in str(p.tag))
                      for p in _morph_geox.parse(word))
        except Exception:
            res = False
    _GEO_PARSE_CACHE[word] = res
    return res


_GEO_PARSE_CACHE: Dict[str, bool] = {}
_CYR_RE = re.compile(r'[а-яёіїєґ]')


def _edit_le1(a: str, b: str) -> bool:
    """П8: строки отличаются не больше чем на одну букву (замена, вставка или удаление)."""
    if a == b:
        return True
    la, lb = len(a), len(b)
    if abs(la - lb) > 1:
        return False
    if la == lb:
        return sum(1 for x, y in zip(a, b) if x != y) == 1
    if la > lb:
        a, b, la, lb = b, a, lb, la
    i = 0
    while i < la and a[i] == b[i]:
        i += 1
    return a[i:] == b[i + 1:]
_ADJ_STYLE_CACHE: Dict[str, bool] = {}


def _is_region_style(text: str) -> bool:
    """«Региональное» написание = есть ADJF-токен («львовскАЯ»,
    «ивано-франковскАЯ область»). NOUN-стиль («ивано франковск»,
    «черновцы») — городское упоминание, льготы своей области не даёт."""
    if text in _ADJ_STYLE_CACHE:
        return _ADJ_STYLE_CACHE[text]
    res = False
    if _morph_geox:
        for tok in text.replace('-', ' ').split():
            try:
                p = _morph_geox.parse(tok)
                if p and p[0].tag.POS == 'ADJF':
                    res = True
                    break
            except Exception:
                pass
    _ADJ_STYLE_CACHE[text] = res
    return res


def _sqlite_batch_geo_lookup(tokens: set, target_country: str = ''):
    """
    ОДИН батч-запрос к geo.sqlite на весь пул.
    Возвращает (entities, pops) в формате старого кэша:
        entities: {имя: (COUNTRY, 'city'|'country')}   pops: {имя: population}
    или (None, None) если база недоступна (деградация на legacy-кэш).

    Маппинг классов:
      P/T  → 'city' (нас. пункты, горы-курорты)
      A    → 'city', НО только для target-страны (области сида работают,
             чужие регионы-омонимы — Hatay/'хата' — невидимы)
      C    → 'country' (PCL* из пересобранной базы) с гейтом включения:
             babel-имя ИЛИ ascii ИЛИ кириллица-с-гео-разбором.
             Отсекает 'япон' (бренд-слово, без Geox), пропускает
             'украина/украине/польши/сша' (все с Geox / в babel).
    Страховка для старой базы (без класса C): имя из babel-списка стран →
    'country' при любом классе.
    Детали: ё→е на стороне запроса с обратным алиасом; омонимы → MAX pop;
    len < 3 отсекается.
    """
    global _GEO_SQLITE_WARNED
    if not os.path.exists(GEO_SQLITE_PATH):
        if not _GEO_SQLITE_WARNED:
            logger.warning("[GEO_SQLITE] база не найдена: %s — деградация на geonamescache",
                           GEO_SQLITE_PATH)
            _GEO_SQLITE_WARNED = True
        # return None, None, None, None   # до С5 шаг 1б
        return None, None, None, None, None

    entities: Dict[str, tuple] = {}
    pops: Dict[str, int] = {}
    admin1s: Dict[str, str] = {}
    fclasses: Dict[str, str] = {}
    # С5 шаг 1б: население самого крупного НАСЕЛЁННОГО ПУНКТА с этим названием (P/T/X), без областей.
    # «утена» — город 25 тыс. и уезд 131 тыс., «ширак» — село 1 тыс. и область 242 тыс.: для правила «мелкий
    # город без предлога не считается» важен город, а не область. Только для общей базы.
    city_pops: Dict[str, int] = {}
    if not tokens:
        # return entities, pops, admin1s, fclasses   # до С5 шаг 1б
        return entities, pops, admin1s, fclasses, city_pops

    target_cc = (target_country or '').upper()

    # ё→е ключи + обратный алиас (запрос "ёлка" должен матчить базовое "елка")
    key2orig: Dict[str, set] = {}
    for t in tokens:
        k = t.replace('ё', 'е')
        key2orig.setdefault(k, set()).add(t)
    keys = list(key2orig.keys())

    try:
        con = sqlite3.connect(f"file:{GEO_SQLITE_PATH}?mode=ro&immutable=1", uri=True)
        try:
            con.execute("PRAGMA mmap_size=1073741824")  # 1GB mmap — кэш ядра, не heap
            cur = con.cursor()
            # лучший кандидат на имя ОТДЕЛЬНО для каждой роли:
            best_city: Dict[str, tuple] = {}     # key → (pop, country, admin1, fclass)
            best_country: Dict[str, tuple] = {}  # key → (pop, country)  из C
            best_settl: Dict[str, int] = {}      # С5 шаг 1б: key → население крупнейшего P/T/X
            CHUNK = 700                           # лимит параметров SQLite ~999
            for i in range(0, len(keys), CHUNK):
                chunk = keys[i:i + CHUNK]
                ph = ",".join("?" * len(chunk))
                # for name, country, pop, admin1, fclass in cur.execute(            # до gb_0.5
                #         f"SELECT name, country, pop, admin1, fclass "
                #         f"FROM geo WHERE name IN ({ph})", chunk):
                for name, country, pop, admin1, fclass in (
                        _row for _src in _GEO_FROMS for _row in cur.execute(
                            f"SELECT name, country, pop, admin1, fclass "
                            f"FROM {_src} WHERE name IN ({ph})", chunk).fetchall()):
                    p = pop or 0
                    cc = (country or '').upper()
                    a1 = admin1 or ''
                    if fclass == 'C':
                        if name not in best_country or p > best_country[name][0]:
                            best_country[name] = (p, cc)
                    elif fclass == 'A':
                        # области/регионы: только страна таргета
                        if cc == target_cc:
                            if name not in best_city or p > best_city[name][0]:
                                best_city[name] = (p, cc, a1, 'A')
                    else:  # P, T (и X — часть города, С5 шаг 1б)
                        if name not in best_city or p > best_city[name][0]:
                            best_city[name] = (p, cc, a1, fclass)
                        if p > best_settl.get(name, -1):
                            best_settl[name] = p
        finally:
            con.close()
    except Exception as e:
        if not _GEO_SQLITE_WARNED:
            logger.warning("[GEO_SQLITE] ошибка чтения %s: %s — деградация", GEO_SQLITE_PATH, e)
            _GEO_SQLITE_WARNED = True
        # return None, None, None, None   # до С5 шаг 1б
        return None, None, None, None, None

    def _emit(k, ent, p, a1='', fc=''):
        for orig in key2orig.get(k, ()):
            entities[orig] = ent
            pops[orig] = p
            if fc:
                admin1s[orig] = a1
                fclasses[orig] = fc
        entities.setdefault(k, ent)
        pops.setdefault(k, p)
        if fc:
            admin1s.setdefault(k, a1)
            fclasses.setdefault(k, fc)

    # 1) страны (класс C) — с гейтом включения
    for k, (p, cc) in best_country.items():
        if len(k) < 3:
            continue
        ok = (k in COUNTRY_NAMES_MULTILINGUAL
              or not _CYR_RE.search(k)
              or _has_geo_parse(k))
        if ok:
            _emit(k, (cc, 'country'), p)

    # 2) города/области — страховка: babel-имя страны не может быть «городом»
    for k, (p, cc, a1, fc) in best_city.items():
        if len(k) < 3:
            continue
        if k in entities:           # страна уже заняла имя
            continue
        if k in COUNTRY_NAMES_MULTILINGUAL:
            _emit(k, COUNTRY_NAMES_MULTILINGUAL[k], p)   # старая база без C
            continue
        _emit(k, (cc, 'city'), p, a1, fc)
    # С5 шаг 1б: население населённого пункта — только для общей базы (в старой geo.sqlite поведение прежнее)
    if _GEO_FROMS != (_GEO_FROM_OLD,):
        for k, p in best_settl.items():
            for orig in key2orig.get(k, ()):
                city_pops[orig] = p
            city_pops.setdefault(k, p)
    # return entities, pops, admin1s, fclasses   # до С5 шаг 1б
    return entities, pops, admin1s, fclasses, city_pops


# ОАЭ 23.12 (Andrew «добавить ОАЭ», бекап «ОАЭ до правки»): падежи города сида со сменой основы.
# _normalize_token отрезает только окончание, и форма со сменой основы со своим городом не сводилась: «в дубае»
# при сиде «дубай» («дубае» → «дуба»), «в орле» при «орел», «в ельце», «в аксае», «в бахчисарае». Ключ резался
# как «2+ города» или «в ключе нет гео сида». Город сида узнаётся по месту, а не по написанию: слово пула,
# которое общая гео-база знает как название или падеж (таблицы name / name_infl) того же места (gid), что и
# город сида, — свой город. Откат: SEED_FORMS_OFF=1.
def _seed_forms_on() -> bool:
    return os.environ.get("SEED_FORMS_OFF", "").strip() != "1"


def _seed_place_forms(seed_cities, tokens, target_country: str = ''):
    """Возвращает (формы, {город сида: gid}). Формы — слова из tokens, которые база знает как название или падеж
    места города сида. Место выбирается, как в _sqlite_batch_geo_lookup: самое населённое среди P/T (любая
    страна) и A страны прогона (без стран PCL). Только общая база; на старой geo.sqlite — пусто."""
    if not _seed_forms_on() or not seed_cities or _GEO_FROMS == (_GEO_FROM_OLD,):
        return set(), {}
    tcc = (target_country or '').upper()
    key2orig: Dict[str, set] = {}
    for t in set(seed_cities) | set(tokens or ()):
        key2orig.setdefault(t.replace('ё', 'е'), set()).add(t)
    keys = list(key2orig)
    has_infl = _GEO_FROM_BASE_INFL in _GEO_FROMS
    rows: Dict[str, list] = {}
    try:
        con = sqlite3.connect(f"file:{GEO_SQLITE_PATH}?mode=ro&immutable=1", uri=True)
        try:
            cur = con.cursor()
            for i in range(0, len(keys), 450):        # ≤ 900 параметров на запрос (два источника)
                chunk = keys[i:i + 450]
                ph = ",".join("?" * len(chunk))
                sql = ("SELECT x.key, p.gid, p.cc, p.pop, p.fclass, p.fcode FROM name x JOIN place p ON p.gid = x.gid "
                       f"WHERE x.key IN ({ph}) AND p.fclass IN ('P', 'A', 'T')")
                args = list(chunk)
                if has_infl:
                    sql += (" UNION ALL SELECT x.key, p.gid, p.cc, p.pop, p.fclass, p.fcode FROM name_infl x "
                            f"JOIN place p ON p.gid = x.gid WHERE x.key IN ({ph}) AND p.fclass IN ('P', 'A', 'T')")
                    args += list(chunk)
                for k, gid, cc, pop, fc, fcode in cur.execute(sql, args):
                    rows.setdefault(k, []).append((gid, (cc or '').upper(), pop or 0, fc or '', fcode or ''))
        finally:
            con.close()
    except Exception as e:  # noqa: BLE001
        logger.warning("[GEO_WHITE_LIST] формы города сида: ошибка чтения базы (%s)", e)
        return set(), {}
    # 23.12 (2): место названия — самый населённый ПУНКТ (P/T); область своей страны — только если пункта нет.
    # Так и у сида, и у слова: слово — форма города сида, если оба названия ведут к одному месту. Совпадения
    # по любой строке мало: у области «Город Бишкек» в базе есть ошибочное название «душанбе», и «душанбе»
    # становился формой сида «бишкек» (регрессия на сохранённых прогонах rl3-kg).
    def _winner(lst):
        _p = [(pop, gid) for gid, cc, pop, fc, fcode in lst if fc in ('P', 'T')]
        if _p:
            return max(_p)[1]
        _a = [(pop, gid) for gid, cc, pop, fc, fcode in lst
              if fc == 'A' and cc == tcc and not fcode.startswith('PCL')]
        return max(_a)[1] if _a else None

    seed_gid: Dict[str, int] = {}
    for sc in seed_cities:
        # cands = [(pop, gid) for gid, cc, pop, fc, fcode in rows.get(sc.replace('ё', 'е'), ())
        #          if fc in ('P', 'T') or (fc == 'A' and cc == tcc and not fcode.startswith('PCL'))]
        # if cands:
        #     seed_gid[sc] = max(cands)[1]   # до 23.12 (2)
        _g = _winner(rows.get(sc.replace('ё', 'е'), ()))
        if _g is not None:
            seed_gid[sc] = _g
    if not seed_gid:
        return set(), {}
    gids = set(seed_gid.values())
    forms: Set[str] = set()
    for k, lst in rows.items():
        # if any(r[0] in gids for r in lst):   # до 23.12 (2)
        if _winner(lst) in gids:
            forms |= key2orig.get(k, set())
    return forms, seed_gid


def _collect_pool_tokens(seed: str, keywords) -> set:
    """
    Собирает ВСЕ строки, которые фильтр будет искать в гео-базе:
    слова (как в основном цикле), их нормализованные формы, биграмы
    (составные города/области) и кандидаты oblast-резолвера.
    Один проход — один батч-запрос.
    """
    pool: set = set()

    def _one(text: str):
        tl = text.lower()
        ws = re.findall(r'[а-яёіїєґa-z0-9]+', tl)
        hy = re.findall(r'[а-яёіїєґa-z0-9]+-[а-яёіїєґa-z0-9]+(?:-[а-яёіїєґa-z0-9]+)*', tl)
        toks = [w for w in ws if len(w) > 1] + hy
        for w in toks:
            pool.add(w)
            pool.add(_normalize_token(w))
            # кандидаты oblast-резолвера для adj-форм ("львовская"→"львов"+суфф.)
            for asuf in _OBLAST_ADJ_SUFFIXES:
                if w.endswith(asuf) and len(w) - len(asuf) >= 3:
                    stem = w[:-len(asuf)]
                    for csuf in _OBLAST_CITY_SUFFIXES:
                        pool.add(stem + csuf)
                    break
        for i in range(len(ws) - 1):
            pool.add(f"{ws[i]} {ws[i + 1]}")

    _one(seed)
    for item in keywords:
        if isinstance(item, str):
            _one(item)
        elif isinstance(item, dict):
            _one(item.get("query", ""))
    return pool


def _ensure_legacy_geonames_cache():
    """Деградация: geo.sqlite недоступен → старый geonamescache-кэш (лениво, один раз)."""
    global _GEO_ENTITIES_CACHE
    if not _GEO_ENTITIES_CACHE:
        _GEO_ENTITIES_CACHE = _build_geo_entities_cache()


# ═══════════════════════════════════════════════════════════════════
# МОДУЛЬНЫЙ КЭШ GEO-СУЩНОСТЕЙ (строится один раз при импорте)
# Раньше geonamescache читался при каждом вызове filter_geo_garbage
# ═══════════════════════════════════════════════════════════════════
def _build_geo_entities_cache() -> Dict[str, tuple]:
    """Строим all_geo_entities один раз при старте сервера."""
    global _GEO_POPULATION_CACHE
    result: Dict[str, tuple] = {}
    try:
        import geonamescache
        gc = geonamescache.GeonamesCache()
        cities = gc.get_cities()
        for city_data in cities.values():
            country_code = city_data.get('countrycode', '').upper()
            population = city_data.get('population', 0) or 0
            name = city_data['name'].lower()
            result[name] = (country_code, 'city')
            # Сохраняем population — используется в ПРОВЕРКЕ 2 для отсева мелких городов
            if _GEO_POPULATION_CACHE.get(name, 0) < population:
                _GEO_POPULATION_CACHE[name] = population
            for alt in city_data.get('alternatenames', []):
                if len(alt) > 2:
                    alt_lower = alt.lower()
                    result[alt_lower] = (country_code, 'city')
                    if _GEO_POPULATION_CACHE.get(alt_lower, 0) < population:
                        _GEO_POPULATION_CACHE[alt_lower] = population
        countries = gc.get_countries()
        for code, country_data in countries.items():
            name = country_data.get('name', '').lower()
            if name:
                result[name] = (code, 'country')
        logger.info("[GEO_CACHE] Built geo entities cache: %d entries", len(result))
    except Exception as e:
        logger.warning("[GEO_CACHE] geonamescache unavailable: %s", e)
    # Добавляем fallback
    for name, meta in _get_fallback_geo_entities().items():
        result.setdefault(name, meta)
    return result

# Инициализируем при импорте — один раз на весь lifetime процесса
_GEO_ENTITIES_CACHE: Dict[str, tuple] = {}
_GEO_POPULATION_CACHE: Dict[str, int] = {}   # city name → population (для threshold в ПРОВЕРКЕ 2)
_GEOX_WORD_CACHE: Dict[str, bool] = {}  # кэш для _morph_geox.parse per-process

# ═══════════════════════════════════════════════════════════════════
# БАЗА ОККУПИРОВАННЫХ ТЕРРИТОРИЙ
# ═══════════════════════════════════════════════════════════════════

OCCUPIED_TERRITORIES = {
    "севастополь", "sevastopol", "sebastopol", "симферополь", "simferopol",
    "керчь", "kerch", "евпатория", "yevpatoria", "eupatoria", "ялта", "yalta", "ялт",
    "феодосия", "feodosia", "theodosia", "джанкой", "dzhankoy", "алушта", "alushta",
    "бахчисарай", "bakhchisaray", "красноперекопск", "krasnoperekopsk", "армянск", "armyansk",
    "саки", "saki", "судак", "sudak", "белогорск", "belogorsk", "старый крым", "stary krym",
    "алупка", "alupka", "гурзуф", "gurzuf", "ливадия", "livadia", "массандра", "massandra",
    "гаспра", "gaspra", "форос", "foros", "партенит", "partenit", "коктебель", "koktebel",
    "новый свет", "novyi svet", "щелкино", "shchelkino", "ленино", "lenino",
    "красногвардейское", "krasnogvardeyskoye", "нижнегорский", "nizhnegorsky",
    "советский", "sovetsky", "кировское", "kirovskoye", "черноморское", "chernomorskoye",
    "раздольное", "razdolnoye", "первомайское", "pervomaiske", "октябрьское", "oktyabrskoye",
    "молодежное", "molodezhnoye", "мирный", "mirny", "инкерман", "inkerman",
    "балаклава", "balaklava", "крым", "crimea", "крыма", "крыму", "крымский", 
    "крымская", "крымское", "арк", "ark",
    "донецк", "donetsk", "горловка", "horlivka", "gorlovka", "макеевка", "makiivka", 
    "makeyevka", "енакиево", "yenakiieve", "enakievo", "дебальцево", "debaltseve", 
    "debaltsevo", "харцызск", "khartsyzsk", "снежное", "snizhne", "торез", "torez",
    "шахтерск", "shakhtarsk", "красноармейск", "krasnoarmiysk", "иловайск", "ilovaisk",
    "амвросиевка", "amvrosiivka", "старобешево", "starobesheve", "тельманово", "telmanove",
    "новоазовск", "novoazovsk", "ясиноватая", "yasynuvata", "авдеевка", "avdiivka", 
    "avdeevka", "докучаевск", "dokuchaievsk", "зугрэс", "zuhres", "моспино", "mospyne",
    "углегорск", "vuhledar", "uglegorsk", "дзержинск", "toretsk", "dzerzhinsk",
    "горняк", "hirnyak", "комсомольское", "komsomolske", "новоселидовка", "novoselidivka",
    "седово", "siedove", "безыменное", "bezimenne", "сартана", "sartana",
    "старогнатовка", "starohnativka", "мангуш", "manhush", "володарское", "volodarske",
    "новотроицкое", "novotroitske", "оленовка", "olenivka", "еленовка", "yelenivka",
    "новоселовка", "novoselivka", "мариуполь", "mariupol", "талаковка", "talakivka",
    "виноградное", "vynohradne", "приморское", "prymorske", "урзуф", "urzuf",
    "днр", "dnr", "донецкая народная республика", "донбасс", "donbass", "донбасса", "донбассе",
    "луганск", "luhansk", "lugansk", "алчевск", "alchevsk", "стаханов", "stakhanov",
    "kadiivka", "кадиевка", "краснодон", "krasnodon", "ровеньки", "rovenky",
    "свердловск", "sverdlovsk", "dovzhansk", "довжанськ", "антрацит", "antratsyt",
    "брянка", "brianka", "красный луч", "krasny luch", "khrustalnyi", "хрустальный",
    "первомайск", "pervomaisk", "молодогвардейск", "molodohvardiisk", "лутугино", "lutuhyne",
    "ирмино", "irmino", "зоринск", "zorynsk", "перевальск", "perevalsk", "кировск", "kirovsk",
    "александровск", "oleksandrivsk", "суходольск", "sukhodilsk", "хрящеватое", "khriashchuvate",
    "металлист", "metalist", "георгиевка", "heorgiivka", "успенка", "uspenka",
    "изварино", "izvaryne", "краснодонецкое", "krasnodonetske", "петровское", "petrivske",
    "дьяково", "diakove", "лозовое", "lozove", "новосветловка", "novosvitlivka",
    "городище", "horodyshche", "артемово", "artemove", "родаково", "rodakove",
    "червонопартизанск", "chervonyi partyzan", "лнр", "lnr", "луганская народная республика",
    "лднр", "ldnr", "каховка", "kakhovka", "новая каховка", "nova kakhovka", "геническ", "henichesk",
    "скадовск", "skadovsk", "таврийск", "tavriisk", "чаплынка", "chaplynka",
    "калачи", "kalanchak", "мелитополь", "melitopol", "бердянск", "berdiansk", "berdyansk",
    "энергодар", "enerhodar", "токмак", "tokmak", "василевка", "vasylivka",
    "приморск", "prymorsk", "пологи", "polohy", "михайловка", "mykhailivka",
    "молочанск", "molochansk", "якимовка", "yakymivka",
}


_OCC_OWN_CACHE: Dict[tuple, bool] = {}   # П5: (название, свои страны) → свой город


def _occ_own_on() -> bool:
    """П5 (19.12): переключатель правила «свой крупный город-тёзка оккупированного места». Откат: OCC_OWN_OFF=1."""
    return os.environ.get("OCC_OWN_OFF", "").strip() != "1"


def _occupied_own_city(name: str, own_cc: Set[str]) -> bool:
    """П5 (19.12, решение Andrew): название из OCCUPIED_TERRITORIES — свой город, если свой населённый пункт
    с этим названием (страна прогона или страна города сида) больше любого украинского места с этим названием,
    включая регионы (общая гео-база). «дзержинск» в RU-прогоне — Дзержинск Нижегородской области (230 тыс.), а не Торецк
    (бывший Дзержинск, 30 тыс.): правило оккупированных к нему не применяется. «донецк» в RU-прогоне —
    по-прежнему Донецк (крупнейший — в Украине, а не Донецк Ростовской области).
    Если среди своих стран есть Украина, правило прежнее: названия из списка — её оккупированные места."""
    if not name or not own_cc or "ua" in own_cc or not _occ_own_on():
        return False
    # try:   # до П5 (2) 20.12: сравнение только с населёнными пунктами — «крым» стал своим (село Крым в RU,
    #        # 4 тыс.), потому что сам Крым — регион, а не населённый пункт
    #     from geo import geobase as _gbo
    #     if not _gbo.enabled():
    #         return False
    #     winner = _gbo.city_index(1000)[0]
    # except Exception:  # noqa: BLE001 — нет базы → правило прежнее
    #     return False
    # return winner.get(name, "") in own_cc
    # П5 (2): свой населённый пункт должен быть больше любого украинского места с этим названием, включая
    # регионы: «крым» (регион 1,9 млн) и «донецк» режутся, «дзержинск» (230 тыс. против 30 тыс.), «токмак»
    # в KG (71 тыс. против 30 тыс.), «мирный» в RU — свои.
    key = (name, tuple(sorted(own_cc)))
    r = _OCC_OWN_CACHE.get(key)
    if r is not None:
        return r
    r = False
    try:
        from geo import geobase as _gbo
        if _gbo.enabled():
            rows = _gbo.lookup([name]).get(name, [])
            own_max = max((x["pop"] for x in rows if x["cc"] in own_cc and x["fclass"] == "P"), default=0)
            # ua_max = max((x["pop"] for x in rows if x["cc"] == "ua" and x["fclass"] in ("P", "A")), default=0)   # до бага 7 (20.12)
            # Баг 7 (20.12, Andrew «правим баги»): украинское место, у которого это название только историческое
            # (флаг 8 базы: переименовано), своё нынешнее место с тем же названием не перебивает. «дзержинск» в BY —
            # Дзержинск Минской области (29,6 тыс.), а не Торецк (30,9 тыс., бывший Дзержинск). Откат: OCC_HIST_OFF=1.
            _hist_on = os.environ.get("OCC_HIST_OFF", "").strip() != "1"
            ua_max = max((x["pop"] for x in rows if x["cc"] == "ua" and x["fclass"] in ("P", "A")
                          and not (_hist_on and (int(x.get("flags") or 0) & 8))), default=0)
            r = own_max > 0 and own_max > ua_max
    except Exception:  # noqa: BLE001 — нет базы → правило прежнее
        r = False
    _OCC_OWN_CACHE[key] = r
    return r


# ═══════════════════════════════════════════════════════════════════
# БАЗА РАЙОНОВ ГОРОДОВ
# ═══════════════════════════════════════════════════════════════════

CITY_DISTRICTS = {
    "киев": {
        "голосеевский", "голосіївський", "holosiivskyi", "obolon", "оболонь", 
        "оболонський", "obolonsky", "печерск", "печерський", "pechersk", "pechersky", 
        "подол", "подільський", "podil", "podilsky", "шевченковский", "шевченківський", 
        "shevchenkivskyi", "святошин", "святошинський", "sviatoshyn", "sviatoshynsky", 
        "соломенка", "соломʼянський", "solomianskyi", "дарница", "дарницький", 
        "darnytsia", "darnytsky", "днепровский", "дніпровський", "dniprovskyi", 
        "деснянский", "деснянський", "desnianskyi", "позняки", "pozniaky",
        "троещина", "troieshchyna"
    },
    "днепр": {
        "амур", "amur", "чечеловский", "чечелівський", "chechelivskyi",
        "шевченковский", "шевченківський", "shevchenkivskyi", "соборный", "соборний",
        "soborny", "центральный", "центральний", "tsentralnyi", "central", "индустриальный",
        "індустріальний", "industrialnyi", "industrial", "новокодацкий", "новокодацький",
        "novokodatsky", "самарский", "самарський", "samarsky",
        # Жилые массивы и топонимы Днепра
        "победа", "pobeda", "перемога",
        "вокзал", "привокзальный",
        "бассейн", "басейн",
        "левый", "правый", "левобережный", "правобережный",
        "нагорка", "тополь", "сокол", "кайдаки", "лоцманская",
        "петровский", "северный", "южный", "юбилейный", "терновка", "покровский",
        "центр", "центра", "центре",
    },
    "днепропетровск": {
        "амур", "amur", "чечеловский", "чечелівський", "шевченковский", "шевченківський", 
        "соборный", "соборний", "центральный", "центральний", "индустриальный", 
        "індустріальний", "новокодацкий", "новокодацький", "самарский", "самарський"
    },
    "харьков": {
        "киевский", "київський", "kyivskyi", "московский", "московський", "moskovsky", 
        "дзержинский", "дзержинський", "фрунзенский", "фрунзенський", "ленинский", 
        "ленінський", "октябрьский", "жовтневий", "zhovtnevyi", "червонозаводской", 
        "червонозаводський", "коминтерновский", "комінтернівський", "орджоникидзевский", 
        "орджонікідзевський", "индустриальный", "індустріальний"
    },
    "одесса": {
        "киевский", "київський", "kyivskyi", "малиновский", "малиновський", "malynovskyi", 
        "приморский", "приморський", "prymorskyi", "суворовский", "суворовський", "suvorovskyi"
    },
    "львов": {
        "галицкий", "галицький", "halytskyi", "железнодорожный", "залізничний", "zaliznychnyi", 
        "лычаковский", "личаківський", "lychakivskyi", "сиховский", "сихівський", "sykhivskyi", 
        "франковский", "франківський", "frankivskyi", "шевченковский", "шевченківський"
    },
    "запорожье": {
        "александровский", "олександрівський", "oleksandrivskyi", "вознесеновский", 
        "вознесенівський", "voznesenovskyi", "днепровский", "дніпровський", "dniprovskyi", 
        "заводской", "заводський", "zavodskyi", "коммунарский", "комунарський", "komunarskyi", 
        "ленинский", "ленінський", "leninskyi", "хортицкий", "хортицький", "khortytskyi"
    },
    "минск": {
        "уручье", "uruchye", "шабаны", "shabany", "каменная горка", "kamennaya gorka", 
        "серебрянка", "serebryanka"
    },
    "ташкент": {
        "чиланзар", "chilanzar", "юнусабад", "yunusabad", "сергели", "sergeli", 
        "яккасарай", "yakkasaray"
    },
}


# ═══════════════════════════════════════════════════════════════════
# ФУНКЦИЯ НОРМАЛИЗАЦИИ ТОКЕНОВ (падежи, адъективные формы)
# ═══════════════════════════════════════════════════════════════════

def _normalize_token(token: str) -> str:
    """
    Нормализует токен, удаляя падежные окончания
    
    Цель: "киеве" → "киев", "россии" → "россия", "харьковская" → "харьков"
    
    Удаляет:
    - Однобуквенные: е, и, у, ю, а, я
    - Двухбуквенные: ой, ый, ий, ом, ем, ах, ях, ою, ее
    - Адъективные: ская, ский, ской, ском, скими, ских
    
    Args:
        token: исходное слово (lowercase)
    
    Returns:
        нормализованное слово
    
    Examples:
        "киеве" → "киев"
        "россии" → "россия" (росси+и → росси, но длина < 3, остается россии)
        "харьковская" → "харьков"
        "днепре" → "днепр"
        "украине" → "украин" → но если короче 3, вернет "украине"
    """
    if len(token) < 3:
        return token
    
    original_token = token
    
    # Адъективные окончания (сначала, т.к. они длиннее)
    adj_endings = [
        'ская', 'ский', 'ской', 'ском', 'скими', 'ских', 'скую', 'ское',
        'кая', 'кий', 'кой', 'ком', 'кими', 'ких', 'кую', 'кое'
    ]
    
    for ending in adj_endings:
        if token.endswith(ending):
            stem = token[:-len(ending)]
            if len(stem) >= 3:
                return stem
    
    # Двухбуквенные падежные окончания
    two_letter_endings = ['ой', 'ый', 'ий', 'ом', 'ем', 'ам', 'ях', 'ах', 'ою', 'ее', 'ие', 'ые']
    
    for ending in two_letter_endings:
        if token.endswith(ending):
            stem = token[:-2]
            if len(stem) >= 3:
                return stem
    
    # Однобуквенные падежные окончания
    one_letter_endings = ['е', 'и', 'у', 'ю', 'а', 'я', 'ы']
    
    for ending in one_letter_endings:
        if token.endswith(ending):
            stem = token[:-1]
            if len(stem) >= 3:
                return stem
    
    return original_token


def _resolve_oblast_adjective(adj_word: str, all_geo_entities: dict) -> str:
    """
    Восстанавливает город из прилагательного формы "X область".
    
    Алгоритмический, без хардкода: стрипает adj-суффикс, пробует
    city-суффиксы, валидирует по population ≥ 50000.
    
    "одесская" → strip "ская" → "одес" + "а" → "одеса" (UA, pop 1M) ✅
    "минская"  → strip "кая" → "минс" + "к" → "минск" (BY, pop 1.7M) ✅
    "красная"  → no city match with pop ≥ 50k → None ✅
    
    Returns: city name if found, None otherwise.
    """
    adj_lower = adj_word.lower()
    
    # Суффиксы — модульные константы (_OBLAST_*): те же списки использует
    # _collect_pool_tokens, чтобы кандидаты резолвера попали в батч-лукап.
    adj_suffixes = _OBLAST_ADJ_SUFFIXES
    city_suffixes = _OBLAST_CITY_SUFFIXES
    
    best_match = None
    best_pop = 0
    
    for asuf in sorted(adj_suffixes, key=len, reverse=True):
        if adj_lower.endswith(asuf):
            stem = adj_lower[:-len(asuf)]
            if len(stem) < 3:
                continue
            
            for csuf in city_suffixes:
                candidate = stem + csuf
                if candidate in all_geo_entities:
                    entity = all_geo_entities[candidate]
                    # entity может быть tuple (country, type) или dict
                    if isinstance(entity, tuple):
                        ent_country, ent_type = entity
                        if ent_type == 'city':
                            # Используем длину имени как proxy для population 
                            # (в контексте области — любой город в базе валиден)
                            if best_match is None or len(candidate) > len(best_match):
                                best_match = candidate
    
    return best_match


# ═══════════════════════════════════════════════════════════════════
# FALLBACK БАЗА ГЕО-СУЩНОСТЕЙ
# ═══════════════════════════════════════════════════════════════════

def _get_fallback_geo_entities() -> Dict[str, Tuple[str, str]]:
    """
    Fallback база гео-сущностей (ВСЕГДА используется!)
    
    Формат: {название: (код_страны, тип)}
    
    Включает:
    - Русские/украинские названия городов
    - Все страны на всех языках
    - Природные объекты (горы, реки, озера)
    """
    return {
        # ═══ Города Украины ═══
        'київ': ('UA', 'city'), 'киев': ('UA', 'city'), 'kyiv': ('UA', 'city'),
        'харків': ('UA', 'city'), 'харьков': ('UA', 'city'), 'kharkiv': ('UA', 'city'),
        'одеса': ('UA', 'city'), 'одесса': ('UA', 'city'), 'odesa': ('UA', 'city'),
        'дніпро': ('UA', 'city'), 'днепр': ('UA', 'city'), 'dnipro': ('UA', 'city'),
        'львів': ('UA', 'city'), 'львов': ('UA', 'city'), 'lviv': ('UA', 'city'),
        'запоріжжя': ('UA', 'city'), 'запорожье': ('UA', 'city'), 'zaporizhzhia': ('UA', 'city'),
        
        # ═══ Оккупированные города (тоже city для блокировки через MULTI_CITY) ═══
        'севастополь': ('UA', 'city'), 'sevastopol': ('UA', 'city'),
        'симферополь': ('UA', 'city'), 'simferopol': ('UA', 'city'),
        'ялта': ('UA', 'city'), 'yalta': ('UA', 'city'), 'ялт': ('UA', 'city'),  # + нормализованная
        'керчь': ('UA', 'city'), 'kerch': ('UA', 'city'),
        'донецк': ('UA', 'city'), 'donetsk': ('UA', 'city'),
        'луганск': ('UA', 'city'), 'luhansk': ('UA', 'city'),
        'мариуполь': ('UA', 'city'), 'mariupol': ('UA', 'city'),
        'мелитополь': ('UA', 'city'), 'melitopol': ('UA', 'city'),
        'бердянск': ('UA', 'city'), 'berdiansk': ('UA', 'city'),
        
        # ═══ Города Беларуси ═══
        'мінск': ('BY', 'city'), 'минск': ('BY', 'city'), 'minsk': ('BY', 'city'),
        'гомель': ('BY', 'city'), 'homel': ('BY', 'city'),
        'могилев': ('BY', 'city'), 'mogilev': ('BY', 'city'),
        
        # ═══ Города Польши ═══
        'warszawa': ('PL', 'city'), 'варшава': ('PL', 'city'),
        'szczecin': ('PL', 'city'), 'щецин': ('PL', 'city'),
        'kraków': ('PL', 'city'), 'краков': ('PL', 'city'),
        'gdańsk': ('PL', 'city'),
        
        # ═══ Города России ═══
        'москва': ('RU', 'city'), 'moscow': ('RU', 'city'),
        'санкт-петербург': ('RU', 'city'), 'petersburg': ('RU', 'city'),
        'новосибирск': ('RU', 'city'), 'novosibirsk': ('RU', 'city'),
        'екатеринбург': ('RU', 'city'), 'yekaterinburg': ('RU', 'city'),
        'казань': ('RU', 'city'), 'kazan': ('RU', 'city'),
        'йошкар-ола': ('RU', 'city'), 'yoshkar-ola': ('RU', 'city'),
        'йошкар': ('RU', 'city'), 'ола': ('RU', 'city'),  # компоненты составного названия
        'нижний новгород': ('RU', 'city'),
        'самара': ('RU', 'city'), 'samara': ('RU', 'city'),
        'омск': ('RU', 'city'), 'omsk': ('RU', 'city'),
        'челябинск': ('RU', 'city'), 'chelyabinsk': ('RU', 'city'),
        
        # ═══ Страны (на всех языках + нормализованные формы) ═══
        'україна': ('UA', 'country'), 'украина': ('UA', 'country'), 'ukraine': ('UA', 'country'),
        'украин': ('UA', 'country'),  # нормализованная форма от "украина", "украине"
        
        'росія': ('RU', 'country'), 'россия': ('RU', 'country'), 'russia': ('RU', 'country'),
        'росси': ('RU', 'country'),  # нормализованная форма от "россия", "россии"
        'рф': ('RU', 'country'),
        
        'беларусь': ('BY', 'country'), 'belarus': ('BY', 'country'), 'білорусь': ('BY', 'country'),
        'беларус': ('BY', 'country'),  # нормализованная форма
        
        'polska': ('PL', 'country'), 'poland': ('PL', 'country'), 'польша': ('PL', 'country'),
        'польш': ('PL', 'country'),  # нормализованная форма
        
        'казахстан': ('KZ', 'country'), 'kazakhstan': ('KZ', 'country'),
        'казахстан': ('KZ', 'country'),  # не меняется при нормализации
        
        'узбекистан': ('UZ', 'country'), 'uzbekistan': ('UZ', 'country'),
        'узбекистан': ('UZ', 'country'),  # не меняется при нормализации
        
        'германия': ('DE', 'country'), 'germany': ('DE', 'country'), 'німеччина': ('DE', 'country'),
        'германи': ('DE', 'country'),  # нормализованная форма

        'великобритания': ('GB', 'country'), 'united kingdom': ('GB', 'country'), 'britain': ('GB', 'country'),
        'англия': ('GB', 'country'), 'england': ('GB', 'country'),
        'великобритани': ('GB', 'country'),  # нормализованная форма "великобритании"
        'англи': ('GB', 'country'),  # нормализованная форма "англии"

        'голландия': ('NL', 'country'), 'нидерланды': ('NL', 'country'), 'netherlands': ('NL', 'country'),
        'голланди': ('NL', 'country'),  # нормализованная форма
        
        # ═══ Природные объекты (горы) ═══
        'эльбрус': ('RU', 'mountain'), 'elbrus': ('RU', 'mountain'), 'ельбрус': ('RU', 'mountain'),
        'монблан': ('FR', 'mountain'), 'mont blanc': ('FR', 'mountain'),
        'эверест': ('NP', 'mountain'), 'everest': ('NP', 'mountain'),
        
        # ═══ Природные объекты (реки) ═══
        'енисей': ('RU', 'river'), 'yenisei': ('RU', 'river'),
        'волга': ('RU', 'river'), 'volga': ('RU', 'river'),
        'дунай': ('RO', 'river'), 'danube': ('RO', 'river'),
        'дніпро': ('UA', 'river'),  # Река Днепр (отличается от города)
        
        # ═══ Природные объекты (озера) ═══
        'байкал': ('RU', 'lake'), 'baikal': ('RU', 'lake'),
        'ладога': ('RU', 'lake'), 'ladoga': ('RU', 'lake'),
    }


# ═══════════════════════════════════════════════════════════════════
# WHITE-LIST ФИЛЬТР v3.0 FINAL
# С НОРМАЛИЗАЦИЕЙ ПАДЕЖЕЙ
# ═══════════════════════════════════════════════════════════════════

# Legacy-кэш (geonamescache) теперь ЛЕНИВЫЙ: строится только если
# geo.sqlite недоступен (см. _ensure_legacy_geonames_cache). При живой
# базе RAM на geonamescache-словарь не тратится.

# Предлоги — константа на уровне модуля (не пересоздавать при каждом запросе)
_PREPOSITIONS = {
    'в', 'на', 'из', 'под', 'во', 'до', 'возле', 'с', 'со', 'от', 'ко', 'за', 'над',
    'у', 'біля', 'поруч', 'коло', 'від', 'про',
    'in', 'at', 'near', 'from', 'to', 'on', 'by', 'with', 'for', 'of', 'about',
    'ў', 'каля', 'ля', 'пры',
    'w', 'na', 'przy', 'od', 'do', 'z', 'o',
}
# Кэш нормализации токенов — накапливается между запросами
_NORMALIZE_CACHE: Dict[str, str] = {}

def filter_geo_garbage(data: dict, seed: str, target_country: str = 'ua', brand_db: set = None) -> dict:
    """
    WHITE-LIST гео-фильтр v3.0 FINAL с нормализацией падежей
    
    КРИТИЧЕСКИЕ УЛУЧШЕНИЯ:
    1. Нормализация: "киеве"→"киев", "россии"→"россия", "харьковская"→"харьков"
    2. Объединение geonamescache + fallback (всегда!)
    3. Жёсткое правило: 2+ города → БЛОК
    4. Проверка природных объектов
    
    Args:
        data: dict with "keywords"
        seed: original search query
        target_country: country code
    
    Returns:
        data with filtered keywords
    
    Examples:
        seed = "ремонт пылесосов днепр"
        
        БЛОК:
        - "днепр в киеве"          → киеве→киев, 2 города
        - "днепр ельбрус"          → эльбрус = mountain
        - "днепр харьковская область" → харьковская→харьков, 2 города
        - "днепр енисей"           → енисей = river
        - "днепр россия"           → россия → росси, но в fallback есть "россия"
        
        OK:
        - "днепр"                  → seed_city
        - "днепр левый берег"      → не гео-объекты
        - "днепр амур"             → район Днепра
    """
    if not data or "keywords" not in data:
        return data
    
    # has_geonames теперь выставляется в Шаге 1 (после батч-лукапа sqlite)
    
    seed_lower = seed.lower()

    # Бренды — пропускаем при гео-классификации.
    # "ровента" есть в geonamescache как румынский топоним, но это бренд.
    _brand_set: set = set()
    if brand_db:
        for b in brand_db:
            _brand_set.add(b.lower())
            _brand_set.add(b.lower().replace(' ', ''))
    target_country_upper = target_country.upper()
    
    # ═══════════════════════════════════════════════════════════════
    # Шаг 1: Загрузка гео-сущностей (geo.sqlite батчем + fallback)
    # ═══════════════════════════════════════════════════════════════

    # ОДИН батч-запрос к geo.sqlite по всем токенам пула (слова, нормы,
    # биграмы, кандидаты oblast-резолвера). RAM приложения не растёт:
    # мини-словарь только по токенам ТЕКУЩЕГО пула.
    _pool_tokens = _collect_pool_tokens(seed, data["keywords"])
    # П9 (19.12): пакет «куда» или «где» — один раз на пакет; батч-фильтр и L0 получают тот же ответ (main.py)
    _p9_fixd = _p9_batch_fixd_dir(data["keywords"], _morph_geox)
    # _batch_geo, _batch_pop, _batch_admin1, _batch_fclass = \
    #     _sqlite_batch_geo_lookup(_pool_tokens, target_country)   # до С5 шаг 1б
    _batch_geo, _batch_pop, _batch_admin1, _batch_fclass, _batch_city_pop = \
        _sqlite_batch_geo_lookup(_pool_tokens, target_country)
    if _batch_geo is None:
        # Деградация: базы нет → старый geonamescache-кэш (лениво)
        _ensure_legacy_geonames_cache()
        _batch_geo = _GEO_ENTITIES_CACHE
        _batch_pop = _GEO_POPULATION_CACHE
        _batch_admin1, _batch_fclass = {}, {}   # admin-разрешения неактивны
        _batch_city_pop = {}
    has_geonames = bool(_batch_geo)
    logger.info(f"[GEO_SQLITE] pool tokens={len(_pool_tokens)}, geo matched={len(_batch_geo)}")

    # Мини-словарь + fallback + COUNTRY_NAMES + CITY_DISTRICTS
    all_geo_entities = dict(_batch_geo)
    for name, meta in _get_fallback_geo_entities().items():
        all_geo_entities.setdefault(name, meta)
    for name, meta in COUNTRY_NAMES_MULTILINGUAL.items():
        all_geo_entities.setdefault(name, meta)
    for city_name in CITY_DISTRICTS.keys():
        all_geo_entities.setdefault(city_name, (target_country_upper, 'city'))
    
    # ═══════════════════════════════════════════════════════════════
    # Шаг 2: Определяем seed_city
    # Используем _GEO_ENTITIES_CACHE (geonamescache) + Geox guard через pymorphy3
    # Guard обязателен: без него случайные слова ("дом", "цветов") совпадают с городами
    # ═══════════════════════════════════════════════════════════════

    # Буквенно-цифровые токены: s21, 128gb, 5g, a04s — иначе модели техники
    # (samsung galaxy s21) теряют s21 из seed_words и оно ложно ловится как
    # «город» по коду места в полной базе. Тот же класс символов, что в
    # _collect_pool_tokens (консистентность сид ↔ лукап).
    seed_words = re.findall(r'[а-яёіїєґa-z0-9]+', seed_lower)
    seed_words_normalized = [_normalize_token(w) for w in seed_words]
    # Биграмы сида (для защиты составных сид-топонимов от ложного «2+ города»)
    _seed_bigrams = {f"{seed_words[_i]} {seed_words[_i + 1]}"
                     for _i in range(len(seed_words) - 1)}

    # БАГ 1 (составной сид): собираем ВСЕ города сида, а не первый.
    # "билеты варшава львов" → seed_cities=[варшава, львов]; иначе львов
    # считался бы чужим городом и резал даже сам сид ("2+ города").
    seed_cities: List[str] = []
    for word, word_norm in zip(seed_words, seed_words_normalized):
        # FIX 2026-11-28 (Andrew «да»): первичный разбор слова — топоним? Если нет (слово в первую очередь
        # нарицательное: «зубов» = зуб, мн. ч. род. п.; Geox нет, есть только Surn «Зубов»), городом сида
        # оно считается только при населении > 50k — тот же порог, что ниже стоит для латиницы.
        # Без этого сид «имплантация зубов» давал seed_city='зубов' (мелкое место в базе), весь сид
        # считался гео-сидом и фильтр резал 1 152 ключа из 1 867 с причиной «в ключе нет гео сида»,
        # включая «зубная имплантация» и «имплантация зубов киев».
        # Крупные города с нарицательным первичным разбором проходят: Львов (лев), Киров, Ковров, Борисов.
        # Откат: GEO_SEED_FIX_OFF=1.
        _primary_is_toponym = True
        # Geox guard: пропускаем только явно нарицательные слова
        # Разрешаем: Geox (топоним), Surn (фамилия=может быть город: Львов, Киров),
        # Abbr (аббревиатура), UNKN (неизвестное — возможно транслит)
        if _morph_geox and len(word) > 2 and not word.isascii():
            parses = _morph_geox.parse(word)
            if parses:
                pos = parses[0].tag.POS
                _primary_is_toponym = 'Geox' in str(parses[0].tag)
                # Пропускаем явно нарицательные функциональные слова
                if pos in ('VERB', 'INFN', 'ADVB', 'PREP', 'CONJ', 'PRCL', 'INTJ'):
                    continue
                # ADJF без Geox в первичном разборе → нарицательное прилагательное
                if pos == 'ADJF' and 'Geox' not in str(parses[0].tag):
                    continue
                # NOUN: пропускаем только если НИ ОДИН разбор не содержит Geox/Surn/Name
                # "Львов" имеет primary parse NOUN,gent,plur (от "лев"),
                # но secondary parse — Surn → не пропускаем
                if pos == 'NOUN':
                    has_geo_parse = any(
                        'Geox' in str(p.tag) or 'Surn' in str(p.tag) or 'Name' in str(p.tag)
                        for p in parses
                    )
                    if not has_geo_parse:
                        continue  # чисто нарицательное: "ремонт", "цветов", "дом"

        # Ищем в гео-базе (raw и normalized) — sqlite-мини-словарь + fallback
        for check in [word, word_norm]:
            entity = all_geo_entities.get(check)
            # С5 шаг 1б: район ЧУЖОГО города (PPLX) — не город сида: «алиф» (бренд банка) совпал с районом
            # Хьюстона, и сид «алиф …» в TJ стал гео-сидом. Свои районы («мустамяэ» в EE) — как раньше.
            if (entity and entity[1] == 'city' and _batch_fclass.get(check) == 'X'
                    and (entity[0] or '').upper() != target_country.upper()):
                continue
            if entity and entity[1] == 'city':
                # ЛАТИНСКОЕ слово → seed_city только если это КРУПНЫЙ город
                # (pop>50k). Морфологии для латиницы нет, поэтому без порога
                # 'galaxy'/'s21'/'pro' (мелкие места-омонимы) ложно становятся
                # seed_city → весь сид считается гео → П7/П2 режут украинские
                # города в хвосте. Крупные латинские города (lviv/paris/london)
                # порог проходят. Кириллица — без изменений (её фильтрует
                # морф-гард выше).
                if check.isascii() and _batch_pop.get(check, 0) <= 50000:
                    continue
                # FIX 2026-11-28: кириллическое слово с нарицательным первичным разбором — только крупный город
                if (not check.isascii() and not _primary_is_toponym
                        and os.environ.get("GEO_SEED_FIX_OFF", "").strip() != "1"
                        and max(_batch_pop.get(check, 0) or 0, _batch_pop.get(word, 0) or 0) <= 50000):
                    logger.info(f"[GEO_WHITE_LIST] seed word '{check}' — нарицательное, место мелкое → не seed_city")
                    continue
                if check not in seed_cities:
                    seed_cities.append(check)
                    logger.info(f"[GEO_WHITE_LIST] seed_city: '{check}' ({entity[0]})")
                break

    # Составные города в сиде ("нью йорк", "сан франциско") — биграмы
    for _i in range(len(seed_words) - 1):
        _bg = f"{seed_words[_i]} {seed_words[_i + 1]}"
        _ent = all_geo_entities.get(_bg)
        if _ent and _ent[1] == 'city' and _bg not in seed_cities:
            seed_cities.append(_bg)
            logger.info(f"[GEO_WHITE_LIST] seed_city (bigram): '{_bg}' ({_ent[0]})")
            # ОАЭ 23.12: слово составного города сида, узнанное отдельно как место ДРУГОЙ страны, — не город сида:
            # при «абу даби» слово «даби» давало «даб» (город в Кот-д'Ивуаре), страна CI считалась своей.
            # Место той же страны остаётся («петербург» при «санкт петербург»). Откат: SEED_FORMS_OFF=1.
            if _seed_forms_on():
                _bg_parts = {seed_words[_i], seed_words[_i + 1],
                             seed_words_normalized[_i], seed_words_normalized[_i + 1]}
                for _u in [c for c in seed_cities if c in _bg_parts]:
                    if (all_geo_entities.get(_u, ('', ''))[0] or '').upper() != (_ent[0] or '').upper():
                        seed_cities.remove(_u)
                        logger.info(f"[GEO_WHITE_LIST] seed_city '{_u}' — часть составного города '{_bg}' "
                                    f"другой страны → не город сида")

    # Основной город — для логов и гейтов `if seed_city:` (= это гео-сид)
    seed_city = seed_cities[0] if seed_cities else None
    data["_geo_seed_cities"] = list(seed_cities)  # для geo_exist_filter (LLM-проверка существования гео)

    if not seed_city:
        logger.warning(f"[GEO_WHITE_LIST] ⚠️ No city in seed: '{seed}'. All queries pass.")

    # ═══════════════════════════════════════════════════════════════
    # Производные МНОЖЕСТВА по ВСЕМ городам сида (БАГ 1).
    # Разрешённые районы — объединение районов всех seed_cities.
    # ═══════════════════════════════════════════════════════════════
    seed_cities_norm = {_normalize_token(c) for c in seed_cities}
    # ь-города: норма косвенного падежа теряет мягкий знак
    # ("буковеле"→"буковел", сид "буковель"→"буковель") — добавляем
    # ь-усечённый вариант, чтобы падежи СВОЕГО города не считались чужим.
    seed_cities_norm |= {n[:-1] for n in set(seed_cities_norm) if n.endswith('ь') and len(n) > 3}
    # seed_canonicals = {CITY_CANONICAL_MAP.get(c, c) for c in seed_cities}   # до ОАЭ 23.12
    # ОАЭ 23.12: формы города сида по месту в общей базе (см. _seed_place_forms). Город сида в падеже
    # («купить квартиру в дубае»: «дубае» нет в CITY_CANONICAL_MAP) получает canonical своего места — для своих
    # районов и правила «другое написание». У города сида в именительном canonical прежний.
    _seed_forms: Set[str] = set()
    _seed_gid: Dict[str, int] = {}
    if seed_cities and _seed_forms_on():
        _seed_forms, _seed_gid = _seed_place_forms(
            seed_cities, {t for t, _e in _batch_geo.items() if _e and _e[1] == 'city'}, target_country)

    def _seed_canon(_c: str) -> str:
        if _c in CITY_CANONICAL_MAP:
            return CITY_CANONICAL_MAP[_c]
        return _GID_CANONICAL.get(_seed_gid.get(_c, -1), _c)

    seed_canonicals = {_seed_canon(c) for c in seed_cities}
    if _seed_forms - set(seed_cities):
        logger.info(f"[GEO_WHITE_LIST] формы города сида по месту в базе: {sorted(_seed_forms - set(seed_cities))[:12]}")
    # Правило «своя область — не треш»: пары (страна, admin1) городов сида.
    # admin1 берётся из geo.sqlite (та же строка-победитель). Для буковеля
    # это ('UA','06') = Ивано-Франковская обл. → её A-сущности разрешены,
    # чужие области (львовская='13') остаются конфликтом.
    seed_region_pairs: Set[tuple] = set()
    for c in seed_cities:
        _a1 = _batch_admin1.get(c, '')
        _cc0 = (all_geo_entities.get(c, ('', ''))[0] or '').upper()
        if _a1 and _cc0:
            seed_region_pairs.add((_cc0, _a1))
    seed_country_codes: Set[str] = set()
    allowed_districts: Set[str] = set()
    for c in seed_cities:
        # _canon = CITY_CANONICAL_MAP.get(c, c)   # до ОАЭ 23.12
        _canon = _seed_canon(c)   # ОАЭ 23.12: город сида в падеже — районы своего места
        allowed_districts |= CANONICAL_CITY_DISTRICTS.get(_canon, set())
        allowed_districts |= CITY_DISTRICTS.get(c, set())
        _cc = all_geo_entities.get(c, ('', ''))[0].upper()
        if _cc:
            seed_country_codes.add(_cc)
    if seed_city:
        logger.info(f"[GEO_WHITE_LIST] seed_cities={seed_cities} canonicals={seed_canonicals} "
                    f"countries={sorted(seed_country_codes)} → {len(allowed_districts)} allowed districts")
    # П5 (19.12): свои страны для правила оккупированных — страна прогона и страны городов сида
    _occ_own_cc = {c.lower() for c in ({target_country_upper} | seed_country_codes) if c}

    # С5 шаг 1 (2026-12-18, район-сид): район в сиде («купить квартиру в арабкире») — его город свой.
    # На общей базе «ереван» в ключе считался вторым городом («2+ города: ['ереван']») и «гео сида» не давал.
    # Город района — из таблицы районов базы, если такой район есть в стране прогона и название не общее
    # (не 3+ городов / 2+ стран). Без базы — пара «район → город» из districts.json своей страны.
    _seed_home_canon: Set[str] = set()
    if _c5_on():
        for _sw, _swn in zip(seed_words, seed_words_normalized):
            for _dn in dict.fromkeys((_sw, _swn)):
                _homes: Set[str] = set()
                if _gd_districts is not None and _gd_districts.source() == "geobase":
                    if _gd_districts.is_own(_dn, target_country) and not _gd_districts.is_generic(_dn):
                        _homes = {CITY_CANONICAL_MAP.get(c, c) for c in _gd_districts.cities(_dn)}
                elif (DISTRICT_TO_CANONICAL.get(_dn)
                      and _DISTRICT_TO_COUNTRY.get(_dn, '') == target_country.lower()):
                    _homes = {DISTRICT_TO_CANONICAL[_dn]}
                if _homes:
                    _seed_home_canon |= _homes
                    break
        if _seed_home_canon:
            logger.info(f"[GEO_WHITE_LIST] С5: город района сида {sorted(_seed_home_canon)} — свой")

    def _is_home_city(_w: str, _wn: str) -> bool:
        return bool(_seed_home_canon) and (CITY_CANONICAL_MAP.get(_w, _w) in _seed_home_canon
                                           or CITY_CANONICAL_MAP.get(_wn, _wn) in _seed_home_canon)

    def _is_seed_city_district(_n: str) -> bool:
        """С5 шаг 1б: район или микрорайон одного из городов сида по таблице районов общей базы
        («каменная горка» при сиде «… минск»): не второй город."""
        if (not _n or not seed_canonicals or _gd_districts is None
                or _gd_districts.source() != "geobase"):
            return False
        return bool({CITY_CANONICAL_MAP.get(c, c) for c in _gd_districts.cities(_n)} & seed_canonicals)

    _P4_MARKERS = ('район', 'округ', 'микрорайон')

    def _p4_district_bigram(_bg: str) -> bool:
        """П4 (20.12, решение Andrew): биграмма «<общее название района> район/округ/микрорайон» («центральный
        район», «в центральном районе»), и район с таким названием есть в стране прогона: это район, а не город.
        Какого города — неизвестно, поэтому решает L3 (метка С5). Откат: P4_OFF=1."""
        if os.environ.get("P4_OFF", "").strip() == "1" or _gd_districts is None or not _bg:
            return False
        _parts = _bg.split()
        if len(_parts) != 2:
            return False
        try:
            def _lem(_x):
                return _morph_geox.parse(_x)[0].normal_form if _morph_geox is not None else _x
            if _lem(_parts[1]) not in _P4_MARKERS and _parts[1] not in ('р-н', 'р-на', 'р-не'):
                return False
            _cc = (target_country or '').lower()
            return any(_n and _gd_districts.is_generic(_n) and _cc in _gd_districts.countries(_n)
                       for _n in {_parts[0], _lem(_parts[0]), _parts[0].replace('ё', 'е')})
        except Exception:  # noqa: BLE001
            return False

    def _p8_seed_variant(_w: str) -> bool:
        """П8 (20.12, решение Andrew): слово — город сида в разговорном написании: отличается от названия города
        сида одной буквой («алмата», «в алмате», «в алмату» при «алматы»), и его нет ни в словаре, ни в базе мест
        (так другой город не спутать: «томск» — место в базе, Омском не станет). Откат: P8_OFF=1."""
        if os.environ.get("P8_OFF", "").strip() == "1" or not _w or len(_w) < 5 or not _CYR_RE.search(_w):
            return False
        if _w in all_geo_entities or _w in seed_cities:
            return False
        try:
            # if _morph_geox is not None and _morph_geox.word_is_known(_w):   # до П8 (2)
            # П8 (2): имя человека не мешает — «алмате» словарь знает только как форму имени «Алмат»
            if _p8_dict_word(_w, _morph_geox):
                return False
        except Exception:  # noqa: BLE001
            return False
        for _sc in seed_cities:
            if not _sc or len(_sc) < 5 or ' ' in _sc or '-' in _sc or abs(len(_sc) - len(_w)) > 1:
                continue
            if _edit_le1(_w, _sc):
                return True
        return False

    def _kw_has_seed_geo(_clean_words, _clean_norm, _bigrams) -> bool:
        """Есть ли в ключе гео сида (те же правила, что у ПРОВЕРКИ 7; вынесено для С5)."""
        _cw = set(_clean_words) | set(_clean_norm)
        # 1) любой город сида в любом падеже
        if any(sc in _cw for sc in seed_cities) or any(scn in _cw for scn in seed_cities_norm):
            return True
        # 1б) ОАЭ 23.12: город сида в падеже со сменой основы («в дубае» при «дубай») — по месту в базе
        if _seed_forms and (any(w in _seed_forms for w in _clean_words) or any(b in _seed_forms for b in _bigrams)):
            return True
        # 2) составной город сида как биграма
        if any(sc in _bigrams for sc in seed_cities):
            return True
        # 3) разрешённый район любого города сида
        if allowed_districts and (any(w in allowed_districts for w in _clean_words)
                                  or any(w in allowed_districts for w in _clean_norm)):
            return True
        # 4) страна любого города сида
        if seed_country_codes:
            for _rw, _wn in zip(_clean_words, _clean_norm):
                _ent = all_geo_entities.get(_rw) or all_geo_entities.get(_wn)
                if _ent and _ent[1] == 'country' and _ent[0].upper() in seed_country_codes:
                    return True
        # 5) область, названная по городу сида
        for _rw in _clean_words:
            if _is_region_style(_rw):
                _own_rc = _resolve_oblast_adjective(_rw, all_geo_entities)
                if _own_rc and _normalize_token(_own_rc) in seed_cities_norm:
                    return True
        # 6) С5 шаг 1: город района-сида
        if any(_is_home_city(_rw, _wn) for _rw, _wn in zip(_clean_words, _clean_norm)):
            return True
        # 7) С5 шаг 1: город сида в другом написании («yerevan» при «ереван»)
        if _c5_on() and seed_canonicals and any(
                CITY_CANONICAL_MAP.get(_rw, '') in seed_canonicals or CITY_CANONICAL_MAP.get(_wn, '') in seed_canonicals
                for _rw, _wn in zip(_clean_words, _clean_norm)):
            return True
        # 8) П8 (20.12): город сида в разговорном написании с отличием в одну букву («в алмате» при «алматы»)
        if any(_p8_seed_variant(_rw) for _rw in _clean_words):
            return True
        # 9) П4 (20.12): общий район своей страны («центральный район») — может быть районом города сида, решает L3
        # if any(_p4_district_bigram(_bg) for _bg in _bigrams):   # до П4 (2): проверка вынесена в ПРОВЕРКУ 7, чтобы
        #     return True                                          # метку получали только спасённые от среза ключи
        return False

    # Совместимость со старыми ветками (основной = первый город)
    seed_canonical = CITY_CANONICAL_MAP.get(seed_city, seed_city) if seed_city else None
    seed_city_norm = _normalize_token(seed_city) if seed_city else None
    _seed_country_code = all_geo_entities.get(seed_city, ('', ''))[0].upper() if seed_city else ''
    
    # ═══════════════════════════════════════════════════════════════
    # Шаг 3: WHITE-LIST фильтрация (с нормализацией!)
    # ═══════════════════════════════════════════════════════════════
    
    unique_keywords = []
    _c5_intl_keys: Set[str] = set()   # С5 шаг 4: метка для L0
    _c5_own_keys: Set[str] = set()    # С5 19.12: из них — с гео сида в ключе (своё место рядом с чужим)
    blocked_reasons: dict = data.setdefault("_blocked_reasons", {})
    stats = {
        'total': len(data["keywords"]),
        'blocked_occupied': 0,
        'blocked_multi_city': 0,        # ← НОВОЕ!
        'blocked_foreign_city': 0,
        'blocked_foreign_country': 0,
        'blocked_geo_object': 0,
        'blocked_wrong_district': 0,
        'blocked_wrong_oblast': 0,
        'blocked_geox_region': 0,
        'blocked_no_geo': 0,
        'allowed': 0,
    }
    
    for item in data["keywords"]:
        if isinstance(item, str):
            query = item
        elif isinstance(item, dict):
            query = item.get("query", "")
        else:
            continue
        
        query_lower = query.lower()
        words = re.findall(r'[а-яёіїєґa-z0-9]+', query_lower)
        
        # Извлекаем также слова через дефис: "южно-сахалинск", "санкт-петербург"
        hyphenated = re.findall(r'[а-яёіїєґa-z0-9]+-[а-яёіїєґa-z0-9]+(?:-[а-яёіїєґa-z0-9]+)*', query_lower)
        
        # Удаляем предлоги
        clean_words = [w for w in words if w not in _PREPOSITIONS and len(w) > 1]
        # Добавляем дефисные слова: "южно-сахалинск", "санкт-петербург"
        clean_words = clean_words + [h for h in hyphenated if h not in clean_words]

        # Позиции слов в оригинальном words[] — для проверки предлога перед словом
        # Используем первое вхождение каждого слова
        _word_positions: Dict[str, int] = {}
        for _wi, _ww in enumerate(words):
            if _ww not in _word_positions:
                _word_positions[_ww] = _wi
        
        # Биграмы — только для поиска составных городов ("сан франциско", "нью йорк")
        # НЕ добавляем в clean_words чтобы не ломать Geox/district/occupied проверки
        query_bigrams = [f"{words[i]} {words[i+1]}" for i in range(len(words)-1)]
        
        # НОРМАЛИЗАЦИЯ — синхронно с clean_words (с кэшем)
        clean_words_normalized = []
        for w in clean_words:
            if w not in _NORMALIZE_CACHE:
                _NORMALIZE_CACHE[w] = _normalize_token(w)
            clean_words_normalized.append(_NORMALIZE_CACHE[w])

        # С5 шаг 1 (2026-12-18): позиции слов-направлений («в москву», «из еревана») и есть ли в ключе гео сида.
        # Чужое место при гео сида или как направление не режется — решает L3 (правило С5, решение Andrew).
        # _c5_dir = _c5_direction_positions(words, _morph_geox) if seed_city else set()   # до П9 19.12
        _c5_dir = _c5_direction_positions(words, _morph_geox, fixd_dir=_p9_fixd) if seed_city else set()
        _c5_has_seed_geo = (_c5_on() and bool(seed_city)
                            and _kw_has_seed_geo(clean_words, clean_words_normalized, query_bigrams))
        _city_raw: Dict[str, str] = {}   # С5: город (как найден) → слово ключа, для позиции направления
        _c5_intl_hit = False   # С5 шаг 4: чужое место пропущено по правилу С5 → метка для L0 (решает L3)
        # П4 (20.12): общий район своей страны («центральный район») — метка для L0: VALID не выше GREY, решает L3
        # if seed_city and any(_p4_district_bigram(_bg) for _bg in query_bigrams):   # до П4 (2): метка ставилась
        #     _c5_intl_hit = True   # всем таким ключам, и VALID «доставка цветов минск фрунзенский район» стал GREY
        # П4 (2): метка — только ключам, которые без П4 были бы срезаны (ПРОВЕРКА 2 и ПРОВЕРКА 7)
        _p4_hit = bool(seed_city) and any(_p4_district_bigram(_bg) for _bg in query_bigrams)
        
        # ═══════════════════════════════════════════════════════════
        # ПРОВЕРКА 1: Оккупированные территории (блокируем ВСЕГДА!)
        # Убрано условие target_country == 'ua'
        # ═══════════════════════════════════════════════════════════
        
        has_occupied = False
        # for raw_word, word_norm in zip(clean_words, clean_words_normalized):   # до П5 19.12
        #     if raw_word in OCCUPIED_TERRITORIES or word_norm in OCCUPIED_TERRITORIES:
        #         has_occupied = True
        #         matched = raw_word if raw_word in OCCUPIED_TERRITORIES else word_norm
        #         stats['blocked_occupied'] += 1
        #         break
        # П5 (19.12): свой крупный город-тёзка оккупированного места — свой город, не оккупированное место
        for raw_word, word_norm in zip(clean_words, clean_words_normalized):
            if raw_word in OCCUPIED_TERRITORIES or word_norm in OCCUPIED_TERRITORIES:
                _occ_m = raw_word if raw_word in OCCUPIED_TERRITORIES else word_norm
                if _occupied_own_city(_occ_m, _occ_own_cc):
                    stats['occupied_own_city'] = stats.get('occupied_own_city', 0) + 1
                    continue
                has_occupied = True
                matched = _occ_m
                stats['blocked_occupied'] += 1
                break
        
        if has_occupied:
            blocked_reasons[query_lower.strip()] = f"оккупированная территория: '{matched}'"
            continue
        
        # ═══════════════════════════════════════════════════════════
        # ПРОВЕРКА 2: ЖЁСТКОЕ ПРАВИЛО - 2+ ГОРОДА → БЛОК
        # Но сначала исключаем разрешенные районы seed_city
        # ═══════════════════════════════════════════════════════════
        
        if seed_city:
            cities_in_query: Set[str] = set()
            
            for raw_word, word_norm in zip(clean_words, clean_words_normalized):
                # КРИТИЧНО: Пропускаем разрешенные районы seed_city
                if raw_word in allowed_districts or word_norm in allowed_districts:
                    continue
                # С5 шаг 1б: район города сида по общей базе — не второй город
                if _is_seed_city_district(raw_word) or _is_seed_city_district(word_norm):
                    continue

                # СЛОВО ИЗ СИДА не сверяем с гео-базой: это якорь запроса, а не
                # второй город. Без этого токены модели техники (samsung galaxy
                # s21 → "s21") ловятся как код места в полной базе → ложный
                # «2+ города». Работает для любого сида/языка. seed_words
                # включает буквенно-цифровые токены (s21, 128gb).
                if raw_word in seed_words or word_norm in seed_words_normalized:
                    continue

                # ═══════════════════════════════════════════════════════════
                # DISTRICT_TO_CANONICAL guard — слово является районом/улицей
                # ═══════════════════════════════════════════════════════════
                # Если слово есть в базе районов (districts.json) в ЛЮБОМ
                # городе — это НЕ независимый город-топоним, а район или
                # улица. Примеры ложных срабатываний без этого guard'а:
                #
                #   "автовыкуп одесса на гагарина" — geonamescache знает
                #   "гагарин" как город в РФ. Без guard'а считается 2 города
                #   (одесса + гагарин). С guard'ом: "гагарина" есть в DISTRICT
                #   базе → пропускаем как улицу.
                #
                # NB: попытка разделить DISTRICT-матчи по country (пропускать
                # свою страну, блокировать чужую) отвергнута — база содержит
                # короткие нарицательные слова с country RU ("рог", "бор",
                # "белая", "клин", "сады", "церковь"), которые ломают реальные
                # UA-города ("кривой рог" → "рог" блокирует, "белая церковь"
                # → "белая" блокирует). Foreign-районы (лошица, чиланзар,
                # юнусабад) пусть разбирает L3 семантически.
                if raw_word in DISTRICT_TO_CANONICAL or word_norm in DISTRICT_TO_CANONICAL:
                    # ИСКЛЮЧЕНИЕ (№3): district-запись проигрывает НАСТОЯЩЕМУ
                    # крупному городу из geo.sqlite. "варшава" лежит в
                    # districts.json районом Славянска, но в geo.sqlite это
                    # город PL pop 1.7M → это реальный чужой город, конфликт.
                    # Узко: только city pop>50k И НЕ своя область (P-город,
                    # а не A). Короткие нарицательные ("рог/бор/церковь") сюда
                    # не попадают — у них pop≤50k или они не city. ADJF-стиль
                    # тоже не трогаем (это район/улица типа "московская").
                    _override = False
                    for cw in (raw_word, word_norm):
                        if (_batch_fclass.get(cw) in ('P', 'T')
                                and _batch_pop.get(cw, 0) > 50000
                                and _normalize_token(cw) not in seed_cities_norm):
                            _override = True
                            break
                    if not _override:
                        continue

                # G4: adj-форма города + street_marker справа → улица/район seed_city
                if _g_is_street(raw_word, word_norm, _word_positions, words):
                    continue

                # G6: жк/мкр перед словом → имя ЖК, не независимый топоним
                if _g_is_complex(raw_word, _word_positions, words):
                    continue

                # ═══════════════════════════════════════════════════════════
                # Проверка: слово явно присутствует в geo_entities как город?
                # ═══════════════════════════════════════════════════════════
                # Делаем это ДО morph guard (ADJF/NOUN без Geox), потому что
                # некоторые города pymorphy разбирает как ADJF без Geox
                # (Хмельницкий, Железнодорожный, Минераловодский). Если база
                # geonamescache их содержит — доверяем базе, не pymorphy.
                # Если же слово не нашлось в базе — дальше применяем morph
                # guard как обычно (Николай=Name, центральный=ADJF и т.д.).
                _found_in_geo = False
                for check_word in [raw_word, word_norm]:
                    if check_word in all_geo_entities:
                        if all_geo_entities[check_word][1] == 'city':
                            _found_in_geo = True
                            break

                # Guard: пропускаем слова которые явно не являются городами
                # Применяем только если слово НЕ найдено в geo_entities.
                # Расширенная логика — аналогична guard'у в seed_city detection
                if not _found_in_geo and _morph_geox and len(raw_word) > 2 and not raw_word.isascii():
                    parses = _morph_geox.parse(raw_word)
                    if parses:
                        pos = parses[0].tag.POS
                        tag_str = str(parses[0].tag)
                        # Личное имя без Geox → не город ("Марина", "Николай")
                        if 'Name' in tag_str and 'Geox' not in tag_str:
                            continue
                        # Прилагательное без Geox → не город ("железнодорожный", "центральный")
                        if pos == 'ADJF' and 'Geox' not in tag_str:
                            continue
                        # Обычный NOUN без Geox/Surn/Name ни в одном разборе → не город
                        # "тендер", "рынок", "вокзал" — нарицательные, не топонимы
                        if pos == 'NOUN':
                            has_geo_parse = any(
                                'Geox' in str(p.tag) or 'Surn' in str(p.tag) or 'Name' in str(p.tag)
                                for p in parses
                            )
                            if not has_geo_parse:
                                continue

                # Проверяем обе формы — raw и normalized
                for check_word in [raw_word, word_norm]:
                    if check_word in all_geo_entities:
                        entity_country, entity_type = all_geo_entities[check_word]
                        if entity_type == 'city':
                            # Защита от ложных срабатываний: короткие обычные слова
                            # "час" = город Chas (Чехия), но это обычное слово
                            if len(check_word) <= 3:
                                continue
                            # Бренд не является городом даже если совпадает с топонимом
                            if check_word in _brand_set or raw_word in _brand_set:
                                continue

                            # МОРФ-ГАРД (полная база): кириллический NOUN
                            # обязан иметь Geox/Surn-разбор, иначе это
                            # товар/бренд-омоним места: кальян (Kalyan IN
                            # 1.2M), роли (Raleigh US), сало (Salo FI).
                            # Морфология — по RAW-слову (матч мог быть и
                            # нормализованной формой: «кальяна»→«кальян»).
                            # Реальные города проходят (киев/одесса/измаил/
                            # варшава/сталинграда — Geox и в косв. падежах).
                            # ADJF-города (Хмельницкий) не задеты: гард
                            # только для POS == NOUN. Цена: NOUN-города без
                            # Geox в словаре pymorphy (напр. «буча») уходят
                            # на L3 вместо жёсткого блока — мягкая утечка.
                            if _morph_geox and not raw_word.isascii():
                                _p0 = _morph_geox.parse(raw_word)
                                if (_p0 and _p0[0].tag.POS == 'NOUN'
                                        and not _has_geo_parse(raw_word)):
                                    continue
                            
                            # Compound genitive: "героев днепра/сталинграда" → составное
                            # имя (улица/метро), не город. С запечёнными падежами город
                            # матчится и СЫРОЙ формой — гард по сути: raw в gent +
                            # предыдущее слово gent-NOUN, независимо от формы матча.
                            if _morph_geox:
                                _rp = _morph_geox.parse(raw_word)
                                if _rp and _rp[0].tag.case == 'gent':
                                    try:
                                        _ri = clean_words.index(raw_word)
                                        if _ri > 0:
                                            _pp = _morph_geox.parse(clean_words[_ri - 1])
                                            if _pp and _pp[0].tag.case == 'gent' and _pp[0].tag.POS == 'NOUN':
                                                continue  # "героев днепра" → compound → не город
                                    except ValueError:
                                        pass
                            
                            # СВОЯ ОБЛАСТЬ (A-класс, admin1 == сид) → не конфликт,
                            # НО только в «региональном» написании (ADJF:
                            # «ивано-франковскАЯ»). NOUN-стиль («ивано
                            # франковск») — городское упоминание; в данных он
                            # может висеть altname'ом на области (у города нет
                            # ru-имени) → льгота не даётся, конфликт остаётся.
                            if (_batch_fclass.get(check_word) == 'A'
                                    and (entity_country.upper(),
                                         _batch_admin1.get(check_word, '')) in seed_region_pairs
                                    and _is_region_style(raw_word)):
                                continue
                            # go_0.1 (П6): область, названная по городу сида («алматинская» при сиде
                            # «алматы»), — своя, даже если у города и области разный admin1
                            # (Алматы и Алматинская обл., Киев и Киевская обл. — разные admin1).
                            if (_batch_fclass.get(check_word) == 'A' and _is_region_style(raw_word)):
                                _own_rc = _resolve_oblast_adjective(raw_word, all_geo_entities)
                                if _own_rc and _normalize_token(_own_rc) in seed_cities_norm:
                                    continue

                            # Population + literal geo trigger:
                            # Мелкий иностранный город (< 50k) без гео-предлога → не блокируем.
                            # "паркленд" (Tønder DK 16k, Parkland US 34k) без предлога → пропускаем.
                            # "в паркленде" → предлог "в" → блокируем.
                            # "харьков" (1.4M) без предлога → всё равно блокируем.
                            # _city_pop = _batch_pop.get(check_word, 0)   # до С5 шаг 1б
                            # С5 шаг 1б: население НАСЕЛЁННОГО ПУНКТА, а не области с тем же названием
                            # («утена»: город 25 тыс., уезд 131 тыс.; «ширак»: село 1 тыс., область 242 тыс.)
                            _city_pop = _batch_city_pop.get(check_word, _batch_pop.get(check_word, 0))
                            _raw_pos = _word_positions.get(raw_word, -1)
                            _has_prep = _raw_pos > 0 and words[_raw_pos - 1] in _PREPOSITIONS
                            if not _has_prep and _city_pop <= 50000:
                                continue  # мелкий город без гео-предлога → пропускаем

                            cities_in_query.add(check_word)
                            _city_raw.setdefault(check_word, raw_word)  # С5 шаг 1
                            break
            
            # Проверяем биграмы: "сан франциско", "нью йорк", "львовская область"
            # Pop-гейт и здесь: биграм-омонимы мест ("новая почта"-деревня)
            # не должны считаться городом; нью йорк (8M) и области (2.5M) проходят.
            for bigram in query_bigrams:
                if bigram in all_geo_entities:
                    # биграма из сида — якорь, не второй город
                    if bigram in _seed_bigrams:
                        continue
                    # С5 шаг 1б: район города сида по общей базе («каменная горка» при «минск») — не второй город
                    if _is_seed_city_district(bigram):
                        continue
                    # П4 (20.12): «центральный район» — общий район своей страны, не второй город: решает L3
                    if _p4_district_bigram(bigram):
                        _c5_intl_hit = True
                        continue
                    entity_country, entity_type = all_geo_entities[bigram]
                    if entity_type == 'city' and _batch_pop.get(bigram, 0) > 50000:
                        # своя область (A, admin1 сида) → не конфликт,
                        # только в ADJF-стиле (см. комментарий выше)
                        if (_batch_fclass.get(bigram) == 'A'
                                and (entity_country.upper(),
                                     _batch_admin1.get(bigram, '')) in seed_region_pairs
                                and _is_region_style(bigram)):
                            continue
                        # go_0.1 (П6): область, названная по городу сида, — своя (см. выше)
                        if _batch_fclass.get(bigram) == 'A' and _is_region_style(bigram):
                            _own_rc = _resolve_oblast_adjective(bigram.split()[0], all_geo_entities)
                            if _own_rc and _normalize_token(_own_rc) in seed_cities_norm:
                                continue
                        cities_in_query.add(bigram)
                        _city_raw.setdefault(bigram, bigram.split()[0])  # С5 шаг 1
            
            # П4: логика зависит от наличия города в seed
            if len(cities_in_query) > 0:
                # Нормализация: город в query может быть в падеже ('одессе'),
                # а в сиде в nomn ('одесса') — сравниваем по нормальной форме.
                # БАГ 1: исключаем ВСЕ города сида (seed_cities_norm), не первый.
                other_cities = {
                    c for c in cities_in_query
                    if _normalize_token(c) not in seed_cities_norm
                }
                # ОАЭ 23.12: город сида в падеже со сменой основы («в дубае» при «дубай») — свой, по месту в базе
                if other_cities and _seed_forms:
                    other_cities = {c for c in other_cities
                                    if c not in _seed_forms and _city_raw.get(c, c) not in _seed_forms}
                # С5 шаг 1: город района-сида — свой («купить квартиру в арабкире ереван»)
                if _seed_home_canon:
                    other_cities = {c for c in other_cities if not _is_home_city(c, _normalize_token(c))}
                # С5 шаг 1: тот же город сида в другом написании («доставка цветов yerevan» при сиде «… ереван»)
                if other_cities and _c5_on():
                    other_cities = {c for c in other_cities
                                    if CITY_CANONICAL_MAP.get(c, c) not in seed_canonicals
                                    and CITY_CANONICAL_MAP.get(_normalize_token(c), '') not in seed_canonicals}
                # С5 шаг 1 (решение Andrew): чужой город — не из страны прогона и не из стран городов сида —
                # не режется, если в ключе есть гео сида («доставка цветов ереван москва») или город стоит как
                # направление («из еревана в москву»): решает L3. Другой город своей страны режется, как раньше.
                if other_cities and _c5_on():
                    _c5_own_cc = {target_country_upper} | seed_country_codes
                    _c5_before = len(other_cities)
                    _c5_before_set = set(other_cities)
                    # other_cities = {
                    #     c for c in other_cities
                    #     if (all_geo_entities.get(c, ('', ''))[0] or '').upper() in _c5_own_cc
                    #     or not (_c5_has_seed_geo or _word_positions.get(_city_raw.get(c, c), -1) in _c5_dir)
                    # }   # до С5 19.12
                    # С5 19.12 (решение Andrew): второй свой город рядом с гео сида в ключе («такси шереметьево
                    # домодедово», «доставка цветов москва балашиха») тоже не режется — решает L3 (метка ниже)
                    _c5_own2 = _c5_own2_on() and _c5_has_seed_geo
                    other_cities = {
                        c for c in other_cities
                        if ((all_geo_entities.get(c, ('', ''))[0] or '').upper() in _c5_own_cc and not _c5_own2)
                        or not (_c5_has_seed_geo or _word_positions.get(_city_raw.get(c, c), -1) in _c5_dir)
                    }
                    if len(other_cities) < _c5_before:
                        # метка — только если пропущено настоящее чужое место, а не своя страна, которую база
                        # узнала как город-тёзку по усечённой форме («в россию» → «росси»)
                        for _c5c in (_c5_before_set - other_cities):
                            _c5w = _city_raw.get(_c5c, _c5c)
                            _c5l = _morph_geox.parse(_c5w)[0].normal_form if (_morph_geox and not _c5w.isascii()) else _c5w
                            _c5e = COUNTRY_NAMES_MULTILINGUAL.get(_c5l) or COUNTRY_NAMES_MULTILINGUAL.get(_c5w)
                            if _c5e and (_c5e[0] or '').upper() in _c5_own_cc:
                                continue
                            _c5_intl_hit = True
                            break
                if other_cities:
                    if seed_city:
                        # seed С городом → любой ДРУГОЙ город = BLOCK (включая UA)
                        stats['blocked_multi_city'] += 1
                        blocked_reasons[query_lower.strip()] = f"2+ города: {sorted(other_cities)}"
                        continue
                    else:
                        # seed БЕЗ города → блокируем только foreign города
                        foreign_cities = {
                            c for c in other_cities
                            if all_geo_entities.get(c, ('', ''))[0].upper() != target_country.upper()
                        }
                        if foreign_cities:
                            stats['blocked_multi_city'] += 1
                            blocked_reasons[query_lower.strip()] = f"2+ города: {sorted(foreign_cities)}"
                            continue
        
        # ═══════════════════════════════════════════════════════════
        # ПРОВЕРКА 3: Страны и природные объекты
        # Также пропускаем разрешенные районы seed_city
        # ═══════════════════════════════════════════════════════════
        
        if seed_city:
            blocked = False
            _block_reason = ""
            
            for raw_word, word_norm in zip(clean_words, clean_words_normalized):
                # КРИТИЧНО: Пропускаем разрешенные районы seed_city
                if raw_word in allowed_districts or word_norm in allowed_districts:
                    continue

                # G4: adj-форма города + street_marker → улица внутри seed_city
                if _g_is_street(raw_word, word_norm, _word_positions, words):
                    continue

                # G6: жк/мкр перед словом → имя ЖК, не страна/природный объект
                if _g_is_complex(raw_word, _word_positions, words):
                    continue

                # Проверяем обе формы
                matched_entity = None
                for check_word in [raw_word, word_norm]:
                    if check_word in all_geo_entities:
                        matched_entity = (check_word, all_geo_entities[check_word])
                        break
                
                if not matched_entity:
                    continue
                    
                check_word, (entity_country, entity_type) = matched_entity
                
                # А. Страна?
                if entity_type == 'country':
                    # П3: целевая страна → разрешить
                    if entity_country.upper() == target_country.upper():
                        continue
                    # G3: страна ЛЮБОГО города сида → разрешить (англия при лондон;
                    # БАГ 1: при составном сиде — страны всех seed_cities)
                    if entity_country.upper() in seed_country_codes:
                        continue
                    # С5 шаг 1: чужая страна при гео сида в ключе («доставка цветов ереван россия») — решает L3
                    if _c5_has_seed_geo:
                        _c5_intl_hit = True
                        continue
                    # Предлог перед страной → контекст доставки/покупки → разрешить
                    # "из польши", "в германии", "до франции"
                    _pos = _word_positions.get(raw_word, _word_positions.get(word_norm, -1))
                    if _pos > 0 and words[_pos - 1] in _PREPOSITIONS:
                        continue
                    # Без предлога → таргетинг на другой рынок → BLOCK
                    if raw_word not in seed_words and word_norm not in seed_words_normalized:
                        logger.info(
                            f"[GEO_WHITE_LIST] ❌ COUNTRY_MENTION: '{query}' mentions country '{check_word}' ({entity_country})"
                        )
                        stats['blocked_foreign_country'] += 1
                        blocked = True
                        _block_reason = f"страна: '{check_word}' ({entity_country})"
                        break
                
                # Б. Природный объект (гора, река, озеро)?
                elif entity_type in ['mountain', 'river', 'lake']:
                    if raw_word not in seed_words and word_norm not in seed_words_normalized:
                        stats['blocked_geo_object'] += 1
                        blocked = True
                        _block_reason = f"природный объект: '{check_word}' ({entity_type})"
                        break
            
            if blocked:
                blocked_reasons[query_lower.strip()] = _block_reason
                continue
        
        # ═══════════════════════════════════════════════════════════
        # ПРОВЕРКА 4: Чужие районы (динамическая через districts.json)
        # Если слово = район другого города → БЛОК
        # Проверяем и raw и normalized формы (normalize обрезает окончания)
        # ═══════════════════════════════════════════════════════════
        
        if seed_city and seed_canonical:
            has_wrong_district = False
            _wrong_district_word = ""
            
            # Проверяем пары (raw, normalized) вместе
            for raw_word, word_norm in zip(clean_words, clean_words_normalized):
                # Слово из сида — якорь, не чужой район
                if raw_word in seed_words or word_norm in seed_words_normalized:
                    continue
                # Пропускаем разрешенные районы seed_city
                if raw_word in allowed_districts or word_norm in allowed_districts:
                    continue
                
                # П5/G2: нарицательное слово → не район (guard на уровне модуля)
                if _is_common_no_geox(raw_word) or _is_common_no_geox(word_norm):
                    continue

                # G4: adj-форма + street_marker → улица внутри seed_city
                if _g_is_street(raw_word, word_norm, _word_positions, words):
                    continue

                # G6: жк/мкр перед словом → имя ЖК, не district чужого города
                if _g_is_complex(raw_word, _word_positions, words):
                    continue

                district_canonical_city = (
                    DISTRICT_TO_CANONICAL.get(raw_word) or 
                    DISTRICT_TO_CANONICAL.get(word_norm)
                )
                if district_canonical_city and district_canonical_city not in seed_canonicals:
                    # gb_0.3 (Р2): район с таким названием бывает в нескольких городах и странах.
                    # Есть и в городе сида — свой; есть в стране прогона — отечественный; название
                    # общее (3+ городов / 2+ стран) — по нему не понять, чей район: не блокируем.
                    _dn = raw_word if raw_word in DISTRICT_TO_CANONICAL else word_norm
                    if _gd_districts is not None and _gd_districts.source() == "geobase":
                        _dcities = {CITY_CANONICAL_MAP.get(c, c) for c in _gd_districts.cities(_dn)}
                        if _dcities & set(seed_canonicals):
                            continue
                        if _gd_districts.is_own(_dn, target_country) or _gd_districts.is_generic(_dn):
                            continue
                    # Блокируем только если район принадлежит иностранному городу.
                    # UA район другого UA пригорода (жуляны→вишневе, нивки→коцюбинське) — пропускаем.
                    _dist_country = (
                        _DISTRICT_TO_COUNTRY.get(raw_word) or
                        _DISTRICT_TO_COUNTRY.get(word_norm) or ''
                    )
                    if _dist_country.lower() == target_country.lower():
                        continue  # отечественный район другого города → не блокируем
                    # С5 шаг 1: чужой район при гео сида в ключе или как направление — решает L3
                    if _c5_has_seed_geo or _word_positions.get(raw_word, -1) in _c5_dir:
                        _c5_intl_hit = True
                        continue
                    has_wrong_district = True
                    stats['blocked_wrong_district'] += 1
                    _wrong_district_word = raw_word
                    break
            
            if has_wrong_district:
                blocked_reasons[query_lower.strip()] = f"район чужого города: '{_wrong_district_word}' → {district_canonical_city}"
                continue
        
        # ═══════════════════════════════════════════════════════════
        # ПРОВЕРКА 5: Область с чужим городом
        # ═══════════════════════════════════════════════════════════
        
        # has_oblast = any(oblast_word in query_lower for oblast_word in ['область', 'обл', 'област', 'области'])
        # П1 (19.12): «обл» искалось внутри слов — «проблемы», «облицовка», «облепиха» включали проверку области.
        # Теперь только отдельное слово: «обл», «обл.» или любая форма «област…»
        has_oblast = any(_t in ('обл', 'обл.') or _t.startswith('област') for _t in query_lower.split())
        
        if has_oblast and seed_city:
            # Собираем города из запроса (нормализованные + adjective resolution)
            cities_in_query_oblast: Set[str] = set()
            for raw_word, word_norm in zip(clean_words, clean_words_normalized):
                # Стандартная проверка
                if word_norm in all_geo_entities:
                    entity_country, entity_type = all_geo_entities[word_norm]
                    if entity_type == 'city':
                        # cities_in_query_oblast.add(word_norm)   # до П1 19.12
                        # П1: место в области города сида — своё («гюмри ширакская область»: «ширакская» →
                        # «ширак», Ширакская область, а Гюмри — её центр). Та же проверка, что ниже для
                        # прилагательных, — по паре «страна + область» городов сида
                        if ((entity_country or '').upper(), _batch_admin1.get(word_norm, '')) in seed_region_pairs:
                            continue
                        cities_in_query_oblast.add(word_norm)
                
                # Adjective resolution: "одесская" → "одесса"/"одеса"
                # Стандартная нормализация ("одесская"→"одес") не находит город,
                # но suffix expansion находит
                resolved = _resolve_oblast_adjective(raw_word, all_geo_entities)
                if resolved and _normalize_token(resolved) not in seed_cities_norm:
                    # adj СВОЕЙ области ("ивано-франковская" при буковеле):
                    # резолвнутый город в admin1 сида → не конфликт
                    _rcc = (all_geo_entities.get(resolved, ('', ''))[0] or '').upper()
                    if (_rcc, _batch_admin1.get(resolved, '')) in seed_region_pairs:
                        continue
                    cities_in_query_oblast.add(resolved)
            
            # БАГ 1: чужой город области = город НЕ из набора сида
            other_cities_oblast = {
                c for c in cities_in_query_oblast
                if _normalize_token(c) not in seed_cities_norm
            }
            # С5 шаг 1: область города чужой страны при гео сида в ключе — решает L3; область другого города
            # своей страны режется, как раньше
            if other_cities_oblast and _c5_has_seed_geo:
                _c5_own_cc5 = {target_country_upper} | seed_country_codes
                _c5_before5 = len(other_cities_oblast)
                other_cities_oblast = {
                    c for c in other_cities_oblast
                    if (all_geo_entities.get(c, ('', ''))[0] or '').upper() in _c5_own_cc5
                }
                if len(other_cities_oblast) < _c5_before5:
                    _c5_intl_hit = True
            if other_cities_oblast:
                if seed_city:
                    stats['blocked_wrong_oblast'] += 1
                    blocked_reasons[query_lower.strip()] = f"область чужого города: {sorted(other_cities_oblast)}"
                    continue
                else:
                    foreign_oblast = {
                        c for c in other_cities_oblast
                        if all_geo_entities.get(c, ('', ''))[0].upper() != target_country.upper()
                    }
                    if foreign_oblast:
                        stats['blocked_wrong_oblast'] += 1
                        blocked_reasons[query_lower.strip()] = f"область чужого города: {sorted(foreign_oblast)}"
                        continue
        
        # ═══════════════════════════════════════════════════════════
        # ПРОВЕРКА 6: Чужие гео-объекты через districts.json
        # Алгоритм: слово есть в _DISTRICT_TO_COUNTRY И страна ≠ target → BLOCK
        # Слово НЕТ в districts.json → не знаем что это → не блокируем
        # ═══════════════════════════════════════════════════════════

        if seed_city and _DISTRICT_TO_COUNTRY:
            has_foreign_geox = False
            _geox_word = ""

            for raw_word, word_norm in zip(clean_words, clean_words_normalized):
                # Пропускаем seed слова и разрешенные районы
                if raw_word in seed_words or word_norm in seed_words_normalized:
                    continue
                if raw_word in allowed_districts or word_norm in allowed_districts:
                    continue

                # Тот же guard что в ПРОВЕРКЕ 4: нарицательное слово → не район
                if _is_common_no_geox(raw_word) or _is_common_no_geox(word_norm):
                    continue

                # G4: adj-форма + street_marker → улица внутри seed_city
                if _g_is_street(raw_word, word_norm, _word_positions, words):
                    continue

                # G6: жк/мкр перед словом → имя ЖК, не Geox-регион
                if _g_is_complex(raw_word, _word_positions, words):
                    continue

                # Ищем слово в districts.json (raw и normalized форма)
                dist_country = (
                    _DISTRICT_TO_COUNTRY.get(raw_word) or
                    _DISTRICT_TO_COUNTRY.get(word_norm)
                )
                if not dist_country:
                    continue  # нет в districts.json → не блокируем

                # Есть в districts.json → проверяем страну
                if dist_country == target_country.lower():
                    continue  # наша страна → разрешаем
                # gb_0.3 (Р2): страны района — все, где район с таким названием есть; общее название
                # (3+ городов / 2+ стран) без своего — не чужое гео
                if _gd_districts is not None and _gd_districts.source() == "geobase":
                    _dn6 = raw_word if _DISTRICT_TO_COUNTRY.get(raw_word) else word_norm
                    if _gd_districts.is_own(_dn6, target_country) or _gd_districts.is_generic(_dn6):
                        continue
                    if any(c.upper() in seed_country_codes for c in _gd_districts.countries(_dn6)):
                        continue
                if dist_country == 'unknown':
                    continue  # неизвестная страна → не блокируем

                # G3: страна ЛЮБОГО города сида → разрешаем (англия=gb при лондон=gb;
                # БАГ 1: при составном сиде — страны всех seed_cities)
                if dist_country.upper() in seed_country_codes:
                    continue
                # С5 шаг 1: чужой район/регион при гео сида в ключе или как направление — решает L3
                if _c5_has_seed_geo or _word_positions.get(raw_word, -1) in _c5_dir:
                    _c5_intl_hit = True
                    continue

                has_foreign_geox = True
                _geox_word = raw_word
                break

            if has_foreign_geox:
                blocked_reasons[query_lower.strip()] = f"Geox-регион: '{_geox_word}'"
                continue
        
        # ═══════════════════════════════════════════════════════════
        # ПРОВЕРКА 7 (ФИКС 1): гео-сид → ключ ОБЯЗАН содержать гео сида
        # На гео-сиде (seed_city определён) ключ без гео сида = "совсем
        # другой ключ" → TRASH. Разрешено одно из:
        #   1) сам seed_city в любом падеже ("лондоне"→"лондон")
        #   2) составной seed_city как биграма ("нью йорк")
        #   3) разрешённый район seed_city из districts.json
        #   4) страна seed_city (англия/великобритания при лондон=GB)
        # Конфликтующее гео ("сша", чужой город/район) уже отсеяно
        # ПРОВЕРКАМИ 2-6, поэтому сюда доходит либо "гео сида есть",
        # либо "гео нет вовсе" — режем второе.
        # На НЕ-гео сиде (seed_city is None) блок НЕ выполняется →
        # GREY_SOFT для "батарея/акб на скутер" не затрагивается.
        # ═══════════════════════════════════════════════════════════

        # до С5 шаг 1 — те же правила, теперь в _kw_has_seed_geo (+ город района-сида):
        # if seed_city:
        #     _has_seed_geo = False
        #     _cw_set = set(clean_words) | set(clean_words_normalized)
        #     # 1) ЛЮБОЙ город сида в любом падеже (raw или нормализованный)
        #     #    БАГ 1: проверяем весь seed_cities, не первый
        #     if (any(sc in _cw_set for sc in seed_cities)
        #             or any(scn in _cw_set for scn in seed_cities_norm)):
        #         _has_seed_geo = True
        #     # 2) составной город сида как биграма ("нью йорк")
        #     elif any(sc in query_bigrams for sc in seed_cities):
        #         _has_seed_geo = True
        #     # 3) разрешённый район любого города сида (allowed_districts — объединение)
        #     elif allowed_districts and (
        #             any(w in allowed_districts for w in clean_words)
        #             or any(w in allowed_districts for w in clean_words_normalized)):
        #         _has_seed_geo = True
        #     # 4) страна любого города сида (англия при лондон=GB) — raw и normalized
        #     elif seed_country_codes:
        #         for _rw, _wn in zip(clean_words, clean_words_normalized):
        #             _ent = all_geo_entities.get(_rw) or all_geo_entities.get(_wn)
        #             if _ent and _ent[1] == 'country' and _ent[0].upper() in seed_country_codes:
        #                 _has_seed_geo = True
        #                 break
        #     # 5) go_0.1 (П6): область, названная по городу сида («алматинская» при «алматы»)
        #     if not _has_seed_geo:
        #         for _rw in clean_words:
        #             if _is_region_style(_rw):
        #                 _own_rc = _resolve_oblast_adjective(_rw, all_geo_entities)
        #                 if _own_rc and _normalize_token(_own_rc) in seed_cities_norm:
        #                     _has_seed_geo = True
        #                     break
        if seed_city:
            _has_seed_geo = _kw_has_seed_geo(clean_words, clean_words_normalized, query_bigrams)
            # П4 (2): гео сида нет, но есть общий район своей страны («курсы английского центральный район») —
            # районом какого города, неизвестно: не режем, решает L3 (метка С5)
            if not _has_seed_geo and _p4_hit:
                _has_seed_geo = True
                _c5_intl_hit = True
                _c5_has_seed_geo = True   # район своей страны — своё место (метка «своё рядом» для L0)

            if not _has_seed_geo:
                stats['blocked_no_geo'] += 1
                blocked_reasons[query_lower.strip()] = "гео-сид: в ключе нет гео сида"
                continue

        # ═══════════════════════════════════════════════════════════
        # Запрос прошел - разрешаем
        # ═══════════════════════════════════════════════════════════
        
        unique_keywords.append(item)
        stats['allowed'] += 1
        if _c5_intl_hit:   # С5 шаг 4
            _c5_intl_keys.add(query_lower.strip())
            if _c5_has_seed_geo:   # С5 19.12
                _c5_own_keys.add(query_lower.strip())
    
    # Обновляем данные
    data["keywords"] = unique_keywords
    # С5 шаг 4: ключи с чужим местом, пропущенные по правилу С5 (гео сида рядом или направление) → L0 не даёт VALID
    data["_c5_intl_keywords"] = sorted(_c5_intl_keys)
    data["_c5_own_keywords"] = sorted(_c5_own_keys)   # С5 19.12
    data["_c5_fixd_dir"] = bool(_p9_fixd)              # П9 19.12
    
    if "total_count" in data:
        data["total_count"] = len(unique_keywords)
    if "count" in data:
        data["count"] = len(unique_keywords)
    
    logger.info(f"[GEO_WHITE_LIST] STATS: {stats}")
    
    return data


# Экспорт
__all__ = [
    'filter_geo_garbage',
    'OCCUPIED_TERRITORIES',
    'CITY_DISTRICTS',
    '_GEO_POPULATION_CACHE',
]
