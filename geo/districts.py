"""Районы городов (gb_0.3, задачи Р2 и П7): у названия района — все страны и города, где он есть.

Раньше districts.json хранил у названия одну пару «город + страна»: «шевченковский» — только район
Новосибирска, поэтому в украинском прогоне «ремонт телефонов шевченковский район» резался как
чужой район, хотя такие районы есть в Киеве, Харькове, Запорожье, Полтаве и Днепре.

Источник — таблица district общей гео-базы (geo/geobase_build.py): записи districts.json и районы
GeoNames с привязкой к городу (части городов, районы и микрорайоны), с вариантами без родового слова
(«шевченковский район» ищется и как «шевченковский»). Нет базы (GEOBASE_OFF=1) — старый districts.json.

Правила для фильтров:
  countries(name)       — страны, где есть район с таким названием (нижний регистр);
  is_own(name, cc)      — такой район есть в стране прогона;
  is_generic(name)      — название «общее»: районы с ним есть в 3+ городах или в 2+ странах
                          («центральный», «ленинский», «шевченковский»); само по себе такое слово
                          не говорит, что ключ про чужой город;
  is_foreign(name, cc)  — район только в чужих странах и название не общее: тогда это чужое гео;
  cities(name)          — города (нормализованное английское имя GeoNames или имя из districts.json).
"""
import json
import logging
import os
import sqlite3
import threading
from functools import lru_cache
from typing import Dict, FrozenSet, Set

logger = logging.getLogger("geo.districts")

try:   # П3 (20.12): записи-числа и бренды/магазины районами не считаются
    from geo.district_junk import is_junk as _dj_is_junk
except Exception:  # noqa: BLE001
    def _dj_is_junk(_n):
        return False

_GENERIC_CITIES = 3      # районы с этим названием в 3+ городах — название общее
_GENERIC_COUNTRIES = 2   # или в 2+ странах

_lock = threading.Lock()
_loaded = False
_COUNTRIES: Dict[str, FrozenSet[str]] = {}
_GENERIC: Set[str] = set()
_SOURCE = ""
_FS_CACHE: Dict[str, FrozenSet[str]] = {}
_OLD_CITY: Dict[str, str] = {}   # только для запасного пути (districts.json)


def _fs(csv: str) -> FrozenSet[str]:
    """Общий frozenset на одинаковый набор стран — экономит память на миллионах записей."""
    fs = _FS_CACHE.get(csv)
    if fs is None:
        fs = frozenset(c for c in csv.split(",") if c and c != "unknown")
        _FS_CACHE[csv] = fs
    return fs


def _load():
    global _loaded, _SOURCE
    with _lock:
        if _loaded:
            return
        try:
            from geo import geobase
            if geobase.enabled():
                con = geobase.connect()
                try:
                    # Названия — те же, что в districts.json (их и спрашивают фильтры); страны и города —
                    # по всем источникам базы. Районы GeoNames с новыми названиями пока не добавляются,
                    # чтобы не расширять словарь гео-слов без отдельной проверки.
                    cur = con.execute(
                        "SELECT key, group_concat(DISTINCT cc), COUNT(DISTINCT COALESCE(city_gid, city_key)) "
                        "FROM district WHERE key IN (SELECT key FROM district WHERE src = 'districts.json') "
                        "GROUP BY key")
                    for key, ccs, ncity in cur:
                        if _dj_is_junk(key):   # П3 (20.12): число или бренд/магазин — не район
                            continue
                        fs = _fs(",".join(sorted(set((ccs or "").split(",")))))
                        if not fs:
                            continue
                        _COUNTRIES[key] = fs
                        if len(fs) >= _GENERIC_COUNTRIES or (ncity or 0) >= _GENERIC_CITIES:
                            _GENERIC.add(key)
                finally:
                    con.close()
                _SOURCE = "geobase"
        except Exception as e:  # noqa: BLE001
            logger.warning("[DISTRICTS] общая гео-база недоступна (%s) — districts.json", e)
            _COUNTRIES.clear()
            _GENERIC.clear()
        if not _COUNTRIES:
            path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "districts.json")
            try:
                with open(path, encoding="utf-8") as fh:
                    raw = json.load(fh)
                for name, info in raw.items():
                    if isinstance(info, dict) and not _dj_is_junk(name):   # П3 (20.12)
                        cc = (info.get("country") or "").lower()
                        if cc and cc != "unknown":
                            _COUNTRIES[name.lower()] = _fs(cc)
                            _OLD_CITY[name.lower()] = (info.get("city") or "").lower()
                _SOURCE = "districts.json"
            except Exception as e:  # noqa: BLE001
                logger.error("[DISTRICTS] districts.json не загружен: %s", e)
        _loaded = True
        logger.info("[DISTRICTS] %d названий районов (%s), общих %d", len(_COUNTRIES), _SOURCE, len(_GENERIC))


def source() -> str:
    _load()
    return _SOURCE


def countries(name: str) -> FrozenSet[str]:
    if not name:
        return frozenset()
    _load()
    return _COUNTRIES.get(name.lower(), frozenset())


def is_district(name: str) -> bool:
    return bool(countries(name))


def is_own(name: str, cc: str) -> bool:
    return (cc or "").lower() in countries(name)


def is_generic(name: str) -> bool:
    if not name:
        return False
    _load()
    return name.lower() in _GENERIC


def is_foreign(name: str, cc: str) -> bool:
    cs = countries(name)
    return bool(cs) and (cc or "").lower() not in cs and name.lower() not in _GENERIC


def primary_country(name: str, cc: str = "") -> str:
    """Одна страна для текста причины: своя, если район есть в стране прогона, иначе первая по алфавиту."""
    cs = countries(name)
    if not cs:
        return ""
    c = (cc or "").lower()
    return c if c in cs else sorted(cs)[0]


@lru_cache(maxsize=50000)
def cities(name: str) -> FrozenSet[str]:
    """Города, где есть район с таким названием (как записаны в базе: английское имя GeoNames
    в нижнем регистре или город из districts.json)."""
    if not name:
        return frozenset()
    _load()
    key = name.lower()
    if _SOURCE != "geobase":
        c = _OLD_CITY.get(key)
        return frozenset([c]) if c else frozenset()
    from geo import geobase
    con = geobase.connect()
    try:
        rows = con.execute(
            "SELECT DISTINCT COALESCE((SELECT lower(p.name) FROM place p WHERE p.gid = d.city_gid), d.city_key) "
            "FROM district d WHERE d.key = ?", (key,)).fetchall()
    finally:
        con.close()
    return frozenset(r[0] for r in rows if r[0])
