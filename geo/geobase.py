"""Общая гео-база (gb_0.2): единый источник географии для фильтров.

База собирается сервером из дампов GeoNames (ops/geobase_build.sh → geo/geobase_build.py)
в /var/data/geobase.sqlite (путь — переменная GEOBASE_PATH). Здесь — чтение базы и «виды»
в тех структурах, которые фильтры уже используют, чтобы переход шёл по одному фильтру.

Ключи названий в базе — нижний регистр с вариантами (ё и е, дефис и пробел, без апострофа),
как было в индексе батч-фильтра: сырое слово запроса ищется напрямую.

Откат: GEOBASE_OFF=1 (или отсутствие файла базы) — фильтры строят данные по-старому.
"""
import logging
import os
import sqlite3
import threading
from typing import Dict, FrozenSet, Iterable, List, Set, Tuple

logger = logging.getLogger("geobase")

GEOBASE_PATH = os.environ.get("GEOBASE_PATH", "/var/data/geobase.sqlite")

# Части населённых пунктов (районы) не считаются городами: у них своё правило (задача Р2).
_CITY_EXCLUDE_FCODES = ("PPLX",)


def enabled() -> bool:
    return os.environ.get("GEOBASE_OFF", "").strip() != "1" and os.path.exists(GEOBASE_PATH)


def connect() -> sqlite3.Connection:
    con = sqlite3.connect(f"file:{GEOBASE_PATH}?mode=ro&immutable=1", uri=True, check_same_thread=False)
    con.execute("PRAGMA mmap_size=2147483648")
    return con


def meta() -> Dict[str, str]:
    try:
        con = connect()
        try:
            return dict(con.execute("SELECT k, v FROM meta").fetchall())
        finally:
            con.close()
    except Exception as e:  # noqa: BLE001
        return {"error": str(e)}


def _alpha_ok(key: str) -> bool:
    """Как у прежних индексов: только латиница/кириллица, от 3 до 50 символов, есть буква."""
    if not (3 <= len(key) <= 50):
        return False
    has_alpha = False
    for ch in key:
        if ch.isalpha():
            has_alpha = True
            o = ord(ch)
            if not (o < 0x80 or 0x0400 <= o <= 0x04FF):
                return False
        elif ch not in " -'0123456789":
            return False
    return has_alpha


_city_index_cache = None
_weak_city_cache = None
# gb_0.7 (2026-12-13, по повтору t10): кириллическое название места вне русскоязычной зоны, которое есть
# в базе только на одном языке (почти всегда — русская транслитерация, добавленная в GeoNames ботом:
# «прадо», «чиа», «турбо» в Колумбии, «калифорния», «малибу», «дент» в США), — «слабое». По слабым
# названиям ключ не режется как чужой город (их не было в прежнем индексе из geonamescache, а совпадают
# они с моделями, брендами и словами: «тойота прадо», «семена чиа»). Известные города называются
# одинаково на нескольких кириллических языках («окленд», «вроцлав», «сиэтл») и остаются сильными.
# Места зоны — всегда сильные. Слабые названия годятся только как «своё гео» в своей стране.
_RU_ZONE = frozenset({"ua", "ru", "by", "kz", "uz", "kg", "tj", "tm", "az", "am", "ge", "md", "lt", "lv", "ee"})
_CYR_CHARS = frozenset("абвгдеёжзийклмнопрстуфхцчшщъыьэюяіїєґўқғүұңәөһ")


def _is_cyr(key: str) -> bool:
    return any(ch in _CYR_CHARS for ch in key)
_city_index_lock = threading.Lock()


def city_index(min_pop: int = 1000):
    """Индекс «название → страна крупнейшего места» для населённых пунктов от min_pop жителей
    (районы — PPLX — не входят). Один раз на процесс (кэш), общий для батч-фильтра и L0.

    Возвращает (winner, multi, best):
      winner[name]  — страна (нижний регистр) самого населённого места с этим названием
      multi[name]   — {страна: население крупнейшего места} только для названий из 2+ стран
      best[name]    — население самого крупного места
    """
    global _city_index_cache
    with _city_index_lock:
        if _city_index_cache is not None and _city_index_cache[0] == min_pop:
            return _city_index_cache[1]
        winner: Dict[str, str] = {}
        best: Dict[str, int] = {}
        multi: Dict[str, Dict[str, int]] = {}
        con = connect()
        try:
            ph = ",".join("?" * len(_CITY_EXCLUDE_FCODES))
            # cur = con.execute(                                                   # до gb_0.7
            #     f"SELECT n.key, p.cc, p.pop FROM place p JOIN name n ON n.gid = p.gid "
            #     f"WHERE p.fclass = 'P' AND p.pop >= ? AND p.fcode NOT IN ({ph})",
            #     (min_pop, *_CITY_EXCLUDE_FCODES))
            cur = con.execute(
                f"SELECT n.key, p.cc, p.pop, COUNT(DISTINCT n.lang) FROM place p JOIN name n ON n.gid = p.gid "
                f"WHERE p.fclass = 'P' AND p.pop >= ? AND p.fcode NOT IN ({ph}) GROUP BY n.key, n.gid",
                (min_pop, *_CITY_EXCLUDE_FCODES))
            weak: Dict[str, Dict[str, int]] = {}
            for key, cc, pop, n_lang in cur:
                if not cc or not _alpha_ok(key):
                    continue
                cc = cc.lower()
                pop = int(pop or 0)
                if n_lang < 2 and cc not in _RU_ZONE and _is_cyr(key):
                    w0 = weak.setdefault(key, {})
                    if pop > w0.get(cc, -1):
                        w0[cc] = pop
                    continue
                prev = winner.get(key)
                if prev is None:
                    winner[key] = cc
                    best[key] = pop
                    continue
                m = multi.get(key)
                if m is None and prev != cc:
                    m = multi[key] = {prev: best[key]}
                if m is not None and pop > m.get(cc, -1):
                    m[cc] = pop
                if pop > best[key]:
                    winner[key] = cc
                    best[key] = pop
        finally:
            con.close()
        res = (winner, multi, best)
        _city_index_cache = (min_pop, res)
        # слабые — только названия, которых нет среди сильных
        global _weak_city_cache
        _weak_city_cache = (min_pop, {k: v for k, v in weak.items() if k not in winner})
        logger.info("[GEOBASE] city_index(min_pop=%d): %d названий, из них в 2+ странах %d; слабых %d",
                    min_pop, len(winner), len(multi), len(_weak_city_cache[1]))
        return res


def weak_city_index(min_pop: int = 1000) -> Dict[str, Dict[str, int]]:
    """Слабые названия городов (см. _RU_ZONE выше): название → {страна: население}. Только для «своего гео»."""
    city_index(min_pop)
    return _weak_city_cache[1] if _weak_city_cache and _weak_city_cache[0] == min_pop else {}


def own_countries(name: str, winner: Dict[str, str], multi: Dict[str, Dict[str, int]],
                  zone: FrozenSet[str] = frozenset()) -> Set[str]:
    """Страны, для которых название — «свой» город, по тем же правилам, что в батч-фильтре:
      — страна самого крупного места (winner);
      — страна, где есть место с этим названием от 50 тыс. (FIX #B);
      — правило русскоязычной зоны (Р4, bpr_0.1/0.2): страна зоны, место от 30 тыс., самое крупное
        место — вне зоны, и в стране больше, чем в любой другой стране зоны.
    """
    w = winner.get(name)
    out: Set[str] = {w} if w else set()
    m = multi.get(name)
    if not m:
        return out
    for cc, p in m.items():
        if p >= 50000:
            out.add(cc)
    if zone and w and w not in zone:
        for cc, p in m.items():
            if cc in zone and p >= 30000:
                area_max = max((q for c, q in m.items() if c in zone and c != cc), default=0)
                if p > area_max:
                    out.add(cc)
    return out


def l0_geo_db(min_pop: int = 15000, zone: FrozenSet[str] = frozenset()) -> Dict[str, Set[str]]:
    """База городов для L0 (название → множество кодов стран ЗАГЛАВНЫМИ): названия мест от min_pop,
    в множестве — все страны, для которых название «свой» город по правилам батч-фильтра.
    Тогда L0 и батч-фильтр решают одинаково, а не по разным базам (С3)."""
    winner, multi, best = city_index(1000)
    db: Dict[str, Set[str]] = {}
    for name, w in winner.items():
        if best.get(name, 0) < min_pop:
            continue
        db[name] = {c.upper() for c in own_countries(name, winner, multi, zone)}
    return db


def lookup(keys: Iterable[str]) -> Dict[str, List[dict]]:
    """Все места по набору названий одним запросом: {ключ: [{gid, fclass, fcode, cc, pop, city, lang, flags}]}."""
    ks = sorted({k.lower().strip() for k in keys if k})
    out: Dict[str, List[dict]] = {}
    if not ks:
        return out
    con = connect()
    try:
        for i in range(0, len(ks), 700):
            chunk = ks[i:i + 700]
            ph = ",".join("?" * len(chunk))
            for key, gid, lang, flags, fclass, fcode, cc, pop, city in con.execute(
                    f"SELECT n.key, n.gid, n.lang, n.flags, p.fclass, p.fcode, p.cc, p.pop, p.city "
                    f"FROM name n JOIN place p ON p.gid = n.gid WHERE n.key IN ({ph})", chunk):
                out.setdefault(key, []).append({
                    "gid": gid, "lang": lang, "flags": flags, "fclass": fclass, "fcode": fcode,
                    "cc": (cc or "").lower(), "pop": int(pop or 0), "city": city})
    finally:
        con.close()
    return out

_region_cache = None


def region_index(fcodes: Tuple[str, ...] = ("ADM1",)) -> Dict[str, Dict[str, int]]:
    """Регионы первого уровня всех стран (штаты, провинции, области, земли): название → {страна: население}.
    Названия латиницей и кириллицей на всех языках базы, от 4 символов. Кэш на процесс.

    gb_0.9 (18.12): кириллическое название региона, которое есть в базе только на одном языке и не на русском,
    не считается названием региона этой страны, если так называется крупный город (от 15 тыс.) другой страны.
    Пример: «душанбе» записано в GeoNames и как таджикское название региона Бишкек (KG), поэтому в KG ключи
    с Душанбе проходили как свой регион. Название на нескольких языках («армавир» — регион в AM) остаётся.
    Откат: GEOBASE_REGION_WEAK=1 — без этого правила."""
    global _region_cache
    _drop_weak = os.environ.get("GEOBASE_REGION_WEAK", "").strip() != "1"
    # город-победитель по названию — до блокировки: city_index берёт ту же блокировку
    _cw, _cm, _cb = city_index(1000) if _drop_weak else ({}, {}, {})
    with _city_index_lock:
        if _region_cache is not None and _region_cache[0] == fcodes:
            return _region_cache[1]
        out: Dict[str, Dict[str, int]] = {}
        _langs: Dict[Tuple[str, str], Set[str]] = {}   # gb_0.9: (название, страна) → языки названия
        con = connect()
        try:
            ph = ",".join("?" * len(fcodes))
            # for key, cc, pop in con.execute(                                          # до gb_0.9
            #         f"SELECT n.key, p.cc, p.pop FROM place p JOIN name n ON n.gid = p.gid "
            #         f"WHERE p.fclass = 'A' AND p.fcode IN ({ph})", fcodes):
            for key, cc, pop, lang in con.execute(
                    f"SELECT n.key, p.cc, p.pop, n.lang FROM place p JOIN name n ON n.gid = p.gid "
                    f"WHERE p.fclass = 'A' AND p.fcode IN ({ph})", fcodes):
                if not cc or len(key) < 4 or not _alpha_ok(key):
                    continue
                cc = cc.lower()
                d = out.setdefault(key, {})
                pop = int(pop or 0)
                if pop > d.get(cc, -1):
                    d[cc] = pop
                if _drop_weak and _is_cyr(key):
                    _langs.setdefault((key, cc), set()).add(lang or "")
        finally:
            con.close()
        _n_weak = 0
        for (key, cc), ls in _langs.items():
            if len(ls) != 1 or "ru" in ls or "" in ls:
                continue
            w = _cw.get(key)
            if not w or w == cc or _cb.get(key, 0) < 15000:
                continue
            d = out.get(key)
            if d is not None and cc in d:
                del d[cc]
                _n_weak += 1
                if not d:
                    del out[key]
        _region_cache = (fcodes, out)
        logger.info("[GEOBASE] region_index(%s): %d названий; отсеяно слабых названий-тёзок чужих городов: %d",
                    ",".join(fcodes), len(out), _n_weak)
        return out


_country_name_cache: Dict[str, str] = {}
_SMALL_WORDS = {"и", "о", "на", "де", "да", "дель", "ла", "острова"}


def country_name_ru(cc: str) -> str:
    """Название страны по-русски из базы (для «Региона поиска» в промпте L3): основное русское название
    государства (PCL*), не историческое и не разговорное; '' — если в базе его нет. Слова с заглавной,
    кроме служебных: «Босния и Герцеговина», «Соединённые Штаты Америки»."""
    cc = (cc or "").upper().strip()
    if not cc:
        return ""
    if cc in _country_name_cache:
        return _country_name_cache[cc]
    best = ""
    try:
        con = connect()
        try:
            rows = con.execute(
                "SELECT n.key, n.flags FROM place p JOIN name n ON n.gid = p.gid "
                "WHERE p.cc = ? AND p.fclass = 'A' AND p.fcode LIKE 'PCL%' AND n.lang = 'ru' "
                "AND (n.flags & 12) = 0 ORDER BY p.pop DESC", (cc,)).fetchall()
        finally:
            con.close()
        # предпочтительное (флаг 1) и не краткое (флаг 2) — затем любое; среди вариантов — с «ё» и дефисом
        rows.sort(key=lambda r: (not (r[1] & 1), bool(r[1] & 2), "ё" not in r[0], -len(r[0])))
        if rows:
            words = rows[0][0].split(" ")
            best = " ".join(w if (i and w in _SMALL_WORDS) else w[:1].upper() + w[1:]
                            for i, w in enumerate(words))
    except Exception as e:  # noqa: BLE001
        logger.warning("[GEOBASE] country_name_ru(%s): %s", cc, e)
    _country_name_cache[cc] = best
    return best
