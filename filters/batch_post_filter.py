"""
Batch Post-Filter v7.9 - FUNDAMENTAL FIX: GEO DATABASE PRIORITY
Based on Gemini's recommendations for 187 countries support
"""

import os
import re
import logging
import time
from typing import List, Dict, Set, Tuple, Optional
from collections import Counter

from filters.function_detectors import _COUNTRIES as _FD_COUNTRIES  # bpf_p3: названия стран (рус.)
from filters._geo_context import (
    is_street_name_context as _g_is_street,
    street_with_number as _u1_street_num,     # У1 (20.12): улица по человеку с номером дома
    is_complex_name_context as _g_is_complex,
    direction_positions as _c5_direction_positions,  # С5 шаг 2 (2026-12-18)
    c5_on as _c5_on,
    compound_terms as _p18_compound_terms,  # П18 (18.12): «сплит система»
    c5_route_ff_on as _c5_route_ff_on,       # С5 19.12: маршрут между двумя чужими местами
    batch_fixd_dir as _p9_batch_fixd_dir,    # П9 19.12: пакет «куда» — «в баку» направление
)

logger = logging.getLogger("BatchPostFilter")

# gb_0.3 (Р2): районы — все страны и города по общей гео-базе (geo/districts.py)
try:
    from geo import districts as _gd_districts
except Exception:  # noqa: BLE001
    _gd_districts = None

# bpr_0.1 (2026-12-13, Р4): русскоязычная зона — страны русской версии. Задаётся языком версии,
# а не списком открытых стран: если в русскую версию добавится Франция, зона не меняется.
_RU_LANG_AREA = frozenset({'ua', 'ru', 'by', 'kz', 'uz', 'kg', 'tj', 'tm', 'az', 'am', 'ge', 'md',
                           'lt', 'lv', 'ee'})


class _DistrictView:
    """gb_0.3 (Р2): районы для батч-фильтра с учётом страны прогона.

    Раньше self.districts = {район: одна страна из districts.json}: «шевченковский» — только RU
    (Новосибирск), и в UA-прогоне «ремонт телефонов шевченковский район» резался как чужой район.
    Теперь страны района — все, где он есть (geo/districts.py, общая гео-база). Для фильтра это
    по-прежнему «район → страна», но страна зависит от прогона:
      — район есть в стране прогона → страна прогона (свой);
      — название общее (3+ городов / 2+ стран), своего нет → не район (не чужое гео);
      — иначе → чужая страна.
    Набор названий — прежний (districts.json); меняется только ответ о стране.
    Откат: GEOBASE_OFF=1 — geo/districts.py читает тот же districts.json, ответы прежние.
    """
    __slots__ = ("_raw", "cc")

    def __init__(self, raw):
        self._raw = raw or {}
        self.cc = ""

    def _country(self, name):
        if not name or name not in self._raw:
            return None
        cs = _gd_districts.countries(name)
        if not cs:
            old = self._raw.get(name)
            return old if old else None
        if self.cc in cs:
            return self.cc
        if _gd_districts.is_generic(name):
            return None
        return sorted(cs)[0]

    def get(self, name, default=None):
        c = self._country(name)
        return default if c is None else c

    def __getitem__(self, name):
        c = self._country(name)
        if c is None:
            raise KeyError(name)
        return c

    def __contains__(self, name):
        return self._country(name) is not None

    def keys(self):
        return self._raw.keys()

    def __len__(self):
        return len(self._raw)


class BatchPostFilter:
    def __init__(self, 
                 all_cities_global: Dict[str, str], 
                 forbidden_geo: Set[str], 
                 districts: Optional[Dict[str, str]] = None,
                 population_threshold: int = 5000,
                 population_cache: Dict[str, int] = None):
        self.forbidden_geo = forbidden_geo
        # self.districts = districts or {}  # до gb_0.3
        self.districts = districts or {}
        if _gd_districts is not None and _gd_districts.source() == "geobase":
            self.districts = _DistrictView(districts or {})
        self.population_threshold = population_threshold
        # population_cache: city_name → population, из _GEO_POPULATION_CACHE geo_garbage_filter
        # Используется в _is_real_city_not_brand для отсева мелких иностранных городов
        self.population_cache: Dict[str, int] = population_cache or {}
        
        self.city_abbreviations = self._get_city_abbreviations()
        self.regions = self._get_regions()
        self.countries = self._get_countries()
        self.manual_small_cities = self._get_manual_small_cities()
        
        self.ignored_words = {
            "дом", "мир", "бор", "нива", "балка", "луч", "спутник", "работа", "цена", "выезд",
            # FIX (priority restructure): омонимы частотных слов, случайно совпавшие с мелкими
            # городами в alt-names БД. "часа"→lemma "час"→Chas/IN/p=141k; "новые"→lemma
            # "новый"→Novyy/RU/p=6k. Без этих записей foreign-блок отсеивает валидные ключи
            # типа "доставка 24 часа", "новые санжары", "новый телефон".
            "час", "новый",
            # FIX (priority restructure, batch 2): омонимы тематических/частотных слов.
            # "роз"/"роза"→lemma "роза"→Roza/RU/p=14k (посёлок Челябинской обл) — флористический
            # термин, ловится в "13 роз доставка", "101 роза", "5 роз ціна" и т.д.
            # "белая"→Gudermes/RU/p=32k alt-name (мусорная запись geonames). Юниграмма "белая"
            # обрабатывается раньше биграммы "белая церковь"(UA/207k) и блокирует ключ
            # "белая церковь доставка цветов" до того как биграмма получит шанс пройти как target.
            "роза", "белая",
        }

        # FIX (task: FN cities): реальные города, которые pymorphy НЕ помечает Geox
        # и ошибочно классифицирует как нарицательные (is_omonym_common=True),
        # из-за чего foreign-блок их пропускает. Это НЕ хардкод-блокировка:
        # страна по-прежнему сравнивается с target (целина/RU блокируется при
        # target=UA, но проходит при target=RU). Список лишь отключает omonym-guard
        # для конкретных слов — корректирует пробел в словаре pymorphy.
        # целина/RU/11k, лазаревское/RU/30k, яровое/RU/21k, щучин/BY/15k.
        self._known_cities_not_omonym = {
            "целина", "лазаревское", "яровое", "щучин",
        }

        # Кэш на уровень одного filter_batch: (word, country) → bool
        # Сбрасывается при каждом вызове filter_batch.
        # Ключевая экономия: слово "купить" в 500 ключах → 1 вызов _find_in_country вместо 500.
        self._request_cache: dict = {}
        self._lemma_cache: dict = {}          # (word, lang) → str, персистентный
        self._word_features_cache: dict = {}  # (word, lang) → dict, персистентный
        # Старые отдельные кэши — оставлены для совместимости, не используются
        self._skip_geo_cache: dict = {}
        self._common_noun_cache: dict = {}

        # Список крупных городов/столиц которые ВСЕГДА блокируются (не бренды)
        self.forbidden_major_cities = {
            # Россия
            "москва", "moscow", "санкт-петербург", "petersburg", "питер", "spb",
            "новосибирск", "екатеринбург", "казань", "нижний новгород",
            "челябинск", "самара", "омск", "ростов", "уфа", "красноярск",
            # Беларусь (если таргет не BY)
            "минск", "minsk", "гомель", "могилев", "витебск", "гродно", "брест",
            # Казахстан (если таргет не KZ)
            "алматы", "almaty", "астана", "nur-sultan", "шымкент",
            # Другие страны
            "киев", "kiev", "харьков", "одесса", "днепр", "львов", "lviv", # UA
            "варшава", "warsaw", "краков", "krakow",  # PL
            "берлин", "berlin", "мюнхен", "munich",  # DE
            "париж", "paris", "лондон", "london",  # FR, GB
            "рим", "rome", "милан", "milan",  # IT
            "мадрид", "madrid", "барселона", "barcelona",  # ES
        }

        
        base_index = {k.lower().strip(): v for k, v in (all_cities_global or {}).items()}
        # FIX 2026-11-28 #B: имя → {страна: население крупнейшего места с этим именем} (заполняет
        # _build_filtered_geo_index). Нужно, чтобы свой крупный город не проигрывал чужому тёзке.
        self._name_country_pop: Dict[str, Dict[str, int]] = {}
        geo_index = self._build_filtered_geo_index()

        # FIX 2026-11-28 #A (Andrew: «делай как считаешь лучше, потом тест на 5 сидах»).
        # Раньше приоритет был у старой базы (210 950 имён, спор имён между странами решён случайно —
        # порядком записей geonames), а индекс «по населению» только дополнял её. Для 210 833 общих имён
        # population-aware логика v8.0 не работала: «умань» (UA, 81 525) → MX, «алексеевка» (UA, 100 500) → RU,
        # «красноармейск», «котовск», «покров» → чужая страна; страна расходилась у 2 486 имён.
        # Теперь: если имя есть в индексе «по населению» — берём его ответ; старая база даёт только
        # имена, которых в индексе нет. Откат: BPF_MERGE_OLD=1.
        # for k, v in geo_index.items():                 # до FIX #A
        #     if k not in base_index:
        #         base_index[k] = v
        if os.environ.get("BPF_MERGE_OLD", "").strip() == "1":
            for k, v in geo_index.items():
                if k not in base_index:
                    base_index[k] = v
        else:
            base_index.update(geo_index)
        
        self.all_cities_global = base_index
        
        forced_by_cities = {
            "барановичи": "by",
            "baranovichi": "by",
            "ждановичи": "by",
            "zhdanovichi": "by",
            "лошица": "by",
        }
        
        for name, code in forced_by_cities.items():
            if name not in self.all_cities_global:
                self.all_cities_global[name] = code
        
        # Украинские города (КРИТИЧНО: на случай если geonamescache не загружен)
        forced_ua_cities = {
            "львов": "ua",
            "львів": "ua", 
            "lviv": "ua",
            "lvov": "ua",
            "lemberg": "ua",
            "киев": "ua",
            "київ": "ua",
            "kyiv": "ua",
            "kiev": "ua",
            "харьков": "ua",
            "харків": "ua",
            "kharkiv": "ua",
            "одесса": "ua",
            "одеса": "ua",
            "odessa": "ua",
            "днепр": "ua",
            "дніпро": "ua",
            "dnipro": "ua",
            "запорожье": "ua",
            "запоріжжя": "ua",
            "zaporizhzhia": "ua",
        }
        
        for name, code in forced_ua_cities.items():
            self.all_cities_global[name] = code
        
        try:
            import pymorphy3
            self.morph_ru = pymorphy3.MorphAnalyzer(lang='ru')
            self.morph_uk = pymorphy3.MorphAnalyzer(lang='uk')
            self._has_morph = True
        except ImportError:
            self._has_morph = False

        # gb_0.4 (2026-12-13, С1): регионы первого уровня ВСЕХ стран из общей гео-базы — штаты, провинции,
        # области, земли («флорида», «онтарио», «бавария», «британская колумбия»). Раньше регионы были
        # только в списке _get_regions (40 названий РФ/BY/KZ/UZ), и «флорида» резалась как город на Кубе.
        # Регион из базы только признаёт своё гео; чужой регион из базы ключ не режет.
        # Ручной список главнее: если он относит название (или слово в нём) к другой стране, название из базы
        # не берётся («республика крым»: в базе UA, в ручном списке «крым» → ru).
        # Однословное название, которое pymorphy знает как обычное слово без Geox, не берётся.
        # Составное ищется и по леммам слов: «в британской колумбии» → «британский колумбия».
        # Откат: GEOBASE_OFF=1 — регионов из базы нет.
        self._gb_regions: Dict[str, Dict[str, int]] = {}
        self._gb_region_lemma: Dict[str, str] = {}
        try:
            from geo import geobase as _geobase_r
            if _geobase_r.enabled():
                for _rk, _rcs in _geobase_r.region_index(("ADM1",)).items():
                    if _rk in self.ignored_words:
                        continue
                    if self.regions.get(_rk) not in (None, *_rcs):
                        continue  # ручной список относит название к другой стране — решает ручной список
                    _multi = (' ' in _rk) or ('-' in _rk)
                    if _multi:
                        _parts = _rk.replace('-', ' ').split()
                        _lparts = [self._get_lemma(_w, 'ru') for _w in _parts] if self._has_morph else _parts
                        if any(self.regions.get(_w) not in (None, *_rcs) for _w in _parts + _lparts):
                            continue  # часть названия — регион ручного списка другой страны («республика крым»)
                    elif self._get_word_features(_rk, 'ru')['skip_geo']:
                        continue
                    self._gb_regions[_rk] = _rcs
                    if _multi and self._has_morph:
                        _lk = ' '.join(_lparts)
                        if _lk != _rk.replace('-', ' ') and _lk not in self._gb_regions:
                            self._gb_region_lemma[_lk] = _rk
                logger.info("[BPF] регионы из общей гео-базы: %d названий, %d лемма-ключей",
                            len(self._gb_regions), len(self._gb_region_lemma))
        except Exception as _re:  # noqa: BLE001
            logger.warning("[BPF] регионы из общей гео-базы не загружены: %s", _re)
            self._gb_regions, self._gb_region_lemma = {}, {}

        # ═══ ИНДЕКСЫ для candidate generation (строятся один раз) ═══

        # explicit_geo_index: маленькие точные словари — всегда кандидат
        self.explicit_geo_index: Set[str] = (
            set(self.countries.keys()) |
            set(self.regions.keys()) |
            set(self.districts.keys()) |
            set(self.city_abbreviations.keys()) |
            set(self.manual_small_cities.keys()) |
            set(self.forbidden_geo)
        )

        # Разделяем all_cities_global на unigram и multiword
        self.city_unigram_index: Set[str] = set()   # однословные города
        self.city_multi_index: Set[str] = set()      # составные "нижний новгород"

        for name in self.all_cities_global:
            if ' ' in name or '-' in name:
                self.city_multi_index.add(name)
            else:
                self.city_unigram_index.add(name)

        # geo_hit_cache: слова которые реально сработали как город в текущем батче
        self._geo_hit_cache: Set[str] = set()
    
    def _get_city_abbreviations(self) -> Dict[str, str]:
        return {
            'екб': 'ru', 'екат': 'ru', 'спб': 'ru', 'питер': 'ru', 'мск': 'ru',
            'нск': 'ru', 'нн': 'ru', 'ннов': 'ru', 'влад': 'ru', 'ростов': 'ru',
            'краснодар': 'ru', 'мн': 'by', 'алматы': 'kz', 'астана': 'kz', 'ташкент': 'uz',
        }
    
    def _get_regions(self) -> Dict[str, str]:
        return {
            'ингушетия': 'ru', 'чечня': 'ru', 'чеченская республика': 'ru',
            'дагестан': 'ru', 'татарстан': 'ru', 'башкортостан': 'ru',
            'удмуртия': 'ru', 'мордовия': 'ru', 'марий эл': 'ru',
            'чувашия': 'ru', 'якутия': 'ru', 'саха': 'ru', 'бурятия': 'ru',
            'тыва': 'ru', 'хакасия': 'ru', 'алтай': 'ru', 'карелия': 'ru',
            'коми': 'ru', 'калмыкия': 'ru', 'адыгея': 'ru', 'кабардино-балкария': 'ru',
            'карачаево-черкесия': 'ru', 'северная осетия': 'ru', 'крым': 'ru',
            # bpr_0.1 (Р4): полные названия Республики Алтай — «алтай» сам по себе в KZ теперь свой город
            'республика алтай': 'ru', 'горный алтай': 'ru',
            'московская область': 'ru', 'ленинградская область': 'ru',
            'новосибирская область': 'ru', 'свердловская область': 'ru',
            'минская область': 'by', 'гомельская область': 'by',
            'могилевская область': 'by', 'витебская область': 'by',
            'гродненская область': 'by', 'брестская область': 'by',
            'алматинская область': 'kz', 'южно-казахстанская область': 'kz',
            'ташкентская область': 'uz', 'самаркандская область': 'uz',
        }
    
    def _get_countries(self) -> Dict[str, str]:
        return {
            'россия': 'ru', 'россии': 'ru', 'рф': 'ru',
            'беларусь': 'by', 'белоруссия': 'by',
            'казахстан': 'kz', 'казахстане': 'kz',
            'узбекистан': 'uz', 'узбекистане': 'uz',
            'украина': 'ua', 'украине': 'ua',
            'израиль': 'il', 'израиле': 'il',
            'польша': 'pl', 'польше': 'pl',
            'германия': 'de', 'германии': 'de',
            'сша': 'us', 'америка': 'us', 'америке': 'us',
        }
    
    def _get_manual_small_cities(self) -> Dict[str, str]:
        return {
            'ош': 'kg',
            'узынагаш': 'kz',
            'щелкино': 'ru',
            'щёлкino': 'ru',
            'йота': 'unknown',
        }
    
    def _build_filtered_geo_index(self) -> Dict[str, str]:
        """
        Строит индекс городов из geonamescache.
        
        FIX v8.0 (task 2): расширение покрытия для мелких НП и orthographic normalisations.
          - Порог снижен 5000 → 1000 (cities1000.json, ~161k городов вместо 65k).
            Закрывает: цахкадзор/AM/1k, хотов/UA/5k, рогань/UA/3k, таирово/UA/4k,
            янино-1/RU/4k, близнюки/UA/3k и др.
          - Population-aware индексация: при коллизии имён в разных странах побеждает
            запись с большей population. Закрывает: Знаменка (Znamyanka/UA/22k vs
            Znamenka/RU/12k — UA выигрывает). Раньше победителем была случайная первая
            запись из geonames (порядок alt-names произвольный).
          - Нормализация ё → е при индексации. Закрывает: "желтые воды" находит
            "жёлтые воды" → Zhovti Vody/UA/42k. Без нормализации лукап по "желтые воды"
            проваливался.
          - Нормализация Lat → Cyr визуально-идентичных букв в смешанных строках.
            Закрывает: "тячев" находит alt-name "Тячeв" (с латинской e U+0065) → Tyachiv/UA/9k.
            Применяется ТОЛЬКО когда строка mixed (есть и кириллица и латиница), и только
            для безопасных пар (a/а, e/е, o/о, p/р, c/с, x/х, y/у, k/к). Опасные
            (t/т, m/м, h/н, b/в — visual mismatch в lowercase) не включены.
          - Параллельно обновляется self.population_cache для всех новых записей —
                чтобы guard'ы pop>=50k в других местах кода работали корректно.
        """
        # Lat → Cyr lookalike normalization map (для смешанных строк)
        LAT_CYR_LOOKALIKES = {
            'a': 'а', 'e': 'е', 'o': 'о', 'p': 'р',
            'c': 'с', 'x': 'х', 'y': 'у', 'k': 'к',
        }
        
        def _normalize_mixed_lat_cyr(s: str) -> str:
            """Если строка смешанная (Lat+Cyr) — заменяем латинские визуально-идентичные
            на кириллические. Чистые строки (только Cyr или только Lat) возвращаем как есть."""
            has_cyr = any('\u0400' <= ch <= '\u04FF' for ch in s)
            has_lat = any('a' <= ch <= 'z' for ch in s)
            if not (has_cyr and has_lat):
                return s
            return ''.join(LAT_CYR_LOOKALIKES.get(ch, ch) for ch in s)
        
        # gb_0.1 (2026-12-13): индекс из общей гео-базы (geo/geobase.py, /var/data/geobase.sqlite, GeoNames
        # целиком) — один источник с L0. Правила те же: места от 1000 жителей, латиница/кириллица,
        # страна по самому крупному месту, у названий из 2+ стран — население по странам (FIX #B).
        # Районы (PPLX) сюда не входят, как и раньше. Откат: GEOBASE_OFF=1 — ниже прежняя сборка из geonamescache.
        try:
            from geo import geobase as _geobase
            if _geobase.enabled():
                _winner, _multi, _best = _geobase.city_index(1000)
                self._name_country_pop = _multi
                # gb_0.7: слабые названия (кириллица одного языка у мест вне зоны) — только «своё гео»
                self._weak_city = _geobase.weak_city_index(1000)
                self._gb_best = _best  # население самого крупного места с названием (только общая база)
                for _k, _p in _best.items():
                    if _p > (self.population_cache.get(_k, 0) or 0):
                        self.population_cache[_k] = _p
                logger.info("[BPF] индекс городов из общей гео-базы: %d названий", len(_winner))
                return _winner  # только читается: ниже копируется в base_index через update
        except Exception as _e:  # noqa: BLE001
            logger.warning("[BPF] общая гео-база недоступна (%s) — индекс из geonamescache", _e)

        try:
            import geonamescache
            gc = geonamescache.GeonamesCache()

            # FIX v8.0: cities1000.json (161k городов) вместо cities5000.json (65k).
            # Раньше брали self.population_threshold (5000); теперь грузим максимум,
            # фильтр по threshold применяется отдельно ниже (если threshold > 1000).
            INDEX_MIN_POPULATION = 1000
            gc.min_city_population = INDEX_MIN_POPULATION
            cities = gc.get_cities()
            
            filtered_index: Dict[str, str] = {}
            index_pop: Dict[str, int] = {}  # для population-aware коллизий
            
            def _put(key: str, country: str, pop: int):
                """Записывает в индекс с учётом population: побеждает большая pop.
                Также обновляет self.population_cache (если ещё нет или меньше)."""
                if not key:
                    return
                existing_pop = index_pop.get(key, 0)
                # FIX #B: население крупнейшего места с этим именем в каждой стране. Пишем только имена,
                # встреченные в 2+ странах (~18 тыс. из 717 тыс.) — чтобы не держать лишнюю память.
                _prev_country = filtered_index.get(key)
                _ncp = self._name_country_pop.get(key)
                if _ncp is None and _prev_country is not None and _prev_country != country:
                    _ncp = self._name_country_pop[key] = {_prev_country: existing_pop}
                if _ncp is not None and pop > _ncp.get(country, -1):
                    _ncp[country] = pop
                if key not in filtered_index or existing_pop < pop:
                    filtered_index[key] = country
                    index_pop[key] = pop
                # Обновляем общий population_cache (additive, не перезаписываем больший)
                if pop > (self.population_cache.get(key, 0) or 0):
                    self.population_cache[key] = pop
            
            for city_id, city_data in cities.items():
                country = city_data['countrycode'].lower()
                population = city_data.get('population', 0) or 0
                
                if population < INDEX_MIN_POPULATION:
                    continue
                
                name = city_data['name'].lower().strip()
                # Основное имя — индексируем с pop-aware put + ё→е вариант
                _put(name, country, population)
                name_no_yo = name.replace('ё', 'е')
                if name_no_yo != name:
                    _put(name_no_yo, country, population)
                # Lat-Cyr normalisation основного имени (на случай если уже смешанное)
                name_normalised = _normalize_mixed_lat_cyr(name)
                if name_normalised != name:
                    _put(name_normalised, country, population)
                
                for alt in city_data.get('alternatenames', []):
                    alt = alt.strip()
                    if not (3 <= len(alt) <= 50):
                        continue
                    if not any(c.isalpha() for c in alt):
                        continue
                    
                    is_latin_cyrillic = all(
                        ('\u0000' <= c <= '\u007F') or
                        ('\u0400' <= c <= '\u04FF') or
                        c in ['-', "'", ' ']
                        for c in alt
                    )
                    if not is_latin_cyrillic:
                        continue
                    
                    alt_lower = alt.lower()
                    
                    # 1. Прямая запись
                    _put(alt_lower, country, population)
                    
                    # 2. Dash-вариант (space ↔ dash)
                    alt_dash = alt_lower.replace(' ', '-')
                    if alt_dash != alt_lower:
                        _put(alt_dash, country, population)
                    
                    # 3. ё → е нормализация
                    alt_no_yo = alt_lower.replace('ё', 'е')
                    if alt_no_yo != alt_lower:
                        _put(alt_no_yo, country, population)
                        alt_no_yo_dash = alt_no_yo.replace(' ', '-')
                        if alt_no_yo_dash != alt_no_yo:
                            _put(alt_no_yo_dash, country, population)
                    
                    # 4. Lat → Cyr lookalike нормализация (только для смешанных строк)
                    alt_normalised = _normalize_mixed_lat_cyr(alt_lower)
                    if alt_normalised != alt_lower:
                        _put(alt_normalised, country, population)
                        alt_normalised_dash = alt_normalised.replace(' ', '-')
                        if alt_normalised_dash != alt_normalised:
                            _put(alt_normalised_dash, country, population)
            
            return filtered_index
            
        except ImportError:
            return {
                'москва': 'ru', 'санкт-петербург': 'ru', 
                'киев': 'ua', 'харьков': 'ua', 'одесса': 'ua',
                'минск': 'by', 'алматы': 'kz', 'ташкент': 'uz'
            }

    def _find_in_country(self, word: str, target_country: str) -> bool:
        """
        PRIORITY 1: Проверка - является ли слово городом ЦЕЛЕВОЙ страны.
        Кэш: _request_cache (весь filter_batch).
        Лемму берём из _lemmas_map (уже готов) — без повторного morph.parse.
        """
        word_lower = word.lower()
        cache_key = (word_lower, target_country)
        if cache_key in self._request_cache:
            return self._request_cache[cache_key]

        target = target_country.lower()

        # Прямой поиск в базе
        found_country = self.all_cities_global.get(word_lower)
        if found_country and found_country == target:
            self._request_cache[cache_key] = True
            return True
        # FIX 2026-11-28 #B: в целевой стране есть КРУПНЫЙ город с этим именем (>= 50k — тот же порог
        # «крупный город», что уже стоит в seed_cities и в disambiguation мелких городов), а чужой тёзка
        # ещё крупнее: «александрия» (UA, 76 097) против Александрии (EG, 5,2 млн). Для парсинга по
        # целевой стране это свой город. Сёла-тёзки (Воронеж/UA 6,5k, Брест/UA 2k) порог не проходят —
        # «воронеж», «брест», «могилев» режутся как раньше. Откат: BPF_FIX_OFF=1.
        _own_big = (os.environ.get("BPF_FIX_OFF", "").strip() != "1")
        if _own_big and self._name_country_pop.get(word_lower, {}).get(target, 0) >= 50000:
            self._request_cache[cache_key] = True
            return True

        # Лемма: сначала из готового batch-словаря, иначе через _lemma_cache
        lemma = self._lemmas_map.get(word_lower) or self._get_lemma(word_lower, 'ru')
        if lemma and lemma != word_lower:
            found_country = self.all_cities_global.get(lemma)
            if found_country and found_country == target:
                self._request_cache[cache_key] = True
                return True
            if _own_big and self._name_country_pop.get(lemma, {}).get(target, 0) >= 50000:
                self._request_cache[cache_key] = True
                return True

        # bpr_0.1 (2026-12-13, Р4): свой тёзка от 30 тыс. — свой город, если более крупные тёзки только вне
        # русскоязычной зоны. «истра» (RU, 33k) против Istres (FR, 44k), «алтай» (KZ, 45k) против Altay (CN, 190k).
        # Тёзки внутри зоны решаются по-старому (порог 50k выше): «подольск» (UA 39k / RU 179k),
        # «владимир» (UA 37k / RU 357k) в UA-прогоне режутся как раньше. Откат: BPF_AREA_OFF=1.
        if (_own_big and os.environ.get("BPF_AREA_OFF", "").strip() != "1"
                and getattr(self, "_req_language", "ru") == "ru"):
            for _nm in dict.fromkeys(n for n in (word_lower, lemma) if n):
                if self._own_beats_outside_area(_nm, target):
                    self._request_cache[cache_key] = True
                    return True

        self._request_cache[cache_key] = False
        return False

    def _region_is_own_place(self, name: str, target: str) -> bool:
        """bpr_0.1 (Р4): название региона чужой страны — свой город страны прогона только по населению:
        тёзка ≥ 50 тыс. или правило русскоязычной зоны (≥ 30 тыс.). Без населения не считается: «чечня»
        есть в базе городов как село UA без населения — регион РФ в UA-прогоне режется как раньше."""
        pops = self._name_country_pop.get(name) or {}
        if pops.get(target, 0) >= 50000:
            return True
        # gb_0.7 (2026-12-13): самый крупный город с этим названием — в стране прогона (тёзки в других странах
        # мельче или это слабые транслитерации, которых в индексе нет: «алтай» — город KZ, 45 тыс., а Алтай
        # в Китае — слабое название). Свой город: от 30 тыс. в стране зоны, от 50 тыс. — в остальных.
        if self.all_cities_global.get(name) == target:
            _own = (getattr(self, "_gb_best", None) or {}).get(name, 0)
            if _own >= (30000 if target in _RU_LANG_AREA else 50000):
                return True
        if os.environ.get("BPF_AREA_OFF", "").strip() == "1" or getattr(self, "_req_language", "ru") != "ru":
            return False
        return self._own_beats_outside_area(name, target)

    def _own_beats_outside_area(self, name: str, target: str) -> bool:
        """bpr_0.1 (Р4): тёзка в стране прогона ≥ 30 тыс., крупнее всех тёзок внутри русскоязычной
        зоны, а самый крупный тёзка (победитель базы) — вне зоны."""
        # bpr_0.2 (2026-12-13): правило только для стран самой зоны. Для стран вне зоны (США, Канада,
        # Австралия — много городков с европейскими именами) оно сделало бы «своими» «рим» (Rome, GA, 37k),
        # «флоренция» (Florence, AL, 40k), «дублин» (Dublin, OH, 49k) против Рима, Флоренции и Дублина.
        # Для 15 стран зоны поведение не меняется. Откат: закомментировать две строки ниже.
        if target not in _RU_LANG_AREA:
            return False
        pops = self._name_country_pop.get(name) or {}
        own = pops.get(target, 0)
        if own < 30000:
            return False
        winner = self.all_cities_global.get(name)
        if not winner or winner == target or winner in _RU_LANG_AREA:
            return False
        area_max = max((p for c, p in pops.items() if c in _RU_LANG_AREA and c != target), default=0)
        return own > area_max
    
    def _is_real_city_not_brand(self, word: str, found_country: str) -> bool:
        """
        Проверяет, является ли слово РЕАЛЬНЫМ городом (а не брендом)
        
        УНИВЕРСАЛЬНАЯ ЛОГИКА без хардкод списков:
        - Кириллица → ГОРОД
        - Латиница → возможный БРЕНД
        - Известные бренды → БРЕНД
        """
        word_lower = word.lower()
        
        # Известные бренды НЕ считаются реальными городами
        known_brands = {
            "редмонд", "redmond", "горенье", "gorenje", "бош", "bosch",
            "самсунг", "samsung", "филипс", "philips", "браун", "braun",
            "панасоник", "panasonic", "сименс", "siemens", "миле", "miele",
            "электролюкс", "electrolux", "аег", "aeg", "занусси", "zanussi",
            "индезит", "indesit", "аристон", "ariston", "канди", "candy",
            "беко", "beko", "хотпоинт", "hotpoint", "вирпул", "whirlpool",
            "дайсон", "dyson", "керхер", "karcher", "витек", "vitek",
            "поларис", "polaris", "скарлет", "scarlett", "тефаль", "tefal",
            "мулинекс", "moulinex", "крупс", "krups", "делонги", "delonghi",
            "филко", "philco", "томас", "thomas", "зелмер", "zelmer",
        }
        
        if word_lower in known_brands:
            return False

        # 20.12 (Andrew «надо исправить все баги»): бренды и магазины из общих словарей сервиса (brands.json,
        # retailers.json) — тоже не города: «пылесос рейнбоу» (Rainbow — город в США), «тойота», «линкольн».
        # Среди названий словарей, совпадающих с городами от 15 тыс., нет ни одного города стран RU-версии
        # (ops/brand_city_overlap.sh: 74 совпадения, все — США, Япония, Аргентина и т. п.). Откат: BPF_BRANDS_OFF=1.
        if os.environ.get("BPF_BRANDS_OFF", "").strip() != "1":
            try:
                from geo.district_junk import _brand_names as _bpf_brand_names
                if word_lower in _bpf_brand_names():
                    return False
            except Exception:  # noqa: BLE001
                pass
        
        # Латинские слова скорее бренды, чем города
        if word_lower.isascii() and word_lower.isalpha():
            # Короткие латинские слова (≤4) - точно бренды
            if len(word_lower) <= 4:
                return False
            # Длинные латинские слова (5+): проверяем population
            # "honda" (CO, 28k), "yamaha" (JP, мелкий) — бренды, не города
            # Если population < 50k → скорее бренд чем реальный гео-таргет
            city_pop = self.population_cache.get(word_lower, 0)
            if city_pop < 50000:
                return False
        
        # Очень короткие слова (1-2 буквы) - скорее аббревиатуры/бренды
        if len(word_lower) <= 2:
            return False
        
        # ═══════════════════════════════════════════════════════════
        # УНИВЕРСАЛЬНАЯ ЛОГИКА для кириллицы
        # Если слово на кириллице - это скорее всего ГОРОД
        # ═══════════════════════════════════════════════════════════
        
        # Проверяем - это кириллица?
        if not word_lower.isascii():
            # Кириллица 3+ букв - это ГОРОД
            # Примеры: уфа(3), омск(4), рига(4), тула(4), ейск(4), курск(5)
            if len(word_lower) >= 3:
                return True
        
        # Латинские длинные слова (5+) могут быть городами
        # Примеры: Paris, London, Berlin
        if len(word_lower) >= 5:
            return True
        
        # В остальных случаях - возможный бренд
        return False

    # Баг 8 (20.12, Andrew «правим баги»): тексты причин в отчёте. На решения не влияют. Откат: BPF_REASON_OFF=1.
    @staticmethod
    def _reason_off() -> bool:
        return os.environ.get("BPF_REASON_OFF", "").strip() == "1"

    def _reason_country_word(self, w: str, lemma: str) -> str:
        """Баг 8: страна в причине — в начальной форме, если она той же страны: «россии» → «россия»
        (раньше одна страна писалась то «россии», то «россия»)."""
        if self._reason_off() or not lemma or lemma == w:
            return w
        return lemma if self.countries.get(lemma) == self.countries.get(w) else w

    def _reason_district(self, w: str, dist_country: str) -> str:
        """Баг 8: слово из базы районов, которое само — город от 50 тыс. (тот же порог, что у защиты по населению
        выше): в причине «город 'X' (страна города)», а не «район 'X'» (было «район 'барнаул' (ru)» — в
        districts.json есть микрорайон «Барнаул» в Чите; «район 'энгельс' (ua)» вместо города в RU)."""
        if not self._reason_off():
            _cc = self.all_cities_global.get(w)
            if _cc and self.population_cache.get(w, 0) >= 50000:
                return f"город '{w}' ({_cc})"
        return f"район '{w}' ({dist_country})"

    def _is_brand_like(self, word: str) -> bool:
        """Определяет, может ли слово быть брендом (спорное слово)"""
        word_lower = word.lower()
        
        # Слова в ignored_words считаются не-городами
        if word_lower in self.ignored_words:
            return True
        
        # Известные бренды техники (кириллица и латиница)
        known_brands = {
            # Бренды техники (кириллица)
            "редмонд", "redmond", "горенье", "gorenje", "бош", "bosch",
            "самсунг", "samsung", "филипс", "philips", "браун", "braun",
            "панасоник", "panasonic", "сименс", "siemens", "миле", "miele",
            "электролюкс", "electrolux", "аег", "aeg", "занусси", "zanussi",
            "индезит", "indesit", "аристон", "ariston", "канди", "candy",
            "беко", "beko", "хотпоинт", "hotpoint", "вирпул", "whirlpool",
            "дайсон", "dyson", "керхер", "karcher", "витек", "vitek",
            "поларис", "polaris", "скарлет", "scarlett", "тефаль", "tefal",
            "мулинекс", "moulinex", "крупс", "krups", "делонги", "delonghi",
            "филко", "philco", "томас", "thomas", "зелмер", "zelmer",
            # Добавить другие по необходимости
        }
        
        if word_lower in known_brands:
            return True
        
        # Латинские слова скорее бренды чем города
        if word.isascii() and word.isalpha():
            return True
        
        # Короткие слова (3-4 буквы) могут быть брендами
        if len(word) <= 4:
            return True
        
        return False

    def _c5_seed_countries(self, seed: str, seed_cities: Set[str], country_l: str) -> Set[str]:
        """С5 шаг 2: страны сида, кроме страны прогона — страны, названные в сиде, и страны городов сида.
        «Грузоперевозки украина германия» (UA) → {de}: ключи «киев гамбург», «харьков мюнхен» целевые
        (решение Andrew: если в сиде две страны или два города — обе страны целиком свои)."""
        _key = ('c5_seed_ccs', seed, country_l)
        if _key in self._request_cache:
            return self._request_cache[_key]
        out: Set[str] = set()
        for _w in re.findall(r'[а-яёa-z0-9-]+', (seed or '').lower()):
            for _v in (_w, self._lemmas_map.get(_w, _w), self._get_lemma(_w, getattr(self, '_req_language', 'ru'))):
                _cc = self.countries.get(_v) or (_FD_COUNTRIES.get(_v) or '').lower()
                if _cc:
                    out.add(_cc.lower())
        for _c in seed_cities or ():
            _cc = self.all_cities_global.get(_c)
            if _cc:
                out.add(_cc.lower())
        out.discard(country_l)
        self._request_cache[_key] = out
        return out

    def _c5_has_own_place(self, words_set: Set[str], country: str, region_cover: Set[str]) -> bool:
        """С5 шаг 2: в ключе есть своё место — город, регион или название страны прогона."""
        return bool(self._c5_own_place_words(words_set, country, region_cover))

    def _c5_own_place_words(self, words_set: Set[str], country: str, region_cover: Set[str]) -> Set[str]:
        """С5 шаг 4: слова ключа, которые сами — своё место (город, регион, район, название страны прогона).
        Нужно знать, КАКОЕ слово своё: иначе чужой город, у которого есть сельский тёзка в своей стране
        («орёл» в BY), сам себе становится «своим местом»."""
        country_l = country.lower()
        out: Set[str] = set(region_cover or ())
        for _w in words_set:
            if self.countries.get(_w) == country_l or self.regions.get(_w) == country_l:
                out.add(_w)
                continue
            if country_l.upper() == (_FD_COUNTRIES.get(_w) or ''):
                out.add(_w)
                continue
            # свой район с собственным названием («арабкир» в AM): общие названия («центральный») не считаются
            # if (_gd_districts is not None and _gd_districts.source() == "geobase"
            #         and _gd_districts.is_own(_w, country_l) and not _gd_districts.is_generic(_w)):   # 1-я редакция
            #     return True
            # по всем разборам слова: «в арабкире» — первый разбор даёт лемму «арабкира» (имя), район — «арабкир»
            if _gd_districts is not None and _gd_districts.source() == "geobase":
                _cands = [_w]
                _m = getattr(self, 'morph_ru', None)
                if _m is not None and re.fullmatch(r'[а-яё][а-яё-]*', _w):
                    _cands += [_p.normal_form for _p in _m.parse(_w)]
                if any(_gd_districts.is_own(_c, country_l) and not _gd_districts.is_generic(_c) for _c in _cands):
                    out.add(_w)
                    continue
            if self._find_in_country(_w, country):
                out.add(_w)
        return out

    def _has_seed_cores(self, keyword: str, seed: str) -> bool:
        """Проверяет наличие корней из сида в ключе (первые 5 букв)"""
        seed_roots = [w.lower()[:5] for w in re.findall(r'[а-яёa-z]+', seed) if len(w) > 3]
        keyword_lower = keyword.lower()
        return any(root in keyword_lower for root in seed_roots)

    def _detect_own_geo_keywords(self, keywords: List[str], country: str,
                                  lemmas_map: Dict[str, str], language: str) -> set:
        """
        Для списка УЖЕ ПРОПУЩЕННЫХ ключей определяет, какие содержат город
        ЦЕЛЕВОЙ страны (свой гео из расширенной базы all_cities_global /
        city_multi_index / districts).

        Используется чтобы передать L0 метку own_geo: L0-база (geo_db,
        cities15000=32k) не знает мелких UA-сёл (таирово/хотов/тячев/...),
        которые знает BPF-база (cities1000=661k форм). Без метки L0 гоняет
        такие хвосты через category_mismatch → chargram=0 → ложный GREY.

        Логика зеркальна detect_geo: longest-first (триграмма → биграмма →
        одиночное), сравнение страны с target. Возвращает set ключей где
        найден город target-страны.

        Важно: проверяем ТОЛЬКО target-страну (country). Foreign сюда не
        попадают (они уже заблокированы и не в keywords). Если в ключе город
        нашёлся, но он foreign — это значит BPF его пропустил по guard'у
        (omonym / pop<50k FN), метку НЕ ставим (L0 разберётся сам).
        """
        country_l = country.lower()
        own_geo: set = set()

        def _city_country_match(token: str) -> bool:
            """True если token — город target-страны (в любой из гео-баз)."""
            # gb_0.4 (С1): свой регион из общей гео-базы — раньше городов-тёзок: «флорида» в US-прогоне —
            # штат, хотя в базе городов это город на Кубе. Без метки L0 резал ключ как «чужой город».
            _grc = self._gb_regions.get(token)
            if _grc is not None and country_l in _grc:
                return True
            # gb_0.7: слабое название своего города (в индексе городов его нет): «малибу» в US-прогоне
            _wkc = (getattr(self, '_weak_city', None) or {}).get(token)
            if _wkc is not None and country_l in _wkc:
                return True
            # all_cities_global: token → 'ua'/'ru'/...
            cc = self.all_cities_global.get(token)
            if cc is not None:
                return cc == country_l
            # districts: token → 'ua'/...
            dc = self.districts.get(token)
            if dc is not None:
                return dc == country_l
            # regions
            rc = self.regions.get(token)
            if rc is not None:
                return rc == country_l
            return False

        def _multi_country(phrase: str):
            """Для биграмм/триграмм: страна из all_cities_global, либо None.
            city_multi_index — это set составных имён; страна в all_cities_global."""
            if phrase in self.city_multi_index:
                return self.all_cities_global.get(phrase)
            # gb_0.4 (С1): свой составной регион из общей гео-базы («британская колумбия» в CA; по леммам —
            # «в британской колумбии»). Чужой регион здесь не учитывается — метка «своё гео» как раньше.
            _rk = phrase if phrase in self._gb_regions else self._gb_region_lemma.get(phrase.replace('-', ' '))
            if _rk and (' ' in _rk or '-' in _rk) and country_l in (self._gb_regions.get(_rk) or {}):
                return country_l
            return None

        for kw in keywords:
            words = re.findall(r'[а-яёa-z0-9-]+', kw)
            if not words:
                continue
            lemmas = [lemmas_map.get(w, w) for w in words]
            found_own = False

            # ── Триграммы (longest-first) ──
            # Составное имя города (триграмма) проверяется первым — оно перевешивает
            # любой district-guard (комплексное имя надёжнее одиночного district-слова).
            for i in range(len(words) - 2):
                variants = set()
                raw3 = ' '.join(words[i:i+3])
                lem3 = ' '.join(lemmas[i:i+3])
                for b in (raw3, lem3):
                    variants.add(b)
                    variants.add(b.replace(' ', '-'))
                matched = False
                for v in variants:
                    mc = _multi_country(v)
                    if mc is not None:
                        matched = True
                        if mc == country_l:
                            found_own = True
                        break  # составное имя найдено — не спускаемся ниже
                if matched:
                    break
            # ── Биграммы ──
            # Биграмма-город ('новые санжары'/'нові санжари' → UA) перехватывает раньше
            # одиночных. Это КРИТИЧНО: 'новые' → лемма 'новый' может быть в districts как
            # foreign-мусор, но биграмма 'новые санжары' — валидный UA-город. Приоритет
            # биграммы-города над district-словом зеркалит detect_geo.
            _bigram_city_matched = False
            if not found_own:
                for i in range(len(words) - 1):
                    variants = set()
                    raw2 = ' '.join(words[i:i+2])
                    lem2 = ' '.join(lemmas[i:i+2])
                    for b in (raw2, lem2):
                        variants.add(b)
                        variants.add(b.replace(' ', '-'))
                    for v in variants:
                        mc = _multi_country(v)
                        if mc is not None:
                            _bigram_city_matched = True
                            if mc == country_l:
                                found_own = True
                            break
                    if _bigram_city_matched:
                        break

            # ── FOREIGN DISTRICT guard для биграмм (задача "южное бутово") ──
            # Применяется ТОЛЬКО если биграмма-город НЕ нашлась выше. Если в ключе есть
            # биграмма из districts с foreign-страной — это чужой район ('южное бутово'
            # = район Москвы), и одиночное слово внутри ('южное' = UA-город) НЕ должно
            # давать own_geo. Но own-city-биграмма уже перехвачена выше, поэтому здесь
            # режем только настоящие foreign-районы.
            _foreign_district = False
            if not found_own and not _bigram_city_matched:
                for i in range(len(words) - 1):
                    bg_variants = {
                        f"{words[i]} {words[i+1]}",
                        f"{lemmas[i]} {lemmas[i+1]}",
                    }
                    for bg in list(bg_variants):
                        bg_variants.add(bg.replace(' ', '-'))
                    for bg in bg_variants:
                        dc = self.districts.get(bg)
                        if dc is not None and dc != country_l:
                            _foreign_district = True
                            break
                    if _foreign_district:
                        break

            # ── Одиночные токены (только если биграмма/триграмма не перехватила) ──
            # При foreign-district в ключе одиночные НЕ проверяем (часть чужого района).
            if not found_own and not _bigram_city_matched and not _foreign_district:
                for w, lem in zip(words, lemmas):
                    # Приоритет: слово — город target-страны? (перевешивает foreign-district
                    # по тому же слову — 'южное' само по себе UA-city при target=UA).
                    if _city_country_match(w):
                        found_own = True
                        break
                    if len(w) >= 5 and lem != w and _city_country_match(lem):
                        found_own = True
                        break
                    # Слово — foreign district (и НЕ target-city) → это чужой район,
                    # прерываем для всего ключа (не ставим own_geo).
                    _dc = self.districts.get(w)
                    if _dc is None and len(w) >= 5 and lem != w:
                        _dc = self.districts.get(lem)
                    if _dc is not None and _dc != country_l:
                        found_own = False
                        break

            if found_own:
                own_geo.add(kw)

        return own_geo

    # П19 (21.12): общее название района, которого нет среди городов общей гео-базы
    def _p19_generic_not_city(self, item: str, item_normalized: str) -> bool:
        """П19: item — общее название района (районы с ним в 3+ городах или 2+ странах), и ни item, ни его
        начальная форма не город от 1000 жителей в общей гео-базе. Такое название попадает в базу городов
        батч-фильтра только из старой базы (geonamescache), где лежат и районы городов (PPLX): «старый город» —
        русское имя района Ciutat Vella в Барселоне (ES), «сохо» — Сохо в Лондоне (а в Астане это ЖК). Резать
        такое название как чужой город нельзя. Настоящий город-тёзка («центральный» — посёлок в RU) режется,
        как раньше (П4). Без общей гео-базы (GEOBASE_OFF=1) правило не работает. Откат: P19_OFF=1."""
        if os.environ.get("P19_OFF", "").strip() == "1" or _gd_districts is None:
            return False
        best = getattr(self, "_gb_best", None)
        if not best:
            return False
        try:
            names = {n for n in (item, item_normalized, (item or '').replace('ё', 'е'),
                                 (item_normalized or '').replace('ё', 'е')) if n}
            if any(n in best for n in names):
                return False
            return any(_gd_districts.is_generic(n) for n in names)
        except Exception:  # noqa: BLE001
            return False

    # def filter_batch(self, keywords: List[str], seed: str, country: str,
    #                  language: str = 'ru') -> Dict:   # до П9 19.12
    # П4 (20.12): общее название района рядом со словом «район/округ/микрорайон»
    _P4_MARKERS = frozenset({'район', 'округ', 'микрорайон'})

    def _p4_generic_district(self, item: str, item_normalized: str, words, lemmas_map, country_l: str) -> bool:
        """П4: item — общее название района (районы с ним во многих городах или странах), такой район есть
        в стране прогона, и рядом в ключе стоит «район», «округ» или «микрорайон» в любой форме.
        Откат: P4_OFF=1."""
        if os.environ.get("P4_OFF", "").strip() == "1" or _gd_districts is None or not words:
            return False
        try:
            names = {item, item_normalized, (item or '').replace('ё', 'е')}
            if not any(_gd_districts.is_generic(n) and (country_l or '').lower() in _gd_districts.countries(n)
                       for n in names if n):
                return False
            first = (item or '').split()[0] if item else ''
            for i, w in enumerate(words):
                if w != first and lemmas_map.get(w, w) not in names:
                    continue
                for j in (i - 1, i + 1):
                    if 0 <= j < len(words):
                        wj = words[j]
                        if lemmas_map.get(wj, wj) in self._P4_MARKERS or wj in ('р-н', 'р-на', 'р-не'):
                            return True
        except Exception:  # noqa: BLE001
            return False
        return False

    def filter_batch(self, keywords: List[str], seed: str, country: str,
                     language: str = 'ru', c5_fixd_dir: bool = None) -> Dict:
        start_time = time.time()

        # Сбрасываем кэш для нового запроса
        # Сбрасываем только _request_cache — он зависит от country (ua/ru/by)
        # Остальные кэши персистентны: слова между запросами одинаковые
        self._request_cache = {}
        self._req_language = (language or 'ru').lower()  # bpr_0.1 (Р4): правило зоны — только для ru
        if isinstance(self.districts, _DistrictView):  # gb_0.3 (Р2): страна прогона для ответов о районах
            self.districts.cc = (country or '').lower()
        self._lemmas_map = {}  # batch lemmas для текущего запроса
        self._last_search_stats = {}  # суммарная статистика search_items цикла
        self._geo_hit_cache = set()   # города реально найденные в этом батче

        logger.info("[BPF] START filter_batch | country=%s | lang=%s | keywords=%d", country, language, len(keywords))
        
        unique_raw = sorted(list(set([k.lower().strip() for k in keywords if k.strip()])))
        
        seed_cities = self._extract_cities_from_seed(seed, country, language)
        logger.debug("[BPF] SEED='%s' | seed_cities=%s", seed, seed_cities)
        
        all_words = set()
        for kw in unique_raw:
            all_words.update(re.findall(r'[а-яёa-z0-9-]+', kw))
        
        lemmas_map = self._batch_lemmatize(all_words, language)
        self._lemmas_map = lemmas_map  # сохраняем для _find_in_country
        # П18 (18.12): слова, которые в этом пакете — часть термина ниши («сплит» в «сплит система»), а не город
        self._batch_compound = _p18_compound_terms(unique_raw, getattr(self, 'morph_ru', None), seed)
        # П9 (19.12): пакет «куда» — ответ geo_garbage (main.py), без него считаем сами
        self._c5_fixd_dir = (bool(c5_fixd_dir) if c5_fixd_dir is not None
                             else _p9_batch_fixd_dir(unique_raw, getattr(self, 'morph_ru', None)))
        if self._batch_compound:
            logger.info("[BPF] П18 термины ниши в пакете: %s", sorted(self._batch_compound)[:20])
        
        final_keywords = []
        final_anchors = []
        blocked_reasons: dict = {}   # kw → reason string для _trace
        c5_intl_keywords: set = set()   # С5 шаг 4: ключи с чужим местом, пропущенные по правилу С5 → в L3
        c5_own_keywords: set = set()    # С5 19.12: из них — со своим местом рядом (батч-фильтр его видел)
        stats = {
            'total': len(unique_raw),
            'allowed': 0,
            'blocked': 0,
            'reasons': Counter()
        }

        # ПРОФИЛИРОВАНИЕ: суммируем время по блокам за весь батч
        _t_precheck = 0.0
        _t_static = 0.0   # districts/abbr/regions/countries
        _t_search = 0.0   # основной цикл search_items
        _t_other = 0.0    # остальное внутри _check_geo_conflicts_v75

        for kw in unique_raw:
            _t0 = time.perf_counter()
            is_allowed, reason, category, _prof = self._check_geo_conflicts_v75(
                kw, country, lemmas_map, seed_cities, language, seed
            )
            _dt = time.perf_counter() - _t0
            _t_precheck += _prof.get('precheck', 0)
            _t_static   += _prof.get('static', 0)
            _t_search   += _prof.get('search', 0)
            _t_other    += _dt - _prof.get('precheck', 0) - _prof.get('static', 0) - _prof.get('search', 0)

            if is_allowed:
                final_keywords.append(kw)
                stats['allowed'] += 1
                if _prof.get('c5_intl'):     # С5 шаг 4: чужое место пропущено по правилу С5
                    c5_intl_keywords.add(kw)
                    if _prof.get('c5_own'):  # С5 19.12
                        c5_own_keywords.add(kw)
            else:
                final_anchors.append(kw)
                blocked_reasons[kw] = reason   # ← для _trace
                stats['blocked'] += 1
                stats['reasons'][category] += 1
                logger.warning("BPF block: '%s' → %s (%s)", kw, reason, category)

        # ═══════════════════════════════════════════════════════════════
        # FIX (task: own_geo label): для ПРОПУЩЕННЫХ ключей определяем,
        # содержат ли они город ЦЕЛЕВОЙ страны (свой гео).
        # BPF использует расширенную базу (cities1000 + ё→е + Lat→Cyr +
        # pop-aware), которая знает UA-сёла (таирово, хотов, тячев, ...),
        # которых нет в L0-базе (geo_db, cities15000=32k).
        # Эта метка передаётся в L0, чтобы L0 не гонял такие хвосты через
        # category_mismatch (chargram=0 → ложный GREY). L0 перепроверяет
        # своим detect_geo, и только если своя база молчит — доверяет метке.
        # Foreign-города сюда не попадают — они уже в final_anchors.
        # ═══════════════════════════════════════════════════════════════
        own_geo_keywords = self._detect_own_geo_keywords(
            final_keywords, country, lemmas_map, language
        )

        elapsed = time.time() - start_time
        logger.info("[BPF] FINISH %.2fs | allowed=%d | anchors=%d | reasons=%s",
                    elapsed, len(final_keywords), len(final_anchors), dict(stats['reasons']))
        logger.info("[BPF_PROFILE] precheck=%.3fs static=%.3fs search=%.3fs other=%.3fs | lemmatize=%.3fs",
                    _t_precheck, _t_static, _t_search, _t_other,
                    elapsed - _t_precheck - _t_static - _t_search - _t_other)
        # Суммарная статистика по search_items циклу
        _total_items = sum(getattr(self, '_last_search_stats', {}).get(k, 0)
                          for k in ('total', 'skip_geo', 'not_in_db', 'checked'))
        logger.info("[BPF_SEARCH_TOTAL] items_total=%d skip_geo=%d not_in_db=%d foreign_city_checked=%d "
                    "skip_geo_t=%.3fs common_noun_t=%.3fs",
                    self._last_search_stats.get('total', 0),
                    self._last_search_stats.get('skip_geo', 0),
                    self._last_search_stats.get('not_in_db', 0),
                    self._last_search_stats.get('checked', 0),
                    self._last_search_stats.get('skip_geo_t', 0),
                    self._last_search_stats.get('common_noun_t', 0))

        return {
            'keywords': final_keywords,
            'anchors': final_anchors,
            'blocked_reasons': blocked_reasons,
            'own_geo_keywords': own_geo_keywords,
            'c5_intl_keywords': c5_intl_keywords,   # С5 шаг 4
            'c5_own_keywords': c5_own_keywords,     # С5 19.12
            'stats': {
                'total': stats['total'],
                'allowed': stats['allowed'],
                'blocked': stats['blocked'],
                'reasons': dict(stats['reasons']),
                'elapsed_time': round(elapsed, 2)
            }
        }

    def _check_geo_conflicts_v75(self, keyword: str, country: str,
                                  lemmas_map: Dict[str, str], seed_cities: Set[str],
                                  language: str, seed: str = "") -> Tuple:
        _p = {}  # профиль времён блоков
        _t0 = time.perf_counter()

        words = re.findall(r'[а-яёa-z0-9-]+', keyword)
        if not words:
            return True, "", "", _p

        keyword_lemmas = [lemmas_map.get(w, w) for w in words]
        words_set = set(words + keyword_lemmas)

        # FAST PRE-CHECK
        if not (words_set & self.forbidden_geo):
            has_any_geo = any(
                w in self.all_cities_global or
                w in self.districts or
                w in self.regions or
                # w in self._gb_regions or  # gb_0.4 (С1)
                country.lower() in self._gb_regions.get(w, ()) or  # gb_0.8: только свой регион из базы
                w in self.countries or
                w in self.city_abbreviations or
                w in self.manual_small_cities
                for w in words_set
            )
            # Дополнительная проверка: составные топонимы (биграммы/триграммы).
            # Без неё ключи типа "нижний тагил", "горно алтайск",
            # "комсомольск на амуре", "в комсомольске на амуре" проскакивают
            # PRE-CHECK как VALID — отдельные слова нет в all_cities_global,
            # только биграммы/триграммы как целое.
            # Проверяем и raw, и лемматизированные варианты (для падежей).
            if not has_any_geo and len(words) >= 2:
                # Лемматизированные слова (уже есть в keyword_lemmas)
                # Проверяем биграммы и триграммы в raw + lemma варианте.
                # Биграммы
                for i in range(len(words) - 1):
                    w1, w2 = words[i], words[i + 1]
                    l1, l2 = keyword_lemmas[i], keyword_lemmas[i + 1]
                    bg_variants = {
                        f"{w1} {w2}",
                        f"{l1} {l2}",
                    }
                    # Плюс версии с дефисом
                    for bg in list(bg_variants):
                        bg_variants.add(bg.replace(' ', '-'))
                    if any(bg in self.city_multi_index for bg in bg_variants):
                        has_any_geo = True
                        break
                    # gb_0.4 (С1): составной регион («британская колумбия», «в британской колумбии»)
                    # if any(bg in self._gb_regions or bg in self._gb_region_lemma for bg in bg_variants):  # до gb_0.8
                    # gb_0.8: только свой регион. Чужой регион из базы ключ не режет, а включал полную проверку
                    # остальных слов: «доставка цветов юго восток» (KZ) резалась за «восток» — посёлок в RU.
                    if any(country.lower() in self._gb_regions.get(
                            bg if bg in self._gb_regions else self._gb_region_lemma.get(bg, ''), ())
                           for bg in bg_variants):
                        has_any_geo = True
                        break
                # Триграммы (если биграмма не нашлась)
                if not has_any_geo and len(words) >= 3:
                    for i in range(len(words) - 2):
                        w1, w2, w3 = words[i], words[i + 1], words[i + 2]
                        l1, l2, l3 = keyword_lemmas[i], keyword_lemmas[i + 1], keyword_lemmas[i + 2]
                        tg_variants = {
                            f"{w1} {w2} {w3}",
                            f"{l1} {l2} {l3}",
                        }
                        for tg in list(tg_variants):
                            tg_variants.add(tg.replace(' ', '-'))
                        if any(tg in self.city_multi_index for tg in tg_variants):
                            has_any_geo = True
                            break
                        # if any(tg in self._gb_regions or tg in self._gb_region_lemma for tg in tg_variants):  # до gb_0.8
                        if any(country.lower() in self._gb_regions.get(
                                tg if tg in self._gb_regions else self._gb_region_lemma.get(tg, ''), ())
                               for tg in tg_variants):
                            has_any_geo = True  # gb_0.4 (С1): «новый южный уэльс»; gb_0.8 — только свой
                            break
            if not has_any_geo:
                _p['precheck'] = time.perf_counter() - _t0
                return True, "", "", _p

        _p['precheck'] = time.perf_counter() - _t0
        _t1 = time.perf_counter()

        # Проверяем наличие корней сида в ключе
        has_seed = self._has_seed_cores(keyword, seed) if seed else False

        if any(city in words_set for city in seed_cities):
            _p['static'] = time.perf_counter() - _t1
            return True, "", "", _p

        for check_val in words_set:
            if check_val in self.forbidden_geo:
                _p['static'] = time.perf_counter() - _t1
                return False, f"Hard-Blacklist '{check_val}'", "hard_blacklist", _p

        country_l = country.lower()

        # Позиции слов в исходном порядке — для G4/G6 контекстных guards
        _word_positions = {}
        for _wi, _ww in enumerate(words):
            if _ww not in _word_positions:
                _word_positions[_ww] = _wi
        # У1 (20.12): начальные формы слов-улиц с номером дома («пушкина 75» → «пушкин»). Кандидаты в города
        # берутся и по слову, и по его начальной форме; у начальной формы нет позиции в ключе, и проверка улицы
        # её не узнавала: «пушкин» резался как город в RU.
        try:
            _u1_lemmas = {lemmas_map.get(_ww, _ww) for _ww in _word_positions
                          if _u1_street_num(_ww, _word_positions, words)}
        except Exception:  # noqa: BLE001
            _u1_lemmas = set()

        # С5 шаг 2 (2026-12-18, правило С5 — решение Andrew): чужое место не режется, если это страна сида
        # (в сиде две страны или два города — обе свои), если оно стоит как направление («в москву»,
        # «из германии») или если в ключе есть своё место («авиабилеты ташкент москва»): решают L1.5–L3.
        # Чужое место без направления («аренда авто в германии», «ремонт телефонов лондон») режется.
        _c5 = _c5_on()
        _c5_dir_words: set = set()
        _c5_seed_ccs: set = set()
        if _c5:
            # for _ci in _c5_direction_positions(words, getattr(self, 'morph_ru', None)):   # до П9 19.12
            for _ci in _c5_direction_positions(words, getattr(self, 'morph_ru', None),
                                               fixd_dir=getattr(self, '_c5_fixd_dir', False)):
                _c5_dir_words.add(words[_ci])
                _c5_dir_words.add(lemmas_map.get(words[_ci], words[_ci]))
            _c5_seed_ccs = self._c5_seed_countries(seed, seed_cities, country_l)
        _c5_own_cache: list = []
        # С5 19.12: чужие места, пропущенные как направление (лемма → страна), и их слова
        _c5_dir_places: dict = {}
        _c5_dir_excl: set = set()
        _c5_ex_words: set = set()   # С5 19.12: слова всех пропущенных чужих мест

        # def _c5_own() -> bool:   # до С5 шаг 4 (2): своё место искалось среди всех слов, включая сам чужой город
        #     if not _c5_own_cache:
        #         _c5_own_cache.append(self._c5_has_own_place(words_set, country, _region_cover))
        #     return _c5_own_cache[0]
        def _c5_own(*_ws: str) -> bool:
            """Своё место в ключе — другое слово, не сам проверяемый чужой город _ws («в орле» в BY: у Орла
            есть сельский тёзка в Беларуси, но это одно и то же слово — своим местом оно не считается)."""
            if not _c5_own_cache:
                _c5_own_cache.append(self._c5_own_place_words(words_set, country, _region_cover))
            _own = _c5_own_cache[0]
            if not _own:
                return False
            _excl = set()
            for _x in _ws:
                if not _x:
                    continue
                _excl.add(_x)
                for _t in str(_x).split():
                    _excl.add(_t)
                    _excl.add(lemmas_map.get(_t, _t))
            return any(_o not in _excl for _o in _own)

        def _c5_ok(_cc: str, *_ws: str) -> bool:
            """С5: чужое место (страна _cc, слова _ws) не режется."""
            # return _c5 and ((_cc or '').lower() in _c5_seed_ccs
            #                 or any(_x in _c5_dir_words for _x in _ws)
            #                 or _c5_own())   # до С5 шаг 4
            if not _c5:
                return False
            if (_cc or '').lower() in _c5_seed_ccs:
                return True          # страна сида — своя: не международный запрос
            # if any(_x in _c5_dir_words for _x in _ws) or _c5_own():   # до С5 шаг 4 (2)
            # if any(_x in _c5_dir_words for _x in _ws) or _c5_own(*_ws):   # до С5 19.12
            _dir_hit = any(_x in _c5_dir_words for _x in _ws)
            if _dir_hit or _c5_own(*_ws):
                # С5 шаг 4: направление или своё место при чужом — международный запрос: L0 не даст ему VALID,
                # решает L3 (метка c5_intl_keywords)
                _p['c5_intl'] = True
                for _x in _ws:   # С5 19.12: слова пропущенного чужого места — не «своё место»
                    for _t in str(_x or '').split():
                        _c5_ex_words.add(_t)
                        _c5_ex_words.add(lemmas_map.get(_t, _t))
                if _dir_hit:
                    # С5 19.12: запоминаем чужое место-направление — маршрут между двумя чужими местами режется ниже
                    _k = str(next((_x for _x in _ws if _x), '')).split()
                    _k = _k[0] if _k else ''
                    _c5_dir_places.setdefault(lemmas_map.get(_k, _k), (_cc or '').lower())
                    for _x in _ws:
                        for _t in str(_x or '').split():
                            _c5_dir_excl.add(_t)
                            _c5_dir_excl.add(lemmas_map.get(_t, _t))
                return True
            return False

        # БАГ 3: слова стоящие после предлога направления — страна = контекст, не фильтр
        # "купить айфон в германии" / "из америки" → валидно для UA
        _TRAVEL_PREPS = frozenset({'в', 'из', 'с', 'до', 'по', 'через', 'на'})
        _words_after_prep: set = set()
        for _i, _wd in enumerate(words):
            if _i > 0 and words[_i - 1] in _TRAVEL_PREPS:
                _words_after_prep.add(_wd)
                _words_after_prep.add(lemmas_map.get(_wd, _wd))

        # gb_0.4 (С1): составные регионы из общей гео-базы ищутся целиком, до проверки отдельных слов:
        # «британская колумбия» — провинция Канады, а не «колумбия» (город в США); «новый южный уэльс» —
        # штат Австралии, а не «уэльс» (Британия). Свой регион — его слова дальше не проверяются как города.
        _region_cover: set = set()
        if self._gb_regions:
            for _n in (3, 2):
                for _i in range(len(words) - _n + 1):
                    _raw = ' '.join(words[_i:_i + _n])
                    _lem = ' '.join(keyword_lemmas[_i:_i + _n])
                    _rk = None
                    for _v in (_raw, _raw.replace(' ', '-'), _lem):
                        if _v in self._gb_regions:
                            _rk = _v
                            break
                        if _v in self._gb_region_lemma:
                            _rk = self._gb_region_lemma[_v]
                            break
                    if _rk is None or any(_x in _region_cover for _x in words[_i:_i + _n]):
                        continue
                    _rcs = self._gb_regions.get(_rk, {})
                    if country_l in _rcs or self._region_is_own_place(_rk, country_l):
                        _region_cover.update(words[_i:_i + _n])
                        _region_cover.update(keyword_lemmas[_i:_i + _n])
                    # Чужой регион из базы сам по себе ключ не режет: названия регионов совпадают с моделями
                    # и брендами («санта фе» — провинция Аргентины и Hyundai, «юкон» — территория Канады
                    # и GMC). Чужое гео по-прежнему ловят проверки городов, стран и районов.

        # ОДИН проход по words_set: abbreviations, countries, manual_small_cities, regions
        for w in words_set:
            if w in _region_cover:  # gb_0.4 (С1): слово своего составного региона
                continue
            # G4/G6 guards: если слово — часть имени улицы или ЖК, не блокируем
            _lemma_w = lemmas_map.get(w, w)
            if _g_is_street(w, _lemma_w, _word_positions, words):
                continue
            if _g_is_complex(w, _word_positions, words):
                continue

            if w in self.city_abbreviations:
                # if self.city_abbreviations[w] != country_l:   # до С5 шаг 2
                if self.city_abbreviations[w] != country_l and not _c5_ok(self.city_abbreviations[w], w):
                    _p['static'] = time.perf_counter() - _t1
                    return False, f"сокращение города '{w}' ({self.city_abbreviations[w]})", f"{self.city_abbreviations[w]}_abbreviations", _p

            if w in self.countries:
                if self.countries[w] != country_l:
                    if _c5:
                        # С5 шаг 2: «в германию», «из германии», страна сида, своё место — не режем;
                        # «в германии» (место услуги) и голое «германия» — режем
                        if not _c5_ok(self.countries[w], w, _lemma_w):
                            _p['static'] = time.perf_counter() - _t1
                            # return False, f"страна '{w}' ({self.countries[w]})", f"{self.countries[w]}_countries", _p   # до бага 8
                            return False, f"страна '{self._reason_country_word(w, _lemma_w)}' ({self.countries[w]})", f"{self.countries[w]}_countries", _p
                    # до С5 шаг 2 (остаётся при C5_OFF=1):
                    # БАГ 3: "в германии" / "из польши" — предложный контекст, не мусор
                    elif w in _words_after_prep:
                        pass  # разрешаем
                    else:
                        _p['static'] = time.perf_counter() - _t1
                        # return False, f"страна '{w}' ({self.countries[w]})", f"{self.countries[w]}_countries", _p   # до бага 8
                        return False, f"страна '{self._reason_country_word(w, _lemma_w)}' ({self.countries[w]})", f"{self.countries[w]}_countries", _p

            if w in self.manual_small_cities:
                city_country = self.manual_small_cities[w]
                if city_country == 'unknown':
                    _p['static'] = time.perf_counter() - _t1
                    return False, f"неизвестный объект '{w}'", "unknown", _p
                # if city_country != country_l:   # до С5 шаг 2
                if city_country != country_l and not _c5_ok(city_country, w, _lemma_w):
                    _p['static'] = time.perf_counter() - _t1
                    return False, f"малый город '{w}' ({city_country})", f"{city_country}_small_cities", _p

            if w in self.regions:
                # if self.regions[w] != country_l:  # до bpr_0.1
                # bpr_0.1 (Р4): регион чужой страны, но в стране прогона есть свой город с тем же именем —
                # не режем как регион: «ремонт телефонов алтай» (KZ) — город Алтай (KZ, 45k).
                # «республика алтай», «горный алтай» режутся проверкой биграмм ниже.
                # if self.regions[w] != country_l and not self._region_is_own_place(w, country_l):   # до С5 шаг 2
                if (self.regions[w] != country_l and not self._region_is_own_place(w, country_l)
                        and not _c5_ok(self.regions[w], w, _lemma_w)):
                    _p['static'] = time.perf_counter() - _t1
                    return False, f"регион '{w}' ({self.regions[w]})", f"{self.regions[w]}_regions", _p
            elif w in self._gb_regions:
                # gb_0.4 (С1): регион из общей гео-базы. Свой — его слово дальше не проверяется как город
                # («флорида» в US — штат, а не город на Кубе). Чужой сам по себе не режет (см. выше).
                _rcs = self._gb_regions[w]
                if country_l in _rcs or self._region_is_own_place(w, country_l):
                    _region_cover.add(w)
                    _region_cover.add(_lemma_w)
                    continue

        # Districts и биграмы регионов — только если в ключе есть потенциальный district/region
        words_in_districts = [w for w in words if w in self.districts]
        has_region_bigram = any(w in self.regions for w in words_set)

        word_bigrams = []
        our_city_bigrams = set()

        if words_in_districts or has_region_bigram:
            # Биграмы нужны — строим лениво
            word_bigrams = self._extract_ngrams(words, 2)
            for bg in word_bigrams:
                # if self._find_in_country(bg, country):                      # до FIX #2
                if self._find_in_country(bg, country) or self._find_in_country(bg.replace(' ', '-'), country):
                    our_city_bigrams.add(bg)
                    for part in bg.split():
                        our_city_bigrams.add(part)
            # Биграмы регионов
            for bg in word_bigrams:
                # if bg in self.regions and self.regions[bg] != country_l:   # до С5 шаг 2
                if (bg in self.regions and self.regions[bg] != country_l
                        and not _c5_ok(self.regions[bg], bg.split()[0])):
                    _p['static'] = time.perf_counter() - _t1
                    return False, f"регион '{bg}' ({self.regions[bg]})", f"{self.regions[bg]}_regions", _p

        # П1 Баг A: слова из seed никогда не блокируем как район
        _seed_words_set = set(re.findall(r'[а-яёa-z0-9-]+', seed.lower())) if seed else set()

        for w in words_in_districts:
            if w in _region_cover:  # gb_0.4 (С1): слово своего региона — не чужой район
                continue
            dist_country = self.districts[w]
            if dist_country != country_l:
                # Баг A: слово из seed → не район
                if w in _seed_words_set:
                    continue
                _lemma_w = lemmas_map.get(w, w)
                if _lemma_w in _seed_words_set:
                    continue
                # G4: adj-форма + street_marker справа → улица, не чужой район
                if _g_is_street(w, _lemma_w, _word_positions, words):
                    continue
                # G6: жк/мкр слева → имя ЖК, не чужой район
                if _g_is_complex(w, _word_positions, words):
                    continue
                # БАГ 2: ASCII короткое слово (≤4) = бренд-суффикс/модель, не район
                # покрывает: se, pro, gold, m21, s21, a52
                if w.isascii() and w.isalnum() and len(w) <= 4:
                    continue
                # FIX 2026-11-28 #3: латиница при кириллическом сиде — бренд, не район («wellington» → район (us))
                if (os.environ.get("BPF_FIX_OFF", "").strip() != "1" and seed and re.search(r'[а-яёіїєґ]', seed.lower())
                        and re.search(r'[a-z]', w) and not re.search(r'[а-яёіїєґ]', w)):
                    continue
                # Population guard: слово в districts но population < 50k → скорее бренд/модель
                # "honda" → Honda (CO, JP, 28k) → бренд, не район
                # НО: если слово НЕ похоже на бренд (кириллица, длинное, нет в brand list),
                # то это реальный район чужого города который просто не в cities-базе
                # (юнусабад, чиланзар, лошица — районы больших городов).
                # Brand-like guard (_is_brand_like) защищает от ложных срабатываний.
                if self.population_cache.get(w, 0) < 50000:
                    if self._is_brand_like(w):
                        continue  # реально похоже на бренд → пропускаем
                    # Иначе это редкий район — продолжаем проверку
                    # (дальнейшие guard'ы всё ещё применяются)
                # Баг B: известное слово без Geox → нарицательное, не район
                if self._get_word_features(w, language)['skip_geo']:
                    continue
                # Бытовое существительное-омоним (боль/сок/ёж/ёлка) — не район,
                # даже при pop>=50k (alt-name наследует население города-хоста).
                # Реальные районы — имена собственные/прилагательные → POS!=NOUN.
                if self._is_everyday_noun(w, language):
                    continue
                if w in our_city_bigrams:
                    continue
                if self._find_in_country(w, country):
                    continue
                if self._is_common_noun(w, language):
                    continue
                has_target_city = any(
                    self.all_cities_global.get(other_w) == country_l
                    for other_w in words_set - {w}
                )
                if has_target_city:
                    continue
                # С5 шаг 2: район страны сида, как направление или при своём месте в ключе — не режем
                if _c5_ok(dist_country, w, _lemma_w):
                    continue
                _p['static'] = time.perf_counter() - _t1
                # return False, f"район '{w}' ({dist_country})", "districts", _p   # до бага 8
                return False, self._reason_district(w, dist_country), "districts", _p

        _p['static'] = time.perf_counter() - _t1
        _t2 = time.perf_counter()

        # Позитивный гейтинг: только токены с гео-признаком + биграмы рядом с ними
        search_items = self._build_geo_candidates(words, lemmas_map, seed_cities)

        # FIX 2026-11-28 #2 (Andrew «да»): составной город ЦЕЛЕВОЙ страны, написанный через пробел.
        # В базе «каменец-подольский» (UA, 97 908) лежит через дефис; ключ «каменец подольский» давал
        # unigram «каменец» → Каменец (BY, 8 114) → срез. Части такого составного города не блокируем.
        # (В FAST PRE-CHECK дефисный вариант биграммы уже проверяется, здесь — нет.)
        _own_compound_parts = set()
        _own_compound_parts.update(_region_cover)  # gb_0.4 (С1): слова своего региона — не города
        for _i in range(len(words) - 1):
            for _bg in (f"{words[_i]} {words[_i + 1]}", f"{keyword_lemmas[_i]} {keyword_lemmas[_i + 1]}"):
                if self._find_in_country(_bg, country) or self._find_in_country(_bg.replace(' ', '-'), country):
                    _own_compound_parts.update((words[_i], words[_i + 1], keyword_lemmas[_i], keyword_lemmas[_i + 1]))
                    break

        # FIX 2026-11-28 #3 (Andrew «да», его правило): сид написан кириллицей → слово латиницей в ключе —
        # бренд/модель, а не география. «royal london», «hamilton», «daniel wellington» резались как
        # Лондон / Гамильтон / Веллингтон. Откат всех трёх правок: SEED-независимо — переменная BPF_FIX_OFF=1.
        _fix_on = os.environ.get("BPF_FIX_OFF", "").strip() != "1"
        _seed_is_cyr = bool(re.search(r'[а-яёіїєґ]', seed.lower())) if seed else False
        def _latin_brand(_tok: str) -> bool:
            return (_fix_on and _seed_is_cyr and bool(re.search(r'[a-z]', _tok))
                    and not re.search(r'[а-яёіїєґ]', _tok))

        # search_items готов

        # Строим our_city_lemmas и keyword_has_target_city за один проход
        our_city_lemmas = set()
        keyword_has_target_city = False

        for w in words_set:
            if self._find_in_country(w, country):
                keyword_has_target_city = True
                lemma = lemmas_map.get(w, w)
                if lemma != w:
                    our_city_lemmas.add(lemma)

        _cnt_total = len(search_items)
        _cnt_skip_geo = 0
        _cnt_not_in_db = 0
        _cnt_checked = 0
        _t_skip_geo_total = 0.0
        _t_common_noun_total = 0.0
        # Накапливаем в instance для суммарного лога в filter_batch
        if not hasattr(self, '_last_search_stats'):
            self._last_search_stats = {}
        self._last_search_stats['total'] = self._last_search_stats.get('total', 0) + _cnt_total

        for item in search_items:
            item_normalized = self._get_lemma(item, language)

            # bpf_p3 (2026-12-13, П3): слово сида — якорь запроса, не чужой город (для районов то же
            # правило — «П1 Баг A» выше). «каспи рассрочка айфон» (KZ): «каспи» = Каспи (GE, 12k) —
            # резался весь прогон. Название целевой страны — своя страна, не одноимённый чужой город:
            # «армения» = Armenia (CO, 304k) резала «имплантация зубов в армении» в AM-прогоне.
            if item in _seed_words_set or item_normalized in _seed_words_set:
                continue
            if country_l.upper() in (_FD_COUNTRIES.get(item), _FD_COUNTRIES.get(item_normalized)):
                continue

            # FIX (priority restructure): ранний лукап в all_cities_global ПЕРЕД pymorphy-эвристиками.
            # Если слово/лемма уже в БД с известной страной — это город по определению базы,
            # и pymorphy-эвристики skip_geo / is_common_noun не должны его отпускать.
            # Раньше слова: щербинка/RU, дачное/RU, целина/RU, лазаревское/RU, заречный/RU,
            # яровое/RU, октябрьский/RU, железнодорожный/RU, яссы/RO, щучин/BY, горки/BY и др.
            # терялись на skip_geo (ADJF/NOUN inan без Geox в top-parse) ещё до блока проверки.
            _in_db = (self.all_cities_global.get(item) is not None or
                      (item_normalized != item and self.all_cities_global.get(item_normalized) is not None))

            # Geox guard — только для unigrams И только если слово НЕ в БД как известный город
            if not _in_db and ' ' not in item and '-' not in item:
                _tsg = time.perf_counter()
                _skip = self._should_skip_geo_check(item, language)
                _t_skip_geo_total += time.perf_counter() - _tsg
                if _skip:
                    _cnt_skip_geo += 1
                    continue

            # G4/G6: если item — часть улицы/района в seed_city или имя ЖК → не блокируем
            if ' ' not in item and '-' not in item:
                if _g_is_street(item, item_normalized, _word_positions, words):
                    continue
                # У1: начальная форма слова-улицы с номером дома («пушкин» из «пушкина 75»)
                if item in _u1_lemmas:
                    continue
                if _g_is_complex(item, _word_positions, words):
                    continue

            # PRIORITY 1: СВОЙ ГОРОД (целевая страна) — пропускаем
            is_our_city = self._find_in_country(item, country)
            if not is_our_city and item_normalized != item:
                is_our_city = self._find_in_country(item_normalized, country)
            if is_our_city:
                continue

            # bpr_0.1 (2026-12-13, Р4): регион своей страны из списка регионов — не чужой город.
            # «ремонт телефонов алтай» (RU): регион 'алтай' (ru) резался как «город в CN» (Altay, 190k).
            if country_l in (self.regions.get(item), self.regions.get(item_normalized)):
                continue

            # PRIORITY 2: ЧУЖОЙ ГОРОД (другая страна)
            found_country = self.all_cities_global.get(item_normalized) or self.all_cities_global.get(item)

            if not found_country:
                _cnt_not_in_db += 1

            if found_country and found_country != country.lower():
                _cnt_checked += 1

                if _fix_on:
                    # FIX #3: латиница при кириллическом сиде — не география
                    if _latin_brand(item):
                        continue
                    # FIX #2: часть составного города целевой страны
                    if item in _own_compound_parts or item_normalized in _own_compound_parts:
                        continue
                    # FIX #1: свой район важнее чужого города. «печерск» в districts.json — район Киева (ua),
                    # но в базе городов есть село Печерск (RU, 4 000) → резался как «город в RU».
                    # Раньше эта проверка работала только при keyword_has_target_city.
                    # ПОПРАВКА к FIX #1 (тот же день): только если чужой город МЕЛКИЙ (< 50k). В districts.json
                    # среди украинских записей есть микрорайоны-тёзки крупных чужих городов («кострома» —
                    # Кременчуг, «барселона» — Черновцы) и мусорные записи (хозяин — Шахты/Краснодар/Брест
                    # со страной ua). Без условия «доставка цветов кострома / барселона» проходили фильтр.
                    # if country.lower() in (self.districts.get(item), self.districts.get(item_normalized),
                    #                        self.districts.get(item.replace('ё', 'е'))):
                    #     continue
                    _foreign_pop = max(self.population_cache.get(item, 0) or 0,
                                       self.population_cache.get(item_normalized, 0) or 0)
                    if _foreign_pop < 50000 and country.lower() in (
                            self.districts.get(item), self.districts.get(item_normalized),
                            self.districts.get(item.replace('ё', 'е'))):
                        continue
                
                # Лемма нашего города? "лев" ← "львов" (UA)
                if item in our_city_lemmas or item_normalized in our_city_lemmas:
                    continue
                
                # FIX (priority restructure, batch 3): двойной guard для disambiguation
                # мелких городов в БД от alt-names обычных слов.
                # 
                # GUARD 1: явный ignored_words (известные омонимы — час, новый, роза, белая)
                if item_normalized in self.ignored_words or item in self.ignored_words:
                    continue

                # П18 (18.12): слово в этом пакете — часть термина ниши («сплит» в «сплит система», «монтаж
                # мульти сплит системы»), а не город Сплит (HR): статистика пакета, см. _geo_context.compound_terms
                _bc = getattr(self, '_batch_compound', None) or ()
                if ' ' not in item and (item in _bc or item_normalized in _bc):
                    continue
                
                # GUARD 2: алгоритмическое disambiguation для мелких городов.
                # Логика: 
                #   - крупный город (pop >= 50k) → доверяем БД безусловно, блокируем
                #   - мелкий город (pop < 50k) + слово 100% уверенное обычное слово
                #     (top score=1.0, известно, без Geox/Name тегов в любом parse)
                #     → это omonim, доверяем pymorphy, не блокируем
                #   - мелкий город + пограничный сигнал (score<1.0 или есть Geox в alt parse)
                #     → доверяем БД, блокируем
                # Применяется только для unigrams (биграммы редко омонимичны обычным словам).
                # ИСКЛЮЧЕНИЕ: слова из _known_cities_not_omonym — реальные города, которые
                # pymorphy ошибочно считает нарицательными (целина/лазаревское/щучин/яровое).
                # Для них omonym-guard пропускаем → foreign-блок отрабатывает по стране.
                if ' ' not in item and '-' not in item:
                    _is_known_city = (item in self._known_cities_not_omonym or
                                      item_normalized in self._known_cities_not_omonym)
                    if not _is_known_city and self._is_omonym_common(item, language):
                        # Различитель «бытовое слово vs топоним без Geox-маркера»:
                        #  • топонимы-омонимы pymorphy — субстантивированные
                        #    ПРИЛАГАТЕЛЬНЫЕ (Дачное/Заречный/Октябрьский/
                        #    Железнодорожный) → держим в блоке порогом pop>=50k;
                        #  • бытовые слова (боль/сок/ёж/ёлка) — обычные
                        #    СУЩЕСТВИТЕЛЬНЫЕ → скипаем независимо от pop, т.к. pop
                        #    у alt-name наследуется от далёкого города-хоста
                        #    (боли→Boli/CN/95k, сок→JP/250k).
                        _pos = self._get_word_features(item, language).get('pos')
                        _city_pop = max(
                            self.population_cache.get(item, 0) or 0,
                            self.population_cache.get(item_normalized, 0) or 0,
                        )
                        if _pos == 'NOUN' or _city_pop < 50000:
                            continue
                
                # FIX (priority restructure): _is_common_noun guard УБРАН в блоке foreign.
                # Сюда попадаем только когда found_country != None — то есть item уже в БД
                # как город. pymorphy-эвристика "это обычное слово" против факта в БД —
                # ложное срабатывание. Прежде так терялись щербинка/RU (NOUN inan score=0.5)
                # и горки/BY (NOUN inan score=0.58). Защита от FP для слов вроде "дом", "белая",
                # "гора" сохраняется тем, что таких слов в all_cities_global нет.
                
                # Город из сида — всегда разрешён
                if item_normalized in seed_cities or item in seed_cities:
                    continue

                # С5 шаг 2: город страны сида, город как направление («в москву»), город при своём месте в ключе
                # («авиабилеты ташкент москва») — не режем, решают L1.5–L3
                if _c5_ok(found_country, item, item_normalized, item.split()[0]):
                    continue

                # П4 (20.12, решение Andrew): «центральный район» — общее название района (во многих городах),
                # рядом слово «район/округ/микрорайон», и такой район есть в стране прогона: это район, а не
                # посёлок-тёзка из базы городов. Не режем, решает L3 (метка С5: VALID не выше GREY). Название,
                # которое районом есть только в чужих странах, режется, как раньше; «метро …» правило не трогает.
                if self._p4_generic_district(item, item_normalized, words, lemmas_map, country_l):
                    _p['c5_intl'] = True
                    _p['p4_district'] = True
                    continue
                
                # В запросе есть город НАШЕЙ страны — проверяем районы и бренды
                if keyword_has_target_city:
                    item_no_yo = item.replace('ё', 'е')
                    dist_variants = [
                        self.districts.get(item),
                        self.districts.get(item_normalized),
                        self.districts.get(item_no_yo),
                    ]
                    if country.lower() in dist_variants:
                        continue
                    if any(d is not None for d in dist_variants):
                        continue
                    # gb_0.8 (2026-12-13, по повтору t11): общее название района (во многих городах) — тоже
                    # район. Вид районов (_DistrictView) для таких названий отвечает «не район» (чтобы они не
                    # считались чужими), а здесь вопрос другой: есть ли такой район вообще. Без этого
                    # «купить квартиру на северном проспекте ереван» резалось как «город в RU».
                    _rawd = getattr(self.districts, '_raw', None)
                    if _rawd is not None and any(v in _rawd for v in (item, item_normalized, item_no_yo)):
                        continue
                    if not self._is_real_city_not_brand(item, found_country):
                        continue
                
                # PRIORITY 3: реальный город или спорное слово (бренд)?
                is_real_city = self._is_real_city_not_brand(item, found_country)
                
                if is_real_city:
                    # П19 (21.12, Andrew: «решить проблему со старым городом»): общее название района без города
                    # в общей гео-базе — не чужой город. Не режем, решает L3 (метка С5: VALID не выше GREY), как в П4.
                    if self._p19_generic_not_city(item, item_normalized):
                        _p['c5_intl'] = True
                        continue
                    reason = f"Слово '{item}' — это город в {found_country.upper()}, а мы парсим {country.upper()}"
                    self._geo_hit_cache.add(item)  # следующие ключи батча сразу увидят этот город
                    _p['search'] = time.perf_counter() - _t2
                    return False, reason, f"{found_country}_cities", _p
                
                # Спорное слово (is_real_city=False — уже определено как бренд/не-город)
                # 'ios', 'pro', 'сплит' — не реальные города → разрешаем
                continue
            
            # Город не найден — проверяем на обычное существительное
            if self._is_common_noun(item_normalized, language):
                continue
        
        if not self._is_grammatically_valid(keyword, language):
            _p['search'] = time.perf_counter() - _t2
            return False, "неправильная грамматическая форма", "grammar", _p

        # С5 19.12: метка для L0 — видел ли батч-фильтр своё место рядом с пропущенным чужим. Нет — значит,
        # пропущено только направление, и чужое место без направления, найденное L0, режется
        if _c5 and _p.get('c5_intl'):
            _own_all = self._c5_own_place_words(words_set, country, _region_cover)
            _p['c5_own'] = any(_o not in _c5_ex_words for _o in _own_all)
            if _p.get('p4_district'):   # П4: общий район своей страны — своё место
                _p['c5_own'] = True

        # С5 19.12 (решение Andrew): маршрут между двумя чужими местами, а своего места в ключе нет
        # («доставка цветов в сша из россии» в AM) — это не наш регион: режется, в L3 не уходит
        if _c5 and len(_c5_dir_places) >= 2 and _c5_route_ff_on():
            _own_w = self._c5_own_place_words(words_set, country, _region_cover)
            if not any(_o not in _c5_dir_excl for _o in _own_w):
                _p['search'] = time.perf_counter() - _t2
                return (False, f"маршрут между чужими местами (С5): {', '.join(sorted(_c5_dir_places))}",
                        "c5_foreign_route", _p)

        _p['search'] = time.perf_counter() - _t2
        # Накапливаем суммарную статистику
        self._last_search_stats['total'] = self._last_search_stats.get('total', 0) + _cnt_total
        self._last_search_stats['skip_geo'] = self._last_search_stats.get('skip_geo', 0) + _cnt_skip_geo
        self._last_search_stats['not_in_db'] = self._last_search_stats.get('not_in_db', 0) + _cnt_not_in_db
        self._last_search_stats['checked'] = self._last_search_stats.get('checked', 0) + _cnt_checked
        self._last_search_stats['skip_geo_t'] = self._last_search_stats.get('skip_geo_t', 0) + _t_skip_geo_total
        self._last_search_stats['common_noun_t'] = self._last_search_stats.get('common_noun_t', 0) + _t_common_noun_total
        return True, "", "", _p

    def _build_geo_candidates(self, words: List[str], lemmas_map: Dict[str, str],
                               seed_cities: Set[str]) -> List[str]:
        """
        Позитивный гейтинг: строим кандидатов на гео только из подозрительных токенов.
        Биграмы строятся только рядом с unigram-кандидатом или если целиком в geo-индексе.
        Это заменяет search_items из ВСЕХ токенов — убирает мусор без риска потерять
        составные города ("нижний новгород", "белая церковь").
        """
        candidates = []
        unigram_flags = []  # True если words[i] является кандидатом

        for w in words:
            lemma = lemmas_map.get(w, w)
            # Token-with-dash check: re.findall(r'[а-яёa-z0-9-]+') не разделяет
            # "комсомольск-на-амуре" — это один token, который лежит в city_multi_index,
            # а не в city_unigram_index. Без проверки multi-index такой token теряется
            # как candidate. Те же кейсы: "йошкар-ола", "ростов-на-дону" и т.п.
            is_candidate = (
                w in self.explicit_geo_index or
                lemma in self.explicit_geo_index or
                w in self.city_unigram_index or
                lemma in self.city_unigram_index or
                w in self.city_multi_index or
                lemma in self.city_multi_index or
                w in seed_cities or
                lemma in seed_cities or
                w in self._geo_hit_cache or
                lemma in self._geo_hit_cache
            )
            unigram_flags.append(is_candidate)
            if is_candidate:
                candidates.append(w)
                if lemma != w:
                    candidates.append(lemma)

        # Биграмы: оба компонента кандидаты ИЛИ биграмма целиком в geo-индексе.
        # "нижний новгород" → в city_multi_index → OK даже если компоненты не кандидаты.
        # "ремонт харьков" → харьков=кандидат, ремонт=нет → НЕ строим биграмму.
        for i in range(len(words) - 1):
            w1, w2 = words[i], words[i + 1]
            l1 = lemmas_map.get(w1, w1)
            l2 = lemmas_map.get(w2, w2)
            bg = f"{w1} {w2}"
            bg_lemma = f"{l1} {l2}"

            # Space↔dash: "южно курильск" → "южно-курильск" в индексе.
            bg_dash = bg.replace(' ', '-')

            in_multi = (
                bg in self.city_multi_index or
                bg_lemma in self.city_multi_index or
                bg_dash in self.city_multi_index or
                bg in self.explicit_geo_index or
                bg_lemma in self.explicit_geo_index
            )
            both_candidates = unigram_flags[i] and unigram_flags[i + 1]

            if in_multi or both_candidates:
                candidates.append(bg)
                if '-' not in bg:
                    candidates.append(bg.replace(' ', '-'))
                if bg_lemma != bg:
                    candidates.append(bg_lemma)
                    if '-' not in bg_lemma:
                        candidates.append(bg_lemma.replace(' ', '-'))

        # Триграмы: space-форма ИЛИ dash-форма ("комсомольск на амуре" → "комсомольск-на-амуре").
        for i in range(len(words) - 2):
            tg = f"{words[i]} {words[i+1]} {words[i+2]}"
            tg_dash = tg.replace(' ', '-')
            if (tg in self.city_multi_index or
                tg_dash in self.city_multi_index or
                tg in self.explicit_geo_index):
                candidates.append(tg)
                if '-' not in tg:
                    candidates.append(tg_dash)

        return list(dict.fromkeys(candidates))

    def _get_word_features(self, word: str, language: str) -> dict:
        """
        Единый морфоразбор слова: один вызов morph.parse вместо 2-3 отдельных.
        Возвращает dict с lemma, skip_geo, is_common_noun, is_omonym_common.
        Кэшируется в _word_features_cache (персистентный между запросами).
        """
        cache_key = (word, language)
        if cache_key in self._word_features_cache:
            return self._word_features_cache[cache_key]

        features = {'skip_geo': False, 'is_common_noun': False, 'is_omonym_common': False, 'pos': None}

        if not self._has_morph or language not in ['ru', 'uk']:
            self._word_features_cache[cache_key] = features
            return features

        morph = self.morph_ru if language == 'ru' else self.morph_uk
        try:
            parses = morph.parse(word)
            if parses:
                best = parses[0]
                tag_str = str(best.tag)
                pos = best.tag.POS
                features['pos'] = pos
                # skip_geo: служебные части речи или известное слово без Geox
                if pos in ('CONJ', 'PREP', 'PRCL', 'INTJ'):
                    features['skip_geo'] = True
                elif morph.word_is_known(word):
                    has_geox = any('Geox' in str(p.tag) for p in parses)
                    if not has_geox:
                        features['skip_geo'] = True

                # is_common_noun: обычное нарицательное слово языка.
                # Требуем word_is_known: pymorphy3 даёт NOUN-разбор любому слову
                # через эвристики ("калач-на-дону" → NOUN inan score=1.0), и без
                # этого guard составные топонимы ошибочно классифицируются как нарицательные.
                if not features['skip_geo'] and word.islower() and morph.word_is_known(word):
                    if not any(m in tag_str for m in ('Geox', 'Name', 'Surn', 'Patr', 'Orgn')):
                        if 'ADJF' in tag_str:
                            if ('Qual' in tag_str and best.score >= 0.4) or best.score >= 0.6:
                                features['is_common_noun'] = True
                        elif 'NOUN' in tag_str:
                            features['is_common_noun'] = 'inan' in tag_str and best.score >= 0.5

                # is_omonym_common: disambiguation для мелких городов в БД vs alt-names обычных слов.
                # Сигнал: pymorphy НЕ помечает слово тегом Geox ни в одном parse →
                # это не топоним. Name/Surn/Patr/Orgn — НЕ Geox (они для имён людей вроде "Роза",
                # "Яссы" как имена; для нас это omonim-сигнал, а не гео).
                # Условие срабатывания: word_is_known + no Geox в любом parse.
                # Покрывает: час, новый, роза, белая, салон, виды, дом, дача, ... — всё что
                # pymorphy уверенно не считает топонимом. Защита от FP геонеймс-alt-names.
                # FN для мелких городов без Geox-маркера в pymorphy (лазаревское, целина, щучин,
                # яровое) — компромисс: лучше потерять 4 редких кейса чем ловить FP в каждой нише.
                if word.islower() and morph.word_is_known(word):
                    has_geox = any('Geox' in str(p.tag) for p in parses)
                    if not has_geox:
                        features['is_omonym_common'] = True
        except:
            pass

        self._word_features_cache[cache_key] = features
        return features

    def _is_common_noun(self, word: str, language: str) -> bool:
        return self._get_word_features(word, language)['is_common_noun']

    def _should_skip_geo_check(self, word: str, language: str) -> bool:
        return self._get_word_features(word, language)['skip_geo']

    def _is_omonym_common(self, word: str, language: str) -> bool:
        return self._get_word_features(word, language)['is_omonym_common']

    def _is_everyday_noun(self, word: str, language: str) -> bool:
        """True если pymorphy уверенно знает слово как нарицательное СУЩЕСТВИТЕЛЬНОЕ
        без Geox ни в одном разборе (боль/сок/ёж/ёлка). Такие слова нельзя
        блокировать как гео: они цепляются за мусорные alt-names далёких городов
        (боли→Boli/CN/95k, сок→JP/250k, боль→Baule/FR), причём pop наследуется от
        города-хоста, поэтому порог 50k их не отсекает.
        Топонимы-омонимы, которые pymorphy не метит Geox, — это субстантивированные
        ПРИЛАГАТЕЛЬНЫЕ (Дачное/Заречный/Октябрьский/Железнодорожный) → POS!=NOUN →
        сюда НЕ попадают и остаются под foreign-блоком по порогу pop>=50k.
        _known_cities_not_omonym (целина/лазаревское/яровое/щучин) исключены явно."""
        if word in self._known_cities_not_omonym:
            return False
        f = self._get_word_features(word, language)
        return f.get('is_omonym_common', False) and f.get('pos') == 'NOUN'

    def _extract_cities_from_seed(self, seed: str, country: str, language: str) -> Set[str]:
        """🔥 FIX: Извлекает города из seed БЕЗ фильтра по стране.
        Population guard: слово добавляется в seed_cities только если population >= 50k.
        Это исключает нарицательные слова ("дом"→Dome GH, "нива"→мелкий город)
        которые иначе триггерят ранний PASS на строке 516.
        """
        if not self._has_morph:
            return set()
        
        seed_cities = set()
        words = re.findall(r'[а-яёa-z0-9-]+', seed.lower())
        
        # FIX 2026-11-28 (Andrew «да»): слово сида считается городом, только если оно топоним по той же
        # проверке, что применяется к словам ключей (_should_skip_geo_check: известное слово без Geox —
        # не топоним). Без неё сид «ремонт часов» давал seed_cities={'час'}: «часов» → лемма «час»,
        # а в базе есть город Час (Индия, 141 640 жителей, порог 50k пройден). Дальше ранний PASS
        # «в ключе есть город сида» выключал гео-проверку для ВСЕХ ключей со словом «часов»:
        # «ремонт часов пенза / москва / минск» проходили BPF. Откат — блок ниже (до FIX).
        # for word in words:
        #     # Population guard: только города с population >= 50k попадают в seed_cities
        #     if word in self.all_cities_global:
        #         if self.population_cache.get(word, 0) >= 50000:
        #             logger.debug(f"[BPF] seed_city WORD '{word}' -> {self.all_cities_global[word]}")
        #             seed_cities.add(word)
        #
        #     lemma = self._get_lemma(word, language)
        #     if lemma in self.all_cities_global:
        #         if self.population_cache.get(lemma, 0) >= 50000:
        #             logger.debug(f"[BPF] seed_city LEMMA '{lemma}' <- '{word}' "
        #                          f"-> {self.all_cities_global[lemma]}")
        #             seed_cities.add(lemma)
        for word in words:
            # Population guard: только города с population >= 50k попадают в seed_cities
            if word in self.all_cities_global:
                if self.population_cache.get(word, 0) >= 50000 and not self._should_skip_geo_check(word, language):
                    logger.debug(f"[BPF] seed_city WORD '{word}' -> {self.all_cities_global[word]}")
                    seed_cities.add(word)
            
            lemma = self._get_lemma(word, language)
            if lemma in self.all_cities_global:
                if (self.population_cache.get(lemma, 0) >= 50000
                        and not self._should_skip_geo_check(lemma, language)
                        and not self._should_skip_geo_check(word, language)):
                    logger.debug(f"[BPF] seed_city LEMMA '{lemma}' <- '{word}' "
                                 f"-> {self.all_cities_global[lemma]}")
                    seed_cities.add(lemma)
        
        bigrams = self._extract_ngrams(words, 2)
        for bigram in bigrams:
            if bigram in self.all_cities_global:
                logger.debug(f"[BPF] seed_city BIGRAM '{bigram}' -> {self.all_cities_global[bigram]}")
                seed_cities.add(bigram)
        
        return seed_cities

    def _batch_lemmatize(self, words: Set[str], language: str) -> Dict[str, str]:
        if not self._has_morph:
            return {w: w for w in words}

        morph = self.morph_ru if language == 'ru' else self.morph_uk
        lemmas = {}

        for word in words:
            # Пропускаем мусор до лемматизации
            if len(word) < 3 or word.isdigit() or word in self.ignored_words:
                lemmas[word] = word
                continue
            # Если слово уже есть в базе городов напрямую — лемматизация не нужна
            if word in self.all_cities_global:
                lemmas[word] = word
                continue
            lemma = self._get_lemma(word, language, morph)
            lemmas[word] = lemma

        return lemmas

    def _get_lemma(self, word: str, language: str, morph=None) -> str:
        if not self._has_morph:
            return word

        cache_key = (word, language)
        if cache_key in self._lemma_cache:
            return self._lemma_cache[cache_key]

        if morph is None:
            morph = self.morph_ru if language == 'ru' else self.morph_uk

        result = word
        try:
            parsed = morph.parse(word)
            if parsed:
                result = parsed[0].normal_form
        except:
            pass

        self._lemma_cache[cache_key] = result
        return result

    def _extract_ngrams(self, words: List[str], n: int = 2) -> List[str]:
        if len(words) < n:
            return []
        return [" ".join(words[i:i+n]) for i in range(len(words) - n + 1)]

    def _is_grammatically_valid(self, keyword: str, language: str) -> bool:
        return True  # Временная полная амнистия, чтобы спасти ключи


# ============================================
# DISTRICTS
# ============================================

DISTRICTS_MINSK = {
    "уручье": "by",
    "шабаны": "by",
    "каменная горка": "by",
    "серебрянка": "by"
}

DISTRICTS_TASHKENT = {
    "чиланзар": "uz",
    "юнусабад": "uz",
    "сергели": "uz",
    "яккасарай": "uz"
}

DISTRICTS_EXTENDED = {**DISTRICTS_MINSK, **DISTRICTS_TASHKENT}
