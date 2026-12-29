"""
FGS Parser API - Semantic keyword research with geo-filtering1
"""

from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel
from typing import List, Dict, Optional
import os
import httpx
import asyncio
import time
import random
import re
import logging
from difflib import SequenceMatcher

from filters import (
    BatchPostFilter, 
    DISTRICTS_EXTENDED,
    filter_infix_results,
    filter_relevant_keywords,
    filter_geo_garbage,
    apply_pre_filter,  # ← санитарная очистка парсинга (ДО гео-фильтра)
    apply_l0_filter,   # ← L0 классификатор хвостов (ПОСЛЕ всех фильтров)
    apply_l1_5_filter, # ← L1.5 Domain Anchor Filter v1 (между L0 и L2)
    apply_l1_5_filter_v2, # ← L1.5 v2 — E5-large + invertedlogic (опционально)
    apply_l2_filter,   # ← L2 Tri-Signal классификатор (PMI + Centroid + L0 signals)
    apply_l2_5_filter, # ← L2.5 Gemini Flash-Lite чистка валидов (между L2 и L3)
    L2_5Config,        # ← конфигурация L2.5
    apply_l3_filter,   # ← L3 DeepSeek LLM классификатор (финальная GREY)
    L3Config,          # ← конфигурация L3
    group_valid_keywords,  # ← группировка VALID по детекторным сигналам
)
from filters.seedless_action_gate import apply_seedless_action_gate  # sag_0.1: шаг «действие сида» после L1.5
from filters.geo_garbage_filter import _GEO_POPULATION_CACHE  # population cache для BPF
from filters.function_detectors import _CITY_NORMALIZE as _SPELL_CITY_NAMES, _COUNTRIES as _SPELL_COUNTRIES  # sp_0.1 (П1)
from geo import generate_geo_blacklist_full
from config import USER_AGENTS, WHITELIST_TOKENS, MANUAL_RARE_CITIES, FORBIDDEN_GEO
from utils.normalizer import normalize_keywords
from utils.tracer import FilterTracer
from parser.suffix_endpoint import register_suffix_endpoint, get_suffix_parser  # ← Suffix Map парсер v1.0
from parser.prefix_endpoint import register_prefix_endpoint, get_prefix_parser  # ← Prefix Map парсер v1.0
from parser.infix_endpoint import register_infix_endpoint, get_infix_parser    # ← Infix Map парсер v2.6
from parser.morph_endpoint import register_morph_endpoint                       # ← Morph Map Parser v1.0
from clustering_test.endpoint import register_clustering_test_endpoint          # ← Clustering Test (LLM-кластеризация хвостов)
# --- Релевантный поиск: калибровочный стенд (роутер + страница /relevant-test) ---
try:
    from utils.relevant_search_test import router as relevant_router      # файл в utils/
except ImportError:
    from relevant_search_test import router as relevant_router            # файл в корне


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

normalizer_logger = logging.getLogger("GoldenNormalizer")
normalizer_logger.setLevel(logging.DEBUG)
normalizer_logger.propagate = True

import nltk
from nltk.stem import SnowballStemmer

try:
    from natasha import Segmenter, MorphVocab, NewsEmbedding, NewsNERTagger, Doc
    NATASHA_AVAILABLE = True
except ImportError:
    NATASHA_AVAILABLE = False
    print("⚠️ Natasha не установлена. EntityLogicManager будет работать только с жёстким кешем.")

try:
    nltk.download('punkt', quiet=True)
    nltk.download('stopwords', quiet=True)
except Exception as e:
    print(f"Warning: Could not download NLTK data: {e}")

import pymorphy3

app = FastAPI(
    title="FGS Parser API",
    version="10.0.0",
    description="7 методов | 3 sources | Batch Post-Filter | L0 + L2 + L3 Classifiers | Suffix Map v1.0"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*", "null"],   # "null" — для file:// локальных HTML
    allow_origin_regex='.*',
    allow_credentials=False,       # credentials несовместимы с allow_origins=["*"]
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(relevant_router)  # релевантный поиск: /relevant-test + /api/relevant-test

@app.options("/{rest_of_path:path}")
async def preflight_handler():
    return {}

@app.get("/debug/proxy-status")
async def proxy_status():
    try:
        from utils.proxy_pool import ProxyPool
        return ProxyPool.status()
    except ImportError:
        return {"status": "disabled", "reason": "proxy_pool не найден"}

# ═══ SUFFIX MAP PARSER v1.0 ═══
register_suffix_endpoint(app)

# ═══ SUFFIX MAP EN (исследовательский английский суффикс-парсер): /api/suffix-map-en, /status, /trace, /file ═══
# Подключается отдельно от русского /api/suffix-map. Сбой импорта не должен ронять сервис — только сообщение в лог.
try:
    from parser.suffix_endpoint_en import register_suffix_en_endpoint
    register_suffix_en_endpoint(app)
except Exception as _suffix_en_err:  # noqa: BLE001
    print(f"[suffix-map-en] не подключён: {_suffix_en_err!r}")

# ═══ PREFIX MAP EN (английский префикс-парсер): /prefix-en, /api/prefix-map-en, /status, /trace, /file, /batch ═══
# Отдельный файл со своей папкой прогонов; суффиксные маршруты и сырьё не затрагиваются.
# Сбой импорта не должен ронять сервис — только сообщение в лог.
try:
    from parser.prefix_endpoint_en import register_prefix_en_endpoint
    register_prefix_en_endpoint(app)
except Exception as _prefix_en_err:  # noqa: BLE001
    print(f"[prefix-map-en] не подключён: {_prefix_en_err!r}")

# ═══ INFIX MAP EN (английский инфикс-парсер): /infix-en, /api/infix-map-en, /status, /trace, /file, /batch ═══
# Отдельный файл со своей папкой прогонов; маршруты и сырьё суффикса и префикса не затрагиваются.
# Сбой импорта не должен ронять сервис — только сообщение в лог.
try:
    from parser.infix_endpoint_en import register_infix_en_endpoint
    register_infix_en_endpoint(app)
except Exception as _infix_en_err:  # noqa: BLE001
    print(f"[infix-map-en] не подключён: {_infix_en_err!r}")

# ═══ MISSED MAP EN (упущенные ключи суффикса и префикса): /missed-en, /api/missed-map-en, /status, /trace, /file, /batch ═══
# Отдельный файл со своей папкой прогонов; маршруты и сырьё суффикса, префикса и инфикса не затрагиваются.
# Сбой импорта не должен ронять сервис — только сообщение в лог.
try:
    from parser.missed_endpoint_en import register_missed_en_endpoint
    register_missed_en_endpoint(app)
except Exception as _missed_en_err:  # noqa: BLE001
    print(f"[missed-map-en] не подключён: {_missed_en_err!r}")

# ═══ KEYCHECK EN (проверка ключей на «живость»): /api/keycheck-en/job, /keys, /start, /status, /stop, /result, /jobs ═══
# Отдельный модуль (решение Andrew 09.12.2026): парсеры не меняются, своя папка заданий. Сбой импорта — только лог.
try:
    from parser.keycheck_endpoint_en import register_keycheck_en_endpoint
    register_keycheck_en_endpoint(app)
except Exception as _keycheck_en_err:  # noqa: BLE001
    print(f"[keycheck-en] не подключён: {_keycheck_en_err!r}")

# ═══ GOLDCHECK EN (перепроверка эталонных ключей всеми агентами Google и Bing): /api/goldcheck-en/... ═══
# Отдельный модуль (решение Andrew 12.12.2026): парсеры и keycheck не меняются. Сбой импорта — только лог.
try:
    from parser.goldcheck_endpoint_en import register_goldcheck_en_endpoint
    register_goldcheck_en_endpoint(app)
except Exception as _goldcheck_en_err:  # noqa: BLE001
    print(f"[goldcheck-en] не подключён: {_goldcheck_en_err!r}")

# ═══ PREFIX MAP PARSER v1.0 ═══
register_prefix_endpoint(app)

# ═══ INFIX MAP PARSER v2.6 ═══
register_infix_endpoint(app)

# ═══ MORPH MAP PARSER v1.0 ═══
register_morph_endpoint(app)

# ═══ CLUSTERING TEST (LLM-кластеризация хвостов) ═══
register_clustering_test_endpoint(app)

# --- Минус-слова: стенд (mw_0.2). 4 вызова цепочкой, без парсинга и фильтров: /minus-test + /api/minus-test ---
try:
    from utils.minus_words_test import register_minus_words_test    # файл в utils/ (minus_test.html рядом)
except ImportError:
    from minus_words_test import register_minus_words_test          # файл в корне
register_minus_words_test(app)

# --- Карта интентов (im_0.1): конвейер Gemini → Claude → GPT по VALID, /api/intent-map. Модуль самодостаточен. ---
from utils.intent_map import router as intent_map_router
app.include_router(intent_map_router)

# --- Карта контента (cm_0.1): дерево страниц из карты интентов по правилам Andrew, /api/content-map. Модуль самодостаточен. ---
from utils.content_map import router as content_map_router
app.include_router(content_map_router)

# --- Портрет клиента (cp_0.1): таблица портрета из карты интентов, один вызов Gemini, /api/client-portrait. Модуль самодостаточен. ---
from utils.client_portrait import router as client_portrait_router
app.include_router(client_portrait_router)

# --- Планировщик ключевых слов Google (kp_0.1): идеи как источник ключей + замер прошедших ключей,
#     /api/keyword-ideas, /api/keyword-metrics, /api/keyword-planner/status. Без переменных GOOGLE_ADS_* модуль выключен. ---
from utils.keyword_planner import (router as keyword_planner_router,
                                   planner_before_filters, planner_after_filters)
app.include_router(keyword_planner_router)

# === ЗАКОММЕНТИРОВАНО: дубль geo/blacklist.py, используется импорт (строка 25) ===
# def generate_geo_blacklist_full():
#     """
#     """
#     try:
#         from geonamescache import GeonamesCache
# 
#         gc = GeonamesCache()
#         cities = gc.get_cities()
# 
#         all_cities_global = {}  # {город: код_страны}
# 
#         for city_id, city_data in cities.items():
#             country = city_data['countrycode'].lower()  # 'RU', 'UA', 'BY' → 'ru', 'ua', 'by'
# 
#             name = city_data['name'].lower().strip()
#             all_cities_global[name] = country
# 
#             for alt in city_data.get('alternatenames', []):
#                 if ' ' in alt:
#                     continue
# 
#                 if not (3 <= len(alt) <= 30):
#                     continue
# 
#                 if not any(c.isalpha() for c in alt):
#                     continue
# 
#                 alt_clean = alt.replace('-', '').replace("'", "")
#                 if alt_clean.isalpha():
#                     is_latin_cyrillic = all(
#                         ('\u0000' <= c <= '\u007F') or  # ASCII (латиница)
#                         ('\u0400' <= c <= '\u04FF') or  # Кириллица
#                         c in ['-', "'"]
#                         for c in alt
#                     )
# 
#                     if is_latin_cyrillic:
#                         alt_lower = alt.lower().strip()
#                         if alt_lower not in all_cities_global:
#                             all_cities_global[alt_lower] = country
# 
#         print("✅ v5.6.0 TURBO: O(1) WORD BOUNDARY LOOKUP - Гео-Фильтрация инициализирована")
#         print(f"   ALL_CITIES_GLOBAL: {len(all_cities_global)} городов с привязкой к странам")
#         
#         from collections import Counter
#         country_stats = Counter(all_cities_global.values())
#         print(f"   Топ-5 стран: {dict(country_stats.most_common(5))}")
# 
#         return all_cities_global
# 
#     except ImportError:
#         print("⚠️ geonamescache не установлен, используется минимальный словарь")
#         
#         all_cities_global = {
#             'москва': 'ru', 'мск': 'ru', 'спб': 'ru', 'питер': 'ru', 
#             'санкт-петербург': 'ru', 'екатеринбург': 'ru', 'казань': 'ru',
#             'новосибирск': 'ru', 'челябинск': 'ru', 'омск': 'ru',
#             'минск': 'by', 'гомель': 'by', 'витебск': 'by', 'могилев': 'by',
#             'алматы': 'kz', 'астана': 'kz', 'караганда': 'kz',
#             'киев': 'ua', 'харьков': 'ua', 'одесса': 'ua', 'днепр': 'ua',
#             'львов': 'ua', 'запорожье': 'ua', 'кривой рог': 'ua',
#             'николаев': 'ua', 'винница': 'ua', 'херсон': 'ua',
#             'полтава': 'ua', 'чернигов': 'ua', 'черкассы': 'ua',
#             'днепропетровск': 'ua', 'kyiv': 'ua', 'kiev': 'ua',
#             'kharkiv': 'ua', 'odessa': 'ua', 'lviv': 'ua', 'dnipro': 'ua',
#         }
#         
#         return all_cities_global

ALL_CITIES_GLOBAL = generate_geo_blacklist_full()

# Базы для L0 классификатора — используем то что УЖЕ загружено на сервере
# GEO_DB: Dict[str, Set[str]] — город → множество ISO-кодов стран
# detect_geo() проверяет geo_db[word] чтобы узнать в какой стране город
# gb_0.1 (2026-12-13, С3): города для L0 — из общей гео-базы и по тем же правилам, что у батч-фильтра:
# у названия все страны, для которых оно «свой» город (самое крупное место; место от 50 тыс.; правило
# русскоязычной зоны Р4). Раньше страна бралась из ALL_CITIES_GLOBAL — первая запись geonames, не по
# населению: «гамильтон» → Бермуды, «умань» → Мексика, «алтай» → Китай, и L0 резал то, что пропустил
# батч-фильтр. Охват прежний — места от 15 тыс. Откат: GEOBASE_OFF=1 (ниже прежняя сборка).
_GEO_DB_FROM_BASE = False
try:
    from geo import geobase as _geobase
    if _geobase.enabled():
        from filters.batch_post_filter import _RU_LANG_AREA as _GB_ZONE
        GEO_DB = _geobase.l0_geo_db(15000, _GB_ZONE)
        _GEO_DB_FROM_BASE = True
except Exception as _gb_e:  # noqa: BLE001
    logger.warning(f"[L0] общая гео-база недоступна ({_gb_e}) — GEO_DB из ALL_CITIES_GLOBAL")
if not _GEO_DB_FROM_BASE:
    GEO_DB = {}
    for city_name, country_code in ALL_CITIES_GLOBAL.items():
        GEO_DB.setdefault(city_name, set()).add(country_code.upper())
_gb_districts = None
if _GEO_DB_FROM_BASE:
    try:
        from geo import districts as _gb_districts
        if _gb_districts.source() != "geobase":
            _gb_districts = None
    except Exception as _gbd_e:  # noqa: BLE001
        logger.warning(f"[L0] районы общей гео-базы недоступны ({_gbd_e})")
        _gb_districts = None
for district_name, country_code in DISTRICTS_EXTENDED.items():
    # Пропускаем записи с неопределённой страной (country='unknown' или '').
    # В districts.json таких ~13k записей — мусор из парсинга геоданных,
    # никогда не совпадает с target_country, но создаёт ложные одиночные
    # матчи (напр. 'кривой' → {'UNKNOWN'} перекрывает биграмму 'кривой рог').
    cc = (country_code or '').lower().strip()
    if not cc or cc == 'unknown':
        continue
    GEO_DB.setdefault(district_name, set()).add(country_code.upper())
    # gb_0.3 (Р2): район с таким названием может быть в нескольких странах — добавляем все
    # («шевченковский»: был только RU/Новосибирск, теперь и UA — районы Киева, Харькова и др.).
    # gb_0.8 (2026-12-13, по повтору t11): кроме общих названий (районы в 3+ городах или 2+ странах:
    # «октябрьский», «первомайский», «южный», «левобережный»). Для них страна прогона в GEO_DB делала
    # название «другим городом своей страны» (П13), и «гомель октябрьская» (улица) уходила в TRASH.
    # Общие названия районов чужими не считаются по правилам шага 3 в детекторах L0.
    if _gb_districts is not None and not _gb_districts.is_generic(district_name):
        for _dcc in _gb_districts.countries(district_name):
            GEO_DB[district_name].add(_dcc.upper())
logger.info(f"[L0] GEO_DB: {len(GEO_DB)} записей (cities: {len(ALL_CITIES_GLOBAL)}, districts: {len(DISTRICTS_EXTENDED)})")

# BRAND_DB: грузим отдельно (маленькая, ~100 записей)
try:
    from databases import load_brands_db
    BRAND_DB = load_brands_db()
    logger.info(f"[L0] BRAND_DB: {len(BRAND_DB)} записей")
except ImportError:
    BRAND_DB = set()
    logger.warning("[L0] databases.py not found, BRAND_DB пуст")

# RETAILER_DB: база ритейлеров/маркетплейсов для detect_retailer в L0.
# Передаётся явно в apply_l0_filter() — без этого detect_retailer работает
# как no-op (см. TailFunctionClassifier.__init__, default retailer_db=None).
try:
    from databases import load_retailers_db
    RETAILER_DB = load_retailers_db()
    logger.info(f"[L0] RETAILER_DB: {len(RETAILER_DB)} записей")
except ImportError:
    RETAILER_DB = set()
    logger.warning("[L0] databases.py not found, RETAILER_DB пуст")
except Exception as _e:
    RETAILER_DB = set()
    logger.error(f"[L0] Failed to load RETAILER_DB: {_e}")

# DeepSeek API key для L3
DEEPSEEK_API_KEY = os.environ.get("DEEPSEEK_API_KEY", "")
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "")  # ← L2.5 Gemini Flash-Lite


def deduplicate_final_results(data: dict) -> dict:
    """
    Строгая дедупликация финального списка ключевых слов.
    Удаляет повторы, игнорируя регистр и лишние пробелы.
    """
    if not data or "keywords" not in data:
        return data

    seen = set()
    unique_keywords = []

    for item in data["keywords"]:
        # Проверяем, является ли item строкой или словарём
        if isinstance(item, str):
            raw_query = item
        elif isinstance(item, dict):
            raw_query = item.get("query", "")
        else:
            continue
            
        # Нормализация для сравнения: нижний регистр и удаление лишних пробелов
        norm_query = " ".join(raw_query.lower().split())
        
        if norm_query not in seen:
            seen.add(norm_query)
            unique_keywords.append(item)
    
    data["keywords"] = unique_keywords
    if "total_count" in data:
        data["total_count"] = len(unique_keywords)
    if "count" in data:
        data["count"] = len(unique_keywords)
    if "total_unique_keywords" in data:
        data["total_unique_keywords"] = len(unique_keywords)
    
    return data


class AdaptiveDelay:
    """Автоматическая оптимизация задержек между запросами"""

    def __init__(self, initial_delay: float = 0.2, min_delay: float = 0.1, max_delay: float = 1.0):
        self.delay = initial_delay
        self.min_delay = min_delay
        self.max_delay = max_delay

    def get_delay(self) -> float:
        return self.delay

    def on_success(self):
        self.delay = max(self.min_delay, self.delay * 0.95)

    def on_rate_limit(self):
        self.delay = min(self.max_delay, self.delay * 1.5)

class GoogleAutocompleteParser:
    def __init__(self):
        self.adaptive_delay = AdaptiveDelay()


        self.morph_ru = pymorphy3.MorphAnalyzer(lang='ru')
        self.morph_uk = pymorphy3.MorphAnalyzer(lang='uk')
        
        if NATASHA_AVAILABLE:
            try:
                self.segmenter = Segmenter()
                self.morph_vocab = MorphVocab()
                self.emb = NewsEmbedding()
                self.ner_tagger = NewsNERTagger(self.emb)
                self.natasha_ready = True
                print("✅ Natasha NER initialized for geo-filtering")
            except Exception as e:
                print(f"⚠️ Natasha initialization failed: {e}")
                self.natasha_ready = False
        else:
            self.natasha_ready = False
        
        self.forbidden_geo = FORBIDDEN_GEO

        self.stemmers = {
            'en': SnowballStemmer("english"),
            'de': SnowballStemmer("german"),
            'fr': SnowballStemmer("french"),
            'es': SnowballStemmer("spanish"),
            'it': SnowballStemmer("italian"),
        }

        self.stop_words = {
            'ru': {'и', 'в', 'во', 'не', 'на', 'с', 'от', 'для', 'по', 'о', 'об', 'к', 'у', 'за', 
                   'из', 'со', 'до', 'при', 'без', 'над', 'под', 'а', 'но', 'да', 'или', 'чтобы', 
                   'что', 'как', 'где', 'когда', 'куда', 'откуда', 'почему'},
            'uk': {'і', 'в', 'на', 'з', 'від', 'для', 'по', 'о', 'до', 'при', 'без', 'над', 'під', 
                   'а', 'але', 'та', 'або', 'що', 'як', 'де', 'коли', 'куди', 'звідки', 'чому'},
            'en': {'a', 'an', 'the', 'in', 'on', 'at', 'to', 'for', 'o', 'with', 'by', 'from', 
                   'up', 'about', 'into', 'through', 'during', 'and', 'or', 'but', 'i', 'when', 
                   'where', 'how', 'why', 'what'},
            'de': {'der', 'die', 'das', 'den', 'dem', 'des', 'ein', 'eine', 'einen', 'einem', 
                   'und', 'oder', 'aber', 'in', 'au', 'von', 'zu', 'mit', 'für', 'bei', 'nach',
                   'wie', 'wo', 'wann', 'warum', 'was', 'wer'},
            'fr': {'le', 'la', 'les', 'un', 'une', 'des', 'de', 'du', 'et', 'ou', 'mais', 'dans',
                   'sur', 'avec', 'pour', 'par', 'à', 'en', 'au', 'aux', 'ce', 'qui', 'que',
                   'comment', 'où', 'quand', 'pourquoi', 'quoi'},
            'es': {'el', 'la', 'los', 'las', 'un', 'una', 'unos', 'unas', 'de', 'del', 'y', 'o',
                   'pero', 'en', 'con', 'por', 'para', 'a', 'al', 'como', 'que', 'quien',
                   'donde', 'cuando', 'porque', 'qué'},
            'it': {'il', 'lo', 'la', 'i', 'gli', 'le', 'un', 'uno', 'una', 'di', 'da', 'e', 'o',
                   'ma', 'in', 'su', 'con', 'per', 'a', 'come', 'che', 'chi', 'dove', 'quando',
                   'perché', 'cosa'},
            'pl': {'i', 'w', 'na', 'z', 'do', 'dla', 'po', 'o', 'przy', 'bez', 'nad', 'pod',
                   'a', 'ale', 'lub', 'czy', 'że', 'jak', 'gdzie', 'kiedy', 'dlaczego', 'co'}
        }
        
        # Исправлена критическая ошибка: раньше передавался пустой словарь {}
        self.post_filter = BatchPostFilter(
            all_cities_global=ALL_CITIES_GLOBAL,  # ✅ ИСПРАВЛЕНО: передаём загруженную базу
            forbidden_geo=self.forbidden_geo,
            districts=DISTRICTS_EXTENDED,
            population_threshold=5000,
            population_cache=_GEO_POPULATION_CACHE,  # из geo_garbage_filter — строится при старте
        )
        logger.info("✅ Batch Post-Filter v7.9 initialized with REAL cities database")
        logger.info(f"   Database contains {len(ALL_CITIES_GLOBAL)} cities")
        logger.info("   GEO DATABASE = PRIMARY, morphology = secondary")

        # Трассировщик фильтрации
        self.tracer = FilterTracer(enabled=True)
        
        # Флаг для отключения relevance_filter через ?filters=
        self.skip_relevance_filter = False

    def is_city_allowed(self, word: str, target_country: str) -> bool:
        """
        """
        try:
            parsed = self.morph_ru.parse(word.lower())[0]
            lemma = parsed.normal_form
        except:
            lemma = word.lower()
        
        if lemma not in ALL_CITIES_GLOBAL:
            return True
        
        city_country = ALL_CITIES_GLOBAL.get(lemma)  # получаем код страны (напр. 'ru', 'kz', 'ua')
        
        if city_country == target_country.lower():
            return True  # Город нашей страны — разрешаем
        
        return False  # Город чужой страны — блокируем
    
    def strip_geo_to_anchor(self, text: str, seed: str, target_country: str) -> str:
        """
        """
        import re
        
        seed_words = re.findall(r'[а-яёa-z0-9-]+', seed.lower())
        seed_lemmas = set()
        
        for word in seed_words:
            if len(word) < 2:
                continue
            try:
                if any(c in 'абвгдеёжзийклмнопрстуфхцчшщъыьэюя' for c in word):
                    lemma = self.morph_ru.parse(word)[0].normal_form
                    seed_lemmas.add(lemma)
                else:
                    seed_lemmas.add(word)  # Латиница как есть
            except:
                seed_lemmas.add(word)
        
        text_words = re.findall(r'[а-яёa-z0-9-]+', text.lower())
        
        # NEW: если в тексте есть город из той же страны, что и target_country,
        # НЕ превращаем этот текст в anchor вообще
        has_local_city = False
        for word in text_words:
            if len(word) < 3:
                continue
            city_country = ALL_CITIES_GLOBAL.get(word)
            if city_country and city_country == target_country.lower():
                has_local_city = True
                break

        if has_local_city:
            logger.info(
                f"ANCHOR BLOCKED (local city present): text='{text}' | seed='{seed}' | country={target_country}"
            )
            return ""
        
        remaining_words = []
        
        for word in text_words:
            if len(word) < 2:
                remaining_words.append(word)
                continue
            
            try:
                if any(c in 'абвгдеёжзийклмнопрстуфхцчшщъыьэюя' for c in word):
                    word_lemma = self.morph_ru.parse(word)[0].normal_form
                else:
                    word_lemma = word
            except:
                word_lemma = word
            
            if word_lemma in seed_lemmas:
                logger.info(f"🗑️ SEED REMOVED: '{word}' (lemma: {word_lemma}) from '{text}'")
                continue
            
            remaining_words.append(word)
        
        clean_words = []
        
        for word in remaining_words:
            if len(word) < 2:
                clean_words.append(word)
                continue
            
            try:
                if any(c in 'абвгдеёжзийклмнопрстуфхцчшщъыьэюя' for c in word):
                    lemma = self.morph_ru.parse(word)[0].normal_form
                else:
                    lemma = word
            except:
                lemma = word
            
            city_country_word = ALL_CITIES_GLOBAL.get(word)
            city_country_lemma = ALL_CITIES_GLOBAL.get(lemma)
            
            if city_country_word and city_country_word != target_country.lower():
                logger.info(f"🧼 CITY REMOVED: '{word}' (city of {city_country_word}) from anchor")
                continue
            
            if city_country_lemma and city_country_lemma != target_country.lower():
                logger.info(f"🧼 CITY REMOVED: '{word}' (lemma '{lemma}' city of {city_country_lemma}) from anchor")
                continue
            
            clean_words.append(word)
        
        anchor = " ".join(clean_words).strip()
        
        if anchor and anchor != text.lower():
            logger.warning(f"⚓ ANCHOR CREATED: '{text}' → '{anchor}'")
        
        return anchor

    def detect_seed_language(self, seed: str) -> str:
        """Автоопределение языка seed"""
        if any('\u0400' <= char <= '\u04FF' for char in seed):
            if any(char in 'іїєґ' for char in seed.lower()):
                return 'uk'
            return 'ru'
        return 'en'

    def get_modifiers(self, language: str, use_numbers: bool, seed: str, cyrillic_only: bool = False) -> List[str]:
        """Получить модификаторы для языка с умной фильтрацией"""
        modifiers = []

        seed_lower = seed.lower()
        has_cyrillic = any('\u0400' <= c <= '\u04FF' for c in seed_lower)
        has_latin = any('a' <= c <= 'z' for c in seed_lower)

        if language.lower() == 'ru':
            modifiers.extend(list("абвгдежзийклмнопрстуфхцчшщэюя"))
        elif language.lower() == 'uk':
            modifiers.extend(list("абвгдежзийклмнопрстуфхцчшщюяіїєґ"))

        if not cyrillic_only:
            if has_cyrillic and not has_latin and language.lower() not in ['en', 'de', 'fr', 'es', 'pl']:
                pass
            else:
                modifiers.extend(list("abcdefghijklmnopqrstuvwxyz"))

        if use_numbers:
            modifiers.extend([str(i) for i in range(10)])

        return modifiers

    def get_morphological_forms(self, word: str, language: str) -> List[str]:
        """Получить морфологические формы слова через pymorphy3"""
        forms = set([word])

        if language.lower() in ['ru', 'uk']:
            try:
                import pymorphy3
                morph = pymorphy3.MorphAnalyzer()
                parsed = morph.parse(word)

                if parsed:
                    for form in parsed[0].lexeme:
                        pos = form.tag.POS
                        if pos not in ['PRTS', 'PRTF', 'GRND']:
                            forms.add(form.word)
            except:
                pass
        return sorted(list(forms))

    def is_query_allowed(self, query: str, seed: str, country: str) -> bool:
        """
        v7.6: ПОЛНОСТЬЮ ОТКЛЮЧЕН - фильтрация теперь только через BatchPostFilter
        Всегда возвращает True
        
        Старая логика закомментирована ниже - можно вернуть если понадобится
        """
        return True
        
        # ============================================
        # Раскомментируй если нужно вернуть старую фильтрацию
        # ============================================
        # import re
        # 
        # q_lower = query.lower().strip()
        # target_country = country.lower()
        # 
        # for forbidden in self.forbidden_geo:
        #     if forbidden in q_lower:
        #         logger.warning(f"🚫 HARD-BLACKLIST: '{query}' contains '{forbidden}'")
        #         return False
        # 
        # words = re.findall(r'[а-яёa-z0-9-]+', q_lower)
        # lemmas = set()
        # 
        # for word in words:
        #     if len(word) < 3:
        #         lemmas.add(word)
        #         continue
        #     
        #     try:
        #         if any(c in 'абвгдеёжзийклмнопрстуфхцчшщъыьэюя' for c in word):
        #             lemma = self.morph_ru.parse(word)[0].normal_form
        #             lemmas.add(lemma)
        #         else:
        #             lemmas.add(word)
        #     except:
        #         lemmas.add(word)
        # 
        # for forbidden in self.forbidden_geo:
        #     if forbidden in lemmas:
        #         logger.warning(f"🚫 HARD-BLACKLIST (lemma): '{query}' → lemma '{forbidden}'")
        #         return False
        # 
        # stopwords = ['израиль', 'россия', 'казахстан', 'узбекистан', 'беларусь', 'молдова']
        # if any(stop in q_lower for stop in stopwords):
        #     if target_country == 'ua' and 'украина' not in q_lower:
        #         logger.warning(f"🚫 COUNTRY BLOCK: '{query}' contains {[s for s in stopwords if s in q_lower]}")
        #         return False
        # 
        # for word in words:
        #     if len(word) < 3:
        #         continue
        #     
        #     city_country_word = ALL_CITIES_GLOBAL.get(word)
        #     
        #     if city_country_word and city_country_word != target_country:
        #         logger.warning(f"🚫 FAST BLOCK: '{word}' ({city_country_word}) in '{query}'")
        #         return False
        # 
        # for lemma in lemmas:
        #     if len(lemma) < 3:
        #         continue
        #     
        #     city_country_lemma = ALL_CITIES_GLOBAL.get(lemma)
        #     
        #     if city_country_lemma and city_country_lemma != target_country:
        #         logger.warning(f"🚫 FAST BLOCK (lemma): '{lemma}' ({city_country_lemma}) in '{query}'")
        #         return False
        # 
        # if self.natasha_ready and NATASHA_AVAILABLE:
        #     try:
        #         from natasha import Doc
        #         
        #         doc = Doc(query)
        #         doc.segment(self.segmenter)
        #         doc.tag_ner(self.ner_tagger)
        #         
        #         for span in doc.spans:
        #             if span.type == 'LOC':
        #                 span.normalize(self.morph_vocab)
        #                 loc_name = span.normal.lower()
        #                 
        #                 if loc_name in ALL_CITIES_GLOBAL:
        #                     loc_country = ALL_CITIES_GLOBAL[loc_name]
        #                     if loc_country != target_country:
        #                         logger.warning(f"📍 NATASHA BLOCKED: '{loc_name}' ({loc_country}) in '{query}'")
        #                         return False
        #                 else:
        #                     loc_words = loc_name.split()
        #                     for loc_word in loc_words:
        #                         if len(loc_word) < 3:
        #                             continue
        #                         word_country = ALL_CITIES_GLOBAL.get(loc_word)
        #                         if word_country and word_country != target_country:
        #                             logger.warning(f"📍 NATASHA BLOCKED (word): '{loc_word}' ({word_country}) in '{loc_name}'")
        #                             return False
        #                 
        #     except Exception as e:
        #         logger.debug(f"Natasha NER error: {e}")
        # 
        # logger.info(f"✅ ALLOWED: {query}")
        # return True
    
    @staticmethod
    def _speller_protected(word: str) -> bool:
        """sp_0.1 (2026-12-13, П1): кириллическое слово-топоним или бренд — не опечатка.

        Яндекс.Спеллер правит короткие и местные названия: «ремонт пылесосов ош» → «бош»
        (весь прогон KG ушёл на Bosch). Слово не правим, если оно — город (альт-имена GeoNames,
        L0 GEO_DB с районами), страна или бренд. Латиница (EN) не затрагивается.
        """
        w = (word or "").lower().strip()
        if not w or not re.search(r"[а-яёіїєґўәғқңөұүһ]", w):
            return False
        return (w in _SPELL_CITY_NAMES or w in GEO_DB or w in _SPELL_COUNTRIES
                or w in BRAND_DB)

    def _speller_known_word(self, word: str, language: str) -> bool:
        """sp_0.2 (2026-12-23, ОАЭ, Andrew «да, чини»): слово, которое знает словарь, — не опечатка.

        Яндекс.Спеллер правит и настоящие слова по контексту: «сто дубай» (СТО) → «стоп дубай», приложение
        подставило исправленный сид, и весь прогон ушёл в песню «Гоп-стоп Дубай». Опечатка — слово, которого
        нет в словаре; его спеллер правит, как раньше. Латиница (EN) не затрагивается. Откат: SPELL_KNOWN_OFF=1.
        """
        if os.environ.get("SPELL_KNOWN_OFF", "").strip() == "1":
            return False
        w = (word or "").lower().strip()
        if not w or not re.search(r"[а-яёіїєґ]", w):
            return False
        try:
            m = self.morph_uk if (language or "").lower() == "uk" else self.morph_ru
            return bool(m.word_is_known(w))
        except Exception:  # noqa: BLE001
            return False

    async def autocorrect_text(self, text: str, language: str) -> Dict:
        """Автокоррекция через Yandex Speller (ru/uk/en) или LanguageTool (остальные)"""

        if language.lower() in ['ru', 'uk', 'en']:
            url = "https://speller.yandex.net/services/spellservice.json/checkText"
            lang_map = {'ru': 'ru', 'uk': 'uk', 'en': 'en'}
            yandex_lang = lang_map.get(language.lower(), 'ru')

            params = {"text": text, "lang": yandex_lang, "options": 0}

            try:
                async with httpx.AsyncClient(timeout=5.0) as client:
                    response = await client.get(url, params=params)

                    if response.status_code == 200:
                        errors = response.json()

                        if not errors:
                            return {"original": text, "corrected": text, "corrections": [], "has_errors": False}

                        corrected = text
                        corrections = []
                        errors_sorted = sorted(errors, key=lambda x: x.get('pos', 0), reverse=True)

                        for error in errors_sorted:
                            word = error.get('word', '')
                            suggestions = error.get('s', [])

                            # sp_0.1 (П1): топоним/бренд не правим
                            if self._speller_protected(word):
                                continue
                            # sp_0.2 (ОАЭ 23.12, Andrew «да, чини»): слово из словаря — не опечатка
                            if self._speller_known_word(word, language):
                                continue

                            if suggestions:
                                suggestion = suggestions[0]
                                pos = error.get('pos', 0)
                                corrected = corrected[:pos] + suggestion + corrected[pos + len(word):]
                                corrections.append({"word": word, "suggestion": suggestion})

                        return {
                            "original": text,
                            "corrected": corrected,
                            "corrections": corrections,
                            "has_errors": bool(corrections)  # sp_0.1: все правки могли быть пропущены (было: True)
                        }
            except:
                pass
        return await self.autocorrect_languagetool(text, language)

    async def autocorrect_languagetool(self, text: str, language: str) -> Dict:
        """Автокоррекция через LanguageTool API (30+ языков)"""
        url = "https://api.languagetool.org/v2/check"

        data = {
            "text": text,
            "language": language.lower(),
            "enabledOnly": "false"
        }

        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                response = await client.post(url, data=data)

                if response.status_code == 200:
                    result = response.json()
                    matches = result.get('matches', [])

                    if not matches:
                        return {"original": text, "corrected": text, "corrections": [], "has_errors": False}

                    corrected = text
                    corrections = []

                    for match in reversed(matches):
                        offset = match.get('offset', 0)
                        length = match.get('length', 0)
                        replacements = match.get('replacements', [])

                        # sp_0.1 (П1): топоним/бренд не правим
                        if self._speller_protected(text[offset:offset+length]):
                            continue
                        # sp_0.2 (ОАЭ 23.12): слово из словаря — не опечатка (как у Яндекс.Спеллера выше)
                        if self._speller_known_word(text[offset:offset+length], language):
                            continue

                        if replacements:
                            suggestion = replacements[0].get('value', '')
                            word = text[offset:offset+length]
                            corrected = corrected[:offset] + suggestion + corrected[offset+length:]
                            corrections.append({"word": word, "suggestion": suggestion})

                    return {
                        "original": text,
                        "corrected": corrected,
                        "corrections": corrections,
                        "has_errors": bool(corrections)  # sp_0.1: все правки могли быть пропущены (было: True)
                    }
        except:
            pass
        return {"original": text, "corrected": text, "corrections": [], "has_errors": False}

    async def fetch_suggestions(self, query: str, country: str, language: str, client: httpx.AsyncClient) -> List[str]:
        """Google Autocomplete"""
        url = "https://www.google.com/complete/search"
        params = {"q": query, "client": "firefox", "hl": language, "gl": country}
        headers = {"User-Agent": random.choice(USER_AGENTS)}

        try:
            response = await client.get(url, params=params, headers=headers, timeout=10.0)

            if response.status_code == 429:
                self.adaptive_delay.on_rate_limit()
                return []

            self.adaptive_delay.on_success()

            if response.status_code == 200:
                data = response.json()
                return data[1] if len(data) > 1 else []
        except:
            pass
        return []

    async def fetch_suggestions_yandex(self, query: str, language: str, region_id: int, client: httpx.AsyncClient) -> List[str]:
        """Yandex Suggest"""
        url = "https://suggest-maps.yandex.ru/suggest-geo"

        params = {
            "v": "9",
            "search_type": "tp",
            "part": query,
            "lang": language,
            "n": "10",
            "geo": str(region_id),
            "fullpath": "1"
        }

        headers = {"User-Agent": random.choice(USER_AGENTS)}

        try:
            response = await client.get(url, params=params, headers=headers, timeout=10.0)

            if response.status_code == 429:
                self.adaptive_delay.on_rate_limit()
                return []

            self.adaptive_delay.on_success()

            if response.status_code == 200:
                data = response.json()
                results = data.get('results', [])
                return [item.get('text', '') for item in results if item.get('text')]
        except:
            pass
        return []

    async def fetch_suggestions_bing(self, query: str, language: str, country: str, client: httpx.AsyncClient) -> List[str]:
        """Bing Autosuggest"""
        url = "https://www.bing.com/AS/Suggestions"

        params = {
            "q": query,
            "mkt": f"{language}-{country}",
            "cvid": "0",
            "qry": query
        }

        headers = {"User-Agent": random.choice(USER_AGENTS)}

        try:
            response = await client.get(url, params=params, headers=headers, timeout=10.0)

            if response.status_code == 429:
                self.adaptive_delay.on_rate_limit()
                return []

            self.adaptive_delay.on_success()

            if response.status_code == 200:
                data = response.json()
                suggestion_groups = data.get('AS', {}).get('Results', [])

                suggestions = []
                for group in suggestion_groups:
                    for item in group.get('Suggests', []):
                        text = item.get('Txt', '')
                        if text:
                            suggestions.append(text)

                return suggestions
        except:
            pass
        return []

    async def parse_with_semaphore(self, queries: List[str], country: str, language: str, 
                                   parallel_limit: int, source: str = "google", region_id: int = 0) -> Dict:
        """Парсинг с ограничением параллельности и выбором источника"""

        semaphore = asyncio.Semaphore(parallel_limit)
        all_keywords = set()
        success_count = 0
        failed_count = 0

        async def fetch_with_limit(query: str, client: httpx.AsyncClient):
            nonlocal success_count, failed_count

            async with semaphore:
                await asyncio.sleep(self.adaptive_delay.get_delay())

                if source == "google":
                    results = await self.fetch_suggestions(query, country, language, client)
                elif source == "yandex":
                    results = await self.fetch_suggestions_yandex(query, language, region_id, client)
                elif source == "bing":
                    results = await self.fetch_suggestions_bing(query, language, country, client)
                else:
                    results = []

                if results:
                    all_keywords.update(results)
                    success_count += 1
                else:
                    failed_count += 1

                return results

        async with httpx.AsyncClient() as client:
            tasks = [fetch_with_limit(q, client) for q in queries]
            await asyncio.gather(*tasks)

        return {
            "keywords": sorted(list(all_keywords)),
            "success": success_count,
            "failed": failed_count
        }

    async def parse_morphology(self, seed: str, country: str, language: str, use_numbers: bool, 
                               parallel_limit: int, source: str = "google", region_id: int = 0) -> Dict:
        """MORPHOLOGY метод: модификация форм существительных"""
        start_time = time.time()

        words = seed.strip().split()

        nouns_to_modify = []

        if language.lower() in ['ru', 'uk']:
            try:
                import pymorphy3
                morph = pymorphy3.MorphAnalyzer()
                for idx, word in enumerate(words):
                    parsed = morph.parse(word)
                    if parsed and parsed[0].tag.POS == 'NOUN':
                        nouns_to_modify.append({
                            'index': idx,
                            'word': word,
                            'forms': self.get_morphological_forms(word, language)
                        })

                if not nouns_to_modify:
                    last_word = words[-1]
                    nouns_to_modify.append({
                        'index': len(words) - 1,
                        'word': last_word,
                        'forms': self.get_morphological_forms(last_word, language)
                    })
            except:
                last_word = words[-1]
                nouns_to_modify.append({
                    'index': len(words) - 1,
                    'word': last_word,
                    'forms': self.get_morphological_forms(last_word, language)
                })
        else:
            last_word = words[-1]
            nouns_to_modify.append({
                'index': len(words) - 1,
                'word': last_word,
                'forms': self.get_morphological_forms(last_word, language)
            })

        all_seeds = []
        if len(nouns_to_modify) >= 1:
            noun = nouns_to_modify[0]
            for form in noun['forms']:
                new_words = words.copy()
                new_words[noun['index']] = form
                all_seeds.append(' '.join(new_words))

        unique_seeds = list(set(all_seeds))

        all_keywords = set()
        modifiers = self.get_modifiers(language, use_numbers, seed)

        for seed_variant in unique_seeds:
            queries = [f"{seed_variant} {mod}" for mod in modifiers]
            result = await self.parse_with_semaphore(queries, country, language, parallel_limit, source, region_id)
            all_keywords.update(result['keywords'])

        keywords = set()
        internal_anchors = set()
        
        for kw in all_keywords:
            if not self.is_query_allowed(kw, seed, country):
                anchor = self.strip_geo_to_anchor(kw, seed, country)
                logger.debug(
                    f"[MORPH] BLOCK by is_query_allowed | kw='{kw}' | anchor='{anchor}' "
                    f"| seed='{seed}' | country={country}"
                )
                if anchor and anchor != seed.lower() and len(anchor) > 5:
                    internal_anchors.add(anchor)
                continue  # НЕ добавляем мусор в keywords
            
            keywords.add(kw)
        
        all_with_anchors = keywords | internal_anchors
        if not self.skip_relevance_filter:
            filtered = await filter_relevant_keywords(sorted(list(all_with_anchors)), seed, language)
        else:
            filtered = sorted(list(all_with_anchors))
        
        filtered_set = set(filtered)
        final_keywords = sorted(list(keywords & filtered_set))
        final_anchors = sorted(list(internal_anchors & filtered_set))
        
        logger.info(
            f"[MORPH] BEFORE BPF | seed='{seed}' | country={country} | "
            f"final_keywords={len(final_keywords)} | final_anchors={len(final_anchors)}"
        )
        logger.debug(f"[MORPH] final_keywords={final_keywords}")
        logger.debug(f"[MORPH] final_anchors={final_anchors}")
        
        # === BPF ПЕРЕНЕСЁН В apply_filters_traced (endpoint) ===
        # batch_result = self.post_filter.filter_batch(
        #     keywords=final_keywords,
        #     seed=seed,
        #     country=country,
        #     language=language
        # )
        # combined_anchors = set(final_anchors) | set(batch_result['anchors'])

        elapsed = time.time() - start_time

        return {
            "seed": seed,
            "method": "morphology",
            "source": source,
            "keywords": final_keywords,
            "anchors": sorted(list(final_anchors)),
            "count": len(final_keywords),
            "anchors_count": len(final_anchors),
            "elapsed_time": round(elapsed, 2),
            "batch_stats": {}
        }

    # parse_deep_search удалён — будет переписан на этапе 2 с новыми парсерами

parser = GoogleAutocompleteParser()


def apply_smart_fix(result: dict, seed: str, language: str):
    """
    Финальная нормализация результатов
    
    УЛУЧШЕНИЯ:
    - Лемматизация seed перед нормализацией (golden base)
    - Удаление дубликатов через dict.fromkeys
    """
    if result.get("keywords"):
        raw_keywords = result["keywords"]
        
        # Лемматизируем seed для создания golden base
        golden_seed = seed
        if language in ['ru', 'uk']:
            try:
                import pymorphy3
                morph = pymorphy3.MorphAnalyzer(lang=language)
                lemmatized_words = []
                for word in seed.split():
                    parsed = morph.parse(word)
                    if parsed:
                        lemmatized_words.append(parsed[0].normal_form)
                    else:
                        lemmatized_words.append(word)
                golden_seed = " ".join(lemmatized_words)
            except:
                golden_seed = seed
        
        # Нормализация с golden base
        # norm_keywords = normalize_keywords(raw_keywords, language, golden_seed)  # ВРЕМЕННО ОТКЛЮЧЕНО
        norm_keywords = raw_keywords
        
        # Убираем дубликаты (сохраняя порядок)
        result["keywords"] = list(dict.fromkeys(norm_keywords))
        
        total = len(result["keywords"])
        if "count" in result: result["count"] = total
        if "total_count" in result: result["total_count"] = total
        if "total_unique_keywords" in result: result["total_unique_keywords"] = total
            
    return result

@app.get("/")
async def root():
    """Главная страница"""
    return FileResponse('static/index.html')

@app.get("/infix")
async def infix_ui():
    """Infix Map UI"""
    return FileResponse('static/infix_only.html')

@app.get("/morphology")
async def morphology_ui():
    """Morphology Map UI"""
    return FileResponse('static/morphology_only.html')


def _build_l2_config(pmi_valid=None, centroid_valid=None, centroid_trash=None):
    """Собирает L2 config из query параметров (None = использовать дефолт)."""
    from filters.l2_filter import L2Config
    
    config = L2Config()
    
    if pmi_valid is not None:
        config.pmi_valid_threshold = pmi_valid
    if centroid_valid is not None:
        config.centroid_valid_threshold = centroid_valid
    if centroid_trash is not None:
        config.centroid_trash_threshold = centroid_trash
    
    return config


def _build_l3_config(api_key=None, model=None, effort=None):
    """Собирает L3 config. model/effort — из UI (l3_model/l3_effort); None = дефолты l3_filter."""
    config = L3Config()
    config.api_key = api_key or DEEPSEEK_API_KEY  # легаси: l3_filter сам берёт ключ по провайдеру из env
    if model:
        config.model = model
    if effort:
        config.reasoning_effort = effort
    return config


def _build_l2_5_config(api_key=None):
    """Собирает L2.5 config (Gemini Flash-Lite)."""
    config = L2_5Config()
    config.api_key = api_key or GEMINI_API_KEY
    return config


# rr_0.1 (2026-12-12, открытие стран RU-версии): страна прогона → «Регион поиска» в промптах L2.5 и L3.
# До этой правки регион в эти конфиги не передавался: L2.5 всегда получал "ua", L3 — «Украина»,
# при любой выбранной стране (и кластеризация брала регион из l3_stats — тоже «Украина»).
# Форматы сохранены как были: L2.5 — код страны строчными ("ua"), L3 — название по-русски («Украина»),
# поэтому прогоны по Украине не меняются ни на символ.
# Откат: закомментировать вызовы _apply_run_region(...) в apply_filters_traced.
_COUNTRY_NAMES_RU = {
    "ua": "Украина", "ru": "Россия", "by": "Беларусь", "kz": "Казахстан", "uz": "Узбекистан",
    "kg": "Кыргызстан", "tj": "Таджикистан", "tm": "Туркменистан", "az": "Азербайджан",
    "am": "Армения", "ge": "Грузия", "md": "Молдова", "lt": "Литва", "lv": "Латвия", "ee": "Эстония",
    "pl": "Польша", "de": "Германия", "il": "Израиль", "us": "США", "gb": "Великобритания", "ie": "Ирландия",
    "ae": "ОАЭ",   # 2026-12-23 (Andrew): ОАЭ в русской версии; без строки гео-база дала бы «Оаэ»
}


def _apply_run_region(cfg25, cfg3, country: str):
    """Проставляет регион прогона в конфиги L2.5 / L3 (объекты собираются на каждый запрос)."""
    cc = (country or "").lower().strip()
    if not cc:
        return
    if cfg25 is not None:
        cfg25.region = cc
    if cfg3 is not None:
        # cfg3.region = _COUNTRY_NAMES_RU.get(cc, cc.upper())   # до gb_0.6
        # gb_0.6 (2026-12-13, общая гео-база, шаг 4): страны вне таблицы — русское название из общей гео-базы
        # («Франция», «Канада») вместо кода страны («FR»). Таблица главнее: 21 страна не меняется ни на символ.
        _name = _COUNTRY_NAMES_RU.get(cc)
        if not _name:
            try:
                from geo import geobase as _gb_cn
                _name = _gb_cn.country_name_ru(cc) if _gb_cn.enabled() else ""
            except Exception:  # noqa: BLE001
                _name = ""
        cfg3.region = _name or cc.upper()


def _run_l25_l3_fork(result: dict, seed: str, cfg25, cfg3):
    """Параллельная вилка L2.5 ∥ L3.

    L2.5 чистит VALID (result["keywords"]), L3 разбирает GREY (result["keywords_grey"]) —
    множества не пересекаются, зависимости по данным нет. Каждый поток получает
    изолированную копию своего входа (никакой общей мутации), слияние воспроизводит
    итоговое состояние последовательного прогона L2.5 → L3 байт-в-байт:
      keywords      = оставленные L2.5 + промоуты L3
      anchors       = base + срезы L2.5 + срезы L3
      keywords_grey = ERROR-кейсы L3
    Возвращает (result, fork_wall, r25, r3). Чистая логика данных — tracer/логи снаружи.
    """
    from concurrent.futures import ThreadPoolExecutor

    _in25 = {"keywords": list(result.get("keywords", [])), "anchors": []}
    _in3 = {"keywords": [], "anchors": [], "keywords_grey": list(result.get("keywords_grey", []))}

    _t0 = time.time()
    with ThreadPoolExecutor(max_workers=2) as ex:
        f25 = ex.submit(apply_l2_5_filter, _in25, seed, True, cfg25)
        f3 = ex.submit(apply_l3_filter, _in3, seed, True, cfg3)
        r25 = f25.result()
        r3 = f3.result()
    fork_wall = round(time.time() - _t0, 4)

    result["keywords"] = r25.get("keywords", []) + r3.get("keywords", [])
    result["anchors"] = result.get("anchors", []) + r25.get("anchors", []) + r3.get("anchors", [])
    result["keywords_grey"] = r3.get("keywords_grey", [])
    result["l2_5_stats"] = r25.get("l2_5_stats", {})
    result["_l2_5_trace"] = r25.get("_l2_5_trace", [])
    result["l3_stats"] = r3.get("l3_stats", {})
    result["_l3_trace"] = r3.get("_l3_trace", [])
    kw_count = len(result["keywords"])
    for ck in ("count", "total_count", "total_unique_keywords"):
        if ck in result:
            result[ck] = kw_count
    return result, fork_wall, r25, r3


# ── L2.5, ВТОРОЙ ЗАХОД (2026-11-28, Andrew «да»): интент ключей без слов сида ──────────────
# Дыра: ключ без слов сида L0 помечает GREY («seed не найден», tail=None), дальше его судят
# L1.5 (оси) и L3 («мусор парсинга или нет»). Вопрос «тот же ли интент, что у SEED» такому
# ключу не задаёт никто: цепочный L2.5 смотрит только VALID, пришедшие до L3.
# Прогон «доставка цветов»: «мужской букет на день рождения» → VALID через L3.
# Заход один для всех источников (парсер и планировщик Google), привязки к источнику нет.
# Вход: ключи, которые L3 поднял в VALID и у которых L0 не нашёл сид. Проверка — тот же
# apply_l2_5_filter с промптом и моделью перекрёстного фильтра relevant_worker.
# Откат: переменная окружения SEEDLESS_INTENT_OFF=1 (поведение как до правки).
SEEDLESS_REASON = "другой интент, чем у SEED (L2.5, второй заход: в ключе нет слов сида)"


def _seedless_intent_pass(result: dict, seed: str, country: str, language: str) -> dict:
    """Возвращает карту срезанных {kw: {blocked_by, reason}} (пустую, если резать нечего).
    Сбой вызова модели ключи НЕ режет (как в цепочном L2.5)."""
    if os.environ.get("SEEDLESS_INTENT_OFF", "").strip() == "1":
        return {}
    _norm = lambda x: (x or "").lower().strip()
    seedless = {_norm(r.get("keyword")) for r in (result.get("_l0_trace") or [])
                if r.get("label") == "GREY" and r.get("decided_by") == "l0" and r.get("tail") is None}
    promoted = {_norm(t.get("keyword")) for t in (result.get("_l3_trace") or []) if t.get("label") == "VALID"}
    target = seedless & promoted
    if not target:
        return {}

    def _kw(item):
        return _norm(item if isinstance(item, str) else (item.get("keyword") or item.get("query") or "")) \
            if isinstance(item, (str, dict)) else ""

    check = [k for k in result.get("keywords", []) if _kw(k) in target]
    if not check:
        return {}
    try:
        from utils.relevant_worker import CROSS_SYSTEM_PROMPT, CROSS_L25_MODEL, CROSS_L25_BUDGET, CROSS_L25_PRICE
    except ImportError:
        from relevant_worker import CROSS_SYSTEM_PROMPT, CROSS_L25_MODEL, CROSS_L25_BUDGET, CROSS_L25_PRICE
    cfg = L2_5Config(region=country, language=language, model=CROSS_L25_MODEL,
                     thinking_budget=CROSS_L25_BUDGET, price_in=CROSS_L25_PRICE[0],
                     price_out=CROSS_L25_PRICE[1], system_prompt=CROSS_SYSTEM_PROMPT)
    _t0 = time.time()
    sub = apply_l2_5_filter({"keywords": list(check), "anchors": []}, seed, True, cfg)
    st = dict(sub.get("l2_5_stats") or {})
    st["wall"] = round(time.time() - _t0, 2)
    cut = {t["keyword"] for t in (sub.get("_l2_5_trace") or []) if t.get("binary") == 0}
    st["cut"] = len(cut)
    cut_norm = {_norm(k) for k in cut}
    if cut_norm:
        result["keywords"] = [k for k in result.get("keywords", []) if _kw(k) not in cut_norm]
        for a in sub.get("anchors", []):
            if isinstance(a, dict) and a.get("anchor_reason") == "L2_5_TRASH":
                a["anchor_reason"] = "L2_5_SEEDLESS_TRASH"
            result.setdefault("anchors", []).append(a)
        kw_count = len(result["keywords"])
        for ck in ("count", "total_count", "total_unique_keywords"):
            if ck in result:
                result[ck] = kw_count
    result["_l2_5_seedless_trace"] = sub.get("_l2_5_trace") or []
    # Цена второго захода входит в общий l2_5_stats.cost_usd — его читают списание и интерфейс
    base = result.get("l2_5_stats")
    if not isinstance(base, dict):
        base = result["l2_5_stats"] = {}
    if not st.get("error"):
        try:
            base["cost_usd"] = round(float(base.get("cost_usd") or 0) + float(st.get("cost_usd") or 0), 6)
        except (TypeError, ValueError):
            pass
    base["seedless"] = st
    logger.info(f"[L2.5 seedless] input={len(check)} cut={len(cut)} wall={st['wall']}s cost=${st.get('cost_usd', 0)}")
    return {kw: {"blocked_by": "l2_5_filter", "reason": SEEDLESS_REASON} for kw in cut}


# ── Q1 (2026-12-22, Andrew «да»): проверка смысла для ключей без уточнения сида ─────────────────
# Дыра: L1.5 делит сид на главные слова и уточнения («школа английского»: главное «школа», уточнение
# «английский»). Ключ с главными словами, но без уточнения он не режет, а отдаёт дальше спорным
# («main_axes_proven_other_missing»), и спорный идёт сразу в L3. L3 убирает только брак парсинга: «школа 00»,
# «школа в майнкрафте» для него настоящие запросы, и он их оставляет (прогон Andrew 22.12, KZ: 59 таких VALID).
# Просто резать ключи без уточнения нельзя: «букет доставка минск» при сиде «доставка цветов минск»,
# «установка кондиционеров в квартиру» при «установка кондиционера цена» — нормальные ключи.
# Поэтому — проверка смысла моделью L2.5 (Gemini Flash-Lite), в промпте названо недостающее слово:
# 0 — без него запрос про другое (режем), 1 — всё равно про то же (ключ идёт дальше, как раньше: VALID — в L2.5,
# GREY — в L3). Слово-место (район из districts.json, регион или населённый пункт от 1000 в общей гео-базе)
# не проверяется — это дело гео-правил. Проба 22.12 (ops/qual_check_test.sh): шум KZ — срезано 48 из 59,
# у «букет…» и «установка кондиционеров в квартиру» — 0; срезаны «установка кондиционера в авто»,
# «доставка подарков рига». Сбой вызова модели ключи не режет. Откат: QUAL_CHECK_OFF=1.
QUAL_REASON = "без уточнения сида «{missing}» запрос про другое (L2.5, проверка уточнения)"
QUAL_PROMPT = """Проверь список запросов. Дан SEED. Во всех запросах нет слова «{missing}» из SEED. Для каждого запроса вынеси вердикт: 1 или 0.

Ставь 1, если запрос всё равно про то же, что ищут по SEED: слово «{missing}» подразумевается, заменено синонимом, переводом или разновидностью, или его отсутствие не меняет предмет поиска.
Ставь 0, если без слова «{missing}» запрос про другое: другой предмет, другая услуга, другая тема.

Не выдумывай запросу оправданий.
Верни только строку из 1 и 0 через запятую, по числу запросов, без пояснений."""


def _qual_is_place(word: str, cache: dict) -> bool:
    """Слово — место: район из districts.json или регион / населённый пункт от 1000 в общей гео-базе."""
    if word in cache:
        return cache[word]
    ok = False
    try:
        from geo import districts as _gdq
        ok = bool(_gdq.countries(word))
    except Exception:  # noqa: BLE001
        pass
    if not ok:
        try:
            from geo import geobase as _gbq
            if _gbq.enabled():
                ok = any(r.get("fclass") == "A" or (r.get("fclass") == "P" and (r.get("pop") or 0) >= 1000)
                         for r in _gbq.lookup([word]).get(word, []))
        except Exception:  # noqa: BLE001
            pass
    cache[word] = ok
    return ok


# q1_0.2 (2026-12-22, по проверке на 193 прогонах rl3): судится только уточнение предмета — слово сида,
# которое зависит от главного: прилагательное («английского») или существительное не в именительном падеже
# («цветов», «пылесосов»). Отдельное слово в именительном («цена», «аэропорт») — намерение или другое, его
# отсутствие не значит «запрос про другое». В q1_0.1 при сиде «установка кондиционера цена» проверка срезала
# 376 из 2 112 ключей без «цены», в том числе «установка кондиционера сплит системы».
def _qual_seed_forms(seed: str) -> list:
    """[(слово сида, начальная форма, зависимое ли)] — зависимое: ADJF/PRTF или NOUN не в nomn."""
    try:
        from utils.normalizer import _MORPH as _qm
    except Exception:  # noqa: BLE001
        return []
    out = []
    for t in re.findall(r"[а-яё]+", (seed or "").lower()):
        if len(t) < 3:
            continue
        p = _qm.parse(t)[0]
        tag = str(p.tag)
        dep = ("ADJF" in tag or "PRTF" in tag) or ("NOUN" in tag and "nomn" not in tag)
        out.append((t.replace("ё", "е"), (p.normal_form or t).replace("ё", "е"), dep))
    return out


def _qual_is_dependent(word: str, forms: list) -> bool:
    """Недостающая лемма L1.5 (бывает искажена: «цветок» при «цветов» → «цвет») — зависимое слово сида?
    Совпадение по начальной форме, слову или первым 4 буквам. Не нашли — не судим (False)."""
    w = (word or "").replace("ё", "е")
    for t, nf, dep in forms:
        if nf == w or t == w or (len(w) >= 4 and t[:4] == w[:4]):
            return dep
    return False


def _qualifier_check_pass(result: dict, seed: str, country: str, language: str, tracer=None,
                          base_config=None) -> dict:
    """Q1: возвращает карту срезанных {kw: {blocked_by, reason}} (пустую, если резать нечего).
    Срезанные убираются из result["keywords"] / result["keywords_grey"] и уходят в anchors;
    статистика — в result["_l2_5_qualifier_stats"] (цена потом прибавляется к l2_5_stats)."""
    if os.environ.get("QUAL_CHECK_OFF", "").strip() == "1":
        return {}
    import dataclasses
    _norm = lambda x: " ".join((x or "").lower().replace("ё", "е").split())

    def _kw(item):
        if isinstance(item, str):
            return item
        if isinstance(item, dict):
            return item.get("keyword") or item.get("query") or ""
        return ""

    reasons = {}
    for r in result.get("_l1_5_diag") or []:
        if isinstance(r, dict):
            rs = str(r.get("reason") or "")
            if rs.startswith("main_axes_proven_other_missing:"):
                reasons[_norm(r.get("keyword"))] = rs
    if not reasons:
        return {}
    groups: dict = {}
    # for src in ("keywords", "keywords_grey"):                                    # q1_0.1
    #     for item in result.get(src) or []:
    #         k = _kw(item)
    #         rs = reasons.get(_norm(k))
    #         if not rs:
    #             continue
    #         miss = tuple(sorted({m.split(":", 1)[1] for m in rs.split(":", 1)[1].split(",")
    #                              if m.startswith("no_proof:") and m.split(":", 1)[1]}))
    #         if miss and k not in groups.setdefault(miss, []):
    #             groups[miss].append(k)
    # if not groups:
    #     return {}
    # base = base_config or _build_l2_5_config()
    # place_cache: dict = {}
    # st = {"build": "q1_0.1", "groups": 0, "input": 0, "cut": 0, "skipped_place": 0, "cost_usd": 0.0, "errors": 0}
    place_cache: dict = {}
    forms = _qual_seed_forms(seed)
    st = {"build": "q1_0.3", "groups": 0, "input": 0, "cut": 0, "skipped_place": 0, "skipped_intent": 0,
          "cost_usd": 0.0, "errors": 0}
    for src in ("keywords", "keywords_grey"):
        for item in result.get(src) or []:
            k = _kw(item)
            rs = reasons.get(_norm(k))
            if not rs:
                continue
            miss = tuple(sorted({m.split(":", 1)[1] for m in rs.split(":", 1)[1].split(",")
                                 if m.startswith("no_proof:") and m.split(":", 1)[1]}))
            if not miss:
                continue
            if any(_qual_is_place(m, place_cache) for m in miss):      # место — дело гео-правил
                st["skipped_place"] += 1
                continue
            dep = tuple(m for m in miss if _qual_is_dependent(m, forms))
            if not dep:                                                   # нет уточнения предмета («цена»)
                st["skipped_intent"] += 1
                continue
            if k not in groups.setdefault(dep, []):
                groups[dep].append(k)
    if not groups:
        if st["skipped_place"] or st["skipped_intent"]:
            result["_l2_5_qualifier_stats"] = st
        return {}
    base = base_config or _build_l2_5_config()
    cut_all: dict = {}
    cut_anchors = []
    trace = []
    _t0 = time.time()
    for miss, keys in groups.items():
        # if any(_qual_is_place(m, place_cache) for m in miss):   # q1_0.1 — теперь при разборе ключей выше
        #     st["skipped_place"] += len(keys)
        #     continue
        # cfg = dataclasses.replace(base, region=(country or "ua").lower(), language=language or "ru",
        #                           system_prompt=QUAL_PROMPT.format(missing=", ".join(miss)))   # q1_0.2
        # q1_0.3: до 12 пакетов одновременно — проверка стоит до L3 и не должна удлинять прогон (было ~3 с на 218 ключей)
        cfg = dataclasses.replace(base, region=(country or "ua").lower(), language=language or "ru",
                                  system_prompt=QUAL_PROMPT.format(missing=", ".join(miss)),
                                  max_parallel=max(int(getattr(base, "max_parallel", 4) or 4), 12))
        sub = apply_l2_5_filter({"keywords": list(keys), "anchors": []}, seed, True, cfg)
        s2 = sub.get("l2_5_stats") or {}
        st["groups"] += 1
        st["input"] += len(keys)
        try:
            st["cost_usd"] += float(s2.get("cost_usd") or 0)
            st["errors"] += int(s2.get("l2_5_error") or 0)
        except (TypeError, ValueError):
            pass
        why = QUAL_REASON.format(missing=", ".join(miss))
        for t in sub.get("_l2_5_trace") or []:
            trace.append({"keyword": t.get("keyword"), "binary": t.get("binary"), "missing": list(miss)})
            if t.get("binary") == 0:
                cut_all[t["keyword"]] = why
        for a in sub.get("anchors") or []:
            if isinstance(a, dict) and a.get("anchor_reason") == "L2_5_TRASH":
                a["anchor_reason"] = "L2_5_QUALIFIER_TRASH"
                cut_anchors.append(a)
    st["cost_usd"] = round(st["cost_usd"], 6)
    st["cut"] = len(cut_all)
    st["wall"] = round(time.time() - _t0, 2)
    result["_l2_5_qualifier_stats"] = st
    result["_l2_5_qualifier_trace"] = trace
    logger.info(f"[L2.5 qualifier] groups={st['groups']} input={st['input']} cut={st['cut']} "
                f"skipped_place={st['skipped_place']} wall={st['wall']}s cost=${st['cost_usd']}")
    if not cut_all:
        return {}
    cut_norm = {_norm(k) for k in cut_all}
    if tracer is not None:
        tracer.before_filter("l2_5_qualifier", list(result.get("keywords") or []) + list(result.get("keywords_grey") or []))
    result["keywords"] = [k for k in result.get("keywords") or [] if _norm(_kw(k)) not in cut_norm]
    result["keywords_grey"] = [k for k in result.get("keywords_grey") or [] if _norm(_kw(k)) not in cut_norm]
    result.setdefault("anchors", []).extend(cut_anchors)
    if "keywords_grey_count" in result:
        result["keywords_grey_count"] = len(result["keywords_grey"])
    for ck in ("count", "total_count", "total_unique_keywords"):
        if ck in result:
            result[ck] = len(result["keywords"])
    if tracer is not None:
        tracer.after_filter("l2_5_qualifier", list(result["keywords"]) + list(result["keywords_grey"]), reasons=cut_all)
    return {kw: {"blocked_by": "l2_5_filter", "reason": why} for kw, why in cut_all.items()}


def apply_filters_traced(result: dict, seed: str, country: str, 
                          method: str, language: str = "ru", deduplicate: bool = False,
                          enabled_filters: str = "pre,geo,bpf", l2_config = None, l2_5_config = None, l3_config = None,
                          seedless_gate_keys = "all") -> dict:
    # sag_0.2: по умолчанию "all" — шаг для всех ключей без слов сида (до этого None и набор ключей планировщика).
    # seedless_gate_keys (sag_0.1): ключи, к которым применяется шаг «действие сида» после L1.5
    # (filters/seedless_action_gate.py). Сейчас — идеи планировщика Google, которых нет у парсера. None → шага нет.
    """
    Применяет цепочку фильтров с трассировкой.
    Порядок: pre_filter → geo_garbage → BPF → deduplicate → L0 → L2 → L3
    Заблокированные ключи добавляются в result["anchors"] с указанием фильтра.
    
    enabled_filters: через запятую какие фильтры включены.
        "pre"  = pre_filter
        "geo"  = geo_garbage_filter  
        "bpf"  = batch_post_filter
        "l0"   = L0 tail classifier
        "l2"   = L2 Tri-Signal classifier (PMI + Centroid + L0 signals)
        "l3"   = L3 DeepSeek LLM classifier (remaining GREY)
        "none" = все выключены (сырые данные)
        "all" или "pre,geo,bpf,l0,l2,l3" = все включены (по умолчанию)
    """
    # Парсим флаги
    ef = enabled_filters.lower().strip()
    if ef == "all":
        ef = "pre,geo,bpf,l0,l15v2,l2,l3"
    parts = [x.strip() for x in ef.split(",")]
    run_pre = "pre" in parts
    run_geo = "geo" in parts
    # geo_exist: АВТОМАТ (решение Andrew) — запускается сам, если в сиде есть гео
    # (триггер внутри фильтра: нет гео → no_geo_in_seed, ноль вызовов). Отключение: флаг "nogeoexist".
    # run_geoexist = "nogeoexist" not in parts   # ← до 2026-09-05: срабатывал и при filters="none"/без "geo" —
    #   автопилот сначала тянет сырьё с filters=none, и geo_exist отрабатывал на сыром харвесте (300 хвостов,
    #   16 с, $0.0125 за прогон впустую — §8.4). Теперь только вместе с geo_garbage, после него.
    run_geoexist = run_geo and ("nogeoexist" not in parts)
    run_bpf = "bpf" in parts
    run_l0 = "l0" in parts
    # L1.5 version: l15 → v1 (старый), l15v2 → v2 (E5-large + inverted)
    run_l15_v1 = "l15" in parts
    run_l15_v2 = "l15v2" in parts
    run_l15 = run_l15_v1 or run_l15_v2
    run_l2 = "l2" in parts
    run_l25 = "l25" in parts
    run_l3 = "l3" in parts
    
    l15_version = "v2" if run_l15_v2 else ("v1" if run_l15_v1 else "off")
    logger.info(f"[FILTERS] enabled_filters='{enabled_filters}' → pre={run_pre} geo={run_geo} geoexist={run_geoexist} bpf={run_bpf} l0={run_l0} l1.5={l15_version} l2={run_l2} l2.5={run_l25} l3={run_l3}")
    
    parser.tracer.start_request(seed=seed, country=country, method=method)
    
    if "anchors" not in result:
        result["anchors"] = []
    
    # Словарь реальных замеров: filter_name → секунды
    _timings: dict = {}

    # ═══════════════════════════════════════════════════════════════
    # ДЕДУПЛИКАЦИЯ НА ВХОДЕ — до всех фильтров
    # Ключи от нескольких парсеров могут пересекаться.
    # Один проход O(N) по set, сохраняет порядок первого вхождения.
    # ═══════════════════════════════════════════════════════════════
    _seen: set = set()
    _deduped: list = []
    for _kw in result.get("keywords", []):
        _key = (_kw.lower().strip() if isinstance(_kw, str) else _kw.get("query", "").lower().strip())
        if _key and _key not in _seen:
            _seen.add(_key)
            _deduped.append(_kw)
    if len(_deduped) < len(result.get("keywords", [])):
        _dup_count = len(result.get("keywords", [])) - len(_deduped)
        logger.info(f"[DEDUP] removed {_dup_count} duplicate keywords before filters")
    result["keywords"] = _deduped

    before_set = set(k.lower().strip() if isinstance(k, str) else k.get("query","").lower().strip() for k in result.get("keywords", []))

    # PRE-ФИЛЬТР
    if run_pre:
        parser.tracer.before_filter("pre_filter", result.get("keywords", []))
        _t0 = time.time()
        result = apply_pre_filter(result, seed=seed)
        _timings["pre_filter"] = round(time.time() - _t0, 4)
        _pre_reasons = result.pop("_blocked_reasons", {})
        parser.tracer.after_filter("pre_filter", result.get("keywords", []), reasons=_pre_reasons)
        
        after_set = set(k.lower().strip() if isinstance(k, str) else k.get("query","").lower().strip() for k in result.get("keywords", []))
        for kw in (before_set - after_set):
            result["anchors"].append(kw)
        before_set = after_set
    
    # ГЕО-ФИЛЬТР
    if run_geo:
        parser.tracer.before_filter("geo_garbage_filter", result.get("keywords", []))
        _t0 = time.time()
        result = filter_geo_garbage(result, seed=seed, target_country=country)
        _timings["geo_garbage_filter"] = round(time.time() - _t0, 4)
        _geo_reasons = result.pop("_blocked_reasons", {})
        parser.tracer.after_filter("geo_garbage_filter", result.get("keywords", []), reasons=_geo_reasons)
        
        after_set = set(k.lower().strip() if isinstance(k, str) else k.get("query","").lower().strip() for k in result.get("keywords", []))
        for kw in (before_set - after_set):
            result["anchors"].append(kw)
        before_set = after_set

    # GEO EXIST (LLM): существование гео-хвостов в локации сида; включается флагом "geoexist"
    if run_geoexist:
        from filters import apply_geo_exist_filter, GeoExistConfig
        parser.tracer.before_filter("geo_exist_filter", result.get("keywords", []))
        _t0 = time.time()
        result = apply_geo_exist_filter(result, seed=seed, config=GeoExistConfig(country=country))
        _timings["geo_exist_filter"] = round(time.time() - _t0, 4)
        _ge_reasons = {kw: {"blocked_by": "geo_exist_filter", "reason": f"гео не существует: {t['tail']}"}
                       for t in result.get("_geo_exist_trace", []) if not t["exists"] for kw in t["keywords"]}
        parser.tracer.after_filter("geo_exist_filter", result.get("keywords", []), reasons=_ge_reasons)
        after_set = set(k.lower().strip() if isinstance(k, str) else k.get("query","").lower().strip() for k in result.get("keywords", []))
        before_set = after_set

    # BATCH POST-FILTER
    _bpf_own_geo = set()  # метка own_geo от BPF → передаётся в L0
    _bpf_c5_intl = set()  # С5 шаг 4: ключи с чужим местом, пропущенные BPF по правилу С5 → L0 не даёт VALID
    _bpf_c5_own = set()   # С5 19.12: из них — со своим местом рядом
    if run_bpf:
        parser.tracer.before_filter("batch_post_filter", result.get("keywords", []))
        _t0 = time.time()
        bpf_result = parser.post_filter.filter_batch(
            keywords=result.get("keywords", []),
            seed=seed,
            country=country,
            language=language,
            c5_fixd_dir=result.get("_c5_fixd_dir"),   # П9 19.12: пакет «куда» (ответ geo_garbage)
        )
        result["keywords"] = bpf_result["keywords"]
        _bpf_own_geo = bpf_result.get("own_geo_keywords", set()) or set()
        _bpf_c5_intl = bpf_result.get("c5_intl_keywords", set()) or set()   # С5 шаг 4
        _bpf_c5_own = bpf_result.get("c5_own_keywords", set()) or set()     # С5 19.12
        _timings["batch_post_filter"] = round(time.time() - _t0, 4)
        _bpf_reasons = bpf_result.get("blocked_reasons", {})
        parser.tracer.after_filter("batch_post_filter", result.get("keywords", []), reasons=_bpf_reasons)
        
        after_set = set(k.lower().strip() if isinstance(k, str) else k.get("query","").lower().strip() for k in result.get("keywords", []))
        for kw in (before_set - after_set):
            result["anchors"].append(kw)
    
    # ДЕДУПЛИКАЦИЯ (опционально)
    if deduplicate:
        parser.tracer.before_filter("deduplicate", result.get("keywords", []))
        _t0 = time.time()
        result = deduplicate_final_results(result)
        _timings["deduplicate"] = round(time.time() - _t0, 4)
        parser.tracer.after_filter("deduplicate", result.get("keywords", []))
    
    # L0 КЛАССИФИКАТОР
    if run_l0:
        parser.tracer.before_filter("l0_filter", result.get("keywords", []))
        _t0 = time.time()
        result = apply_l0_filter(
            result,
            seed=seed,
            target_country=country,
            geo_db=GEO_DB,
            brand_db=BRAND_DB,
            retailer_db=RETAILER_DB,
            own_geo_keywords=_bpf_own_geo,
            # c5_intl_keywords=_bpf_c5_intl,   # С5 шаг 4 (1-я редакция: только метка батч-фильтра)
            # С5 шаг 4: и метка geo_garbage — он пропускает «гео сида + чужое место», а батч-фильтр такие ключи
            # (с городом сида) дальше не проверяет
            c5_intl_keywords=(_bpf_c5_intl | set(result.get("_c5_intl_keywords") or [])),
            c5_own_keywords=(_bpf_c5_own | set(result.get("_c5_own_keywords") or [])),   # С5 19.12
            c5_fixd_dir=result.get("_c5_fixd_dir"),   # П9 19.12
        )
        _timings["l0_filter"] = round(time.time() - _t0, 4)
        
        l0_trace = result.get("_l0_trace", [])
        l0_trash = [r["keyword"] for r in l0_trace if r.get("label") == "TRASH"]
        
        parser.tracer.after_l0_filter(
            valid=result.get("keywords", []),
            trash=l0_trash,
            grey=result.get("keywords_grey", []),
            l0_trace=l0_trace,
        )
    
    # L1.5 DOMAIN ANCHOR FILTER (между L0 и L2)
    # Отсекает явный off-topic мусор из GREY через domain anchor (object_seed + qualifier).
    # 
    # Версия выбирается в HTML radio: 
    #   l15   → v1 (старая логика — Default PASS, режем мусор)
    #   l15v2 → v2 (новая E5-large + inverted logic — Default TRASH, спасаем)
    _l1_5_stage_data = None
    _l1_5_blocked_map = None
    if run_l15 and result.get("keywords_grey"):
        parser.tracer.before_filter("l1_5_filter", result.get("keywords_grey", []))
        _grey_before = len(result.get("keywords_grey", []))
        _valid_before = len(result.get("keywords", []))
        _t0 = time.time()
        
        if run_l15_v2:
            logger.info("[L1.5] Using V2 (E5-large + inverted logic)")
            result = apply_l1_5_filter_v2(result, seed)
        else:
            logger.info("[L1.5] Using V1 (MiniLM + default-pass logic)")
            result = apply_l1_5_filter(result, seed)
        
        _timings["l1_5_filter"] = round(time.time() - _t0, 4)
        _grey_after = len(result.get("keywords_grey", []))
        _valid_after = len(result.get("keywords", []))
        
        l1_5_trace = result.get("_l1_5_trace", [])
        l1_5_trashed = [r["keyword"] for r in l1_5_trace]
        
        # Reasons для blocked-таблицы в трейсере
        l1_5_reasons = {r["keyword"]: r.get("reason", "no_domain_anchor") for r in l1_5_trace}
        
        # Используем стандартный after_filter (как у pre/geo/bpf)
        # signature: name, kept_keywords, reasons={kw: reason}
        parser.tracer.after_filter(
            "l1_5_filter",
            result.get("keywords_grey", []),  # что осталось в GREY
            reasons=l1_5_reasons,
        )
        
        logger.info(f"[L1.5] grey: {_grey_before} → {_grey_after}, trashed: {len(l1_5_trashed)}")
        
        # Сохраняем данные для инжекта ПОСЛЕ tracer.finish_request()
        # (нельзя писать сейчас — finish_request перезапишет _trace в конце)
        _l1_5_stage_data = {
            "name": "l1_5_filter",
            "input": _grey_before,
            "output": _grey_after,
            "valid": _grey_after,
            "blocked": _grey_before - _grey_after,
            "grey": _grey_after,
            "time": _timings["l1_5_filter"],
        }
        _l1_5_blocked_map = {
            tr["keyword"]: {
                "blocked_by": "l1_5_filter",
                "reason": tr.get("reason", "no_domain_anchor"),
            }
            for tr in l1_5_trace
        }
    else:
        _l1_5_stage_data = None
        _l1_5_blocked_map = None
    
    # sag_0.1: шаг «действие сида» — сразу после L1.5 v2, до L2/L3. Только ключи из seedless_gate_keys.
    _seedless_gate_blocked_map = {}
    if seedless_gate_keys and run_l15_v2 and result.get("keywords_grey"):
        try:
            _t0 = time.time()
            _seedless_gate_blocked_map = apply_seedless_action_gate(result, seedless_gate_keys)
            _timings["seedless_action_gate"] = round(time.time() - _t0, 4)
        except Exception as e:
            logger.error(f"[SEEDLESS GATE] error: {e}")

    # L2 СЕМАНТИЧЕСКИЙ КЛАССИФИКАТОР
    if run_l2 and result.get("keywords_grey"):
        parser.tracer.before_filter("l2_filter", result.get("keywords_grey", []))
        _t0 = time.time()
        result = apply_l2_filter(
            result,
            seed=seed,
            enable_l2=True,
            config=l2_config,
        )
        _timings["l2_filter"] = round(time.time() - _t0, 4)
        
        l2_stats = result.get("l2_stats", {})
        l2_trace = result.get("_l2_trace", [])
        
        logger.info(
            f"[L2] VALID: {l2_stats.get('l2_valid', 0)}, "
            f"TRASH: {l2_stats.get('l2_trash', 0)}, "
            f"GREY remaining: {l2_stats.get('l2_grey', 0)} "
            f"({l2_stats.get('reduction_pct', 0)}% reduction)"
        )
        
        parser.tracer.after_l2_filter(
            valid=result.get("keywords", []),
            trash=[a for a in result.get("anchors", []) if isinstance(a, dict) and a.get("anchor_reason") == "L2_TRASH"],
            grey=result.get("keywords_grey", []),
            l2_stats=l2_stats,
            l2_trace=l2_trace,
        )
    
    # Q1 (2026-12-22, Andrew «да»): ключи «главные слова сида есть, уточнения нет» — проверка смысла до L3
    _qual_blocked_map = {}
    if run_l25 and (result.get("keywords") or result.get("keywords_grey")):
        try:
            _t0 = time.time()
            _qual_blocked_map = _qualifier_check_pass(result, seed, country, language, parser.tracer, l2_5_config)
            _timings["l2_5_qualifier"] = round(time.time() - _t0, 4)
        except Exception as e:  # noqa: BLE001 — сбой проверки ключи не режет
            logger.error(f"[L2.5 qualifier] error: {e}")

    # L2.5 GEMINI FLASH-LITE — ЧИСТКА ВАЛИДОВ (между L2 и L3, по result["keywords"], НЕ по grey)
    _l2_5_stage_data = None
    _l2_5_blocked_map = None
    _l25_l3_forked = False

    # ── ПАРАЛЛЕЛЬНАЯ ВИЛКА L2.5 ∥ L3 ─────────────────────────────────────────
    # Оба включены и обоим есть что делать → гоним одновременно (wall = max вместо суммы).
    # Слияние в _run_l25_l3_fork воспроизводит порядок последовательного прогона.
    if run_l25 and run_l3 and result.get("keywords") and result.get("keywords_grey"):
        _l25_l3_forked = True
        _valids_in = list(result.get("keywords", []))
        _grey_in = list(result.get("keywords_grey", []))
        _valids_before = len(_valids_in)
        parser.tracer.before_filter("l2_5_filter", _valids_in)
        cfg25 = l2_5_config or _build_l2_5_config()
        cfg = l3_config or _build_l3_config()
        _apply_run_region(cfg25, cfg, country)   # rr_0.1

        result, _fork_wall, _r25, _r3 = _run_l25_l3_fork(result, seed, cfg25, cfg)
        # Сумма _timings должна равняться реальному времени: вилка учитывается один раз
        _timings["l2_5_filter"] = _fork_wall
        _timings["l3_filter"] = 0.0
        logger.info(f"[L2.5∥L3] fork wall={_fork_wall}s (обе стадии одновременно)")

        # ── пост-обработка L2.5 (идентична последовательной ветке) ──
        l2_5_stats = result.get("l2_5_stats", {})
        l2_5_trace = result.get("_l2_5_trace", [])
        _valids_after = len(_r25.get("keywords", []))
        _l25_removed = [t["keyword"] for t in l2_5_trace if t.get("binary") == 0]
        logger.info(
            f"[L2.5] VALID: {l2_5_stats.get('l2_5_valid', 0)}, "
            f"TRASH: {l2_5_stats.get('l2_5_trash', 0)}, "
            f"ERROR: {l2_5_stats.get('l2_5_error', 0)} "
            f"(tokens: {l2_5_stats.get('total_tokens', 0)}, wall: {l2_5_stats.get('wall_time_sec', 0)}s)"
        )
        _l25_reasons = {kw: "семантическое несоответствие SEED (L2.5 Gemini)" for kw in _l25_removed}
        parser.tracer.after_filter("l2_5_filter", _r25.get("keywords", []), reasons=_l25_reasons)
        _l2_5_stage_data = {
            "name": "l2_5_filter",
            "input": _valids_before,
            "output": _valids_after,
            "valid": _valids_after,
            "blocked": _valids_before - _valids_after,
            "grey": 0,
            "time": _timings["l2_5_filter"],
            "tokens": l2_5_stats.get("total_tokens", 0),
        }
        _l2_5_blocked_map = {
            kw: {"blocked_by": "l2_5_filter", "reason": "семантическое несоответствие SEED (L2.5 Gemini)"}
            for kw in _l25_removed
        }

        # ── пост-обработка L3 (идентична последовательной ветке) ──
        parser.tracer.before_filter("l3_filter", _grey_in)
        l3_stats = result.get("l3_stats", {})
        l3_trace = result.get("_l3_trace", [])
        logger.info(
            f"[L3] VALID: {l3_stats.get('l3_valid', 0)}, "
            f"TRASH: {l3_stats.get('l3_trash', 0)}, "
            f"ERROR: {l3_stats.get('l3_error', 0)} "
            f"(API: {l3_stats.get('api_time', 0)}s)"
        )
        l3_valid_kws = [t["keyword"] for t in l3_trace if t.get("label") == "VALID"]
        l3_trash_kws = [t["keyword"] for t in l3_trace if t.get("label") == "TRASH"]
        l3_error_kws = [t["keyword"] for t in l3_trace if t.get("label") == "ERROR"]
        parser.tracer.after_l3_filter(
            valid=l3_valid_kws,
            trash=l3_trash_kws,
            error=l3_error_kws,
            l3_stats=l3_stats,
            l3_trace=l3_trace,
        )

    if not _l25_l3_forked and run_l25 and result.get("keywords"):
        _valids_before = len(result.get("keywords", []))
        parser.tracer.before_filter("l2_5_filter", result.get("keywords", []))
        _t0 = time.time()
        cfg25 = l2_5_config or _build_l2_5_config()
        _apply_run_region(cfg25, None, country)   # rr_0.1
        result = apply_l2_5_filter(
            result,
            seed=seed,
            enable_l2_5=True,
            config=cfg25,
        )
        _timings["l2_5_filter"] = round(time.time() - _t0, 4)
        
        l2_5_stats = result.get("l2_5_stats", {})
        l2_5_trace = result.get("_l2_5_trace", [])
        _valids_after = len(result.get("keywords", []))
        _l25_removed = [t["keyword"] for t in l2_5_trace if t.get("binary") == 0]
        
        logger.info(
            f"[L2.5] VALID: {l2_5_stats.get('l2_5_valid', 0)}, "
            f"TRASH: {l2_5_stats.get('l2_5_trash', 0)}, "
            f"ERROR: {l2_5_stats.get('l2_5_error', 0)} "
            f"(tokens: {l2_5_stats.get('total_tokens', 0)}, wall: {l2_5_stats.get('wall_time_sec', 0)}s)"
        )
        
        # reasons-карта для таблицы заблокированных в трейсере
        _l25_reasons = {kw: "семантическое несоответствие SEED (L2.5 Gemini)" for kw in _l25_removed}
        parser.tracer.after_filter("l2_5_filter", result.get("keywords", []), reasons=_l25_reasons)
        
        # Данные для инжекта в pipeline-трассу ПОСЛЕ finish_request (как L1.5).
        # tokens/time → отрисуются в плитке стадии в HTML.
        _l2_5_stage_data = {
            "name": "l2_5_filter",
            "input": _valids_before,
            "output": _valids_after,
            "valid": _valids_after,
            "blocked": _valids_before - _valids_after,
            "grey": 0,
            "time": _timings["l2_5_filter"],
            "tokens": l2_5_stats.get("total_tokens", 0),
        }
        _l2_5_blocked_map = {
            kw: {"blocked_by": "l2_5_filter", "reason": "семантическое несоответствие SEED (L2.5 Gemini)"}
            for kw in _l25_removed
        }
    
    # L3 DEEPSEEK LLM КЛАССИФИКАТОР
    if not _l25_l3_forked and run_l3 and result.get("keywords_grey"):
        parser.tracer.before_filter("l3_filter", result.get("keywords_grey", []))
        _t0 = time.time()
        cfg = l3_config or _build_l3_config()
        _apply_run_region(None, cfg, country)   # rr_0.1
        result = apply_l3_filter(
            result,
            seed=seed,
            enable_l3=True,
            config=cfg,
        )
        _timings["l3_filter"] = round(time.time() - _t0, 4)
        
        l3_stats = result.get("l3_stats", {})
        l3_trace = result.get("_l3_trace", [])
        
        logger.info(
            f"[L3] VALID: {l3_stats.get('l3_valid', 0)}, "
            f"TRASH: {l3_stats.get('l3_trash', 0)}, "
            f"ERROR: {l3_stats.get('l3_error', 0)} "
            f"(API: {l3_stats.get('api_time', 0)}s)"
        )
        
        l3_valid_kws = [t["keyword"] for t in l3_trace if t.get("label") == "VALID"]
        l3_trash_kws = [t["keyword"] for t in l3_trace if t.get("label") == "TRASH"]
        l3_error_kws = [t["keyword"] for t in l3_trace if t.get("label") == "ERROR"]
        
        parser.tracer.after_l3_filter(
            valid=l3_valid_kws,
            trash=l3_trash_kws,
            error=l3_error_kws,
            l3_stats=l3_stats,
            l3_trace=l3_trace,
        )
    
    # L2.5, второй заход: ключи без слов сида, поднятые L3 в VALID (см. _seedless_intent_pass)
    # ВЫКЛЮЧЕН 2026-11-28 (sag_0.1): на живом прогоне срезал 0 из 32 — промпт перекрёстного фильтра
    # для этой задачи мягкий. Заменён шагом «действие сида» после L1.5. Вернуть: убрать «False and».
    _seedless_blocked_map = {}
    if False and run_l25 and run_l3:
        try:
            _t0 = time.time()
            _seedless_blocked_map = _seedless_intent_pass(result, seed, country, language)
            _timings["l2_5_seedless"] = round(time.time() - _t0, 4)
        except Exception as e:
            logger.error(f"[L2.5 seedless] error: {e}")

    # Дедупликация anchors
    seen = set()
    unique_anchors = []
    for a in result["anchors"]:
        if isinstance(a, str):
            key = a.lower().strip()
        elif isinstance(a, dict):
            key = (a.get("keyword") or a.get("query") or "").lower().strip()
        else:
            key = ""
        if key and key not in seen:
            seen.add(key)
            unique_anchors.append(a)
    result["anchors"] = unique_anchors
    result["anchors_count"] = len(unique_anchors)
    
    # ── Группировка VALID по детекторным сигналам ─────────────────────────────
    # Добавляет result["groups"] со структурой:
    #   {"order": [...], "by_group": {...}, "summary": {...}}
    # Работает после всех фильтров (L0 + L2 + L3) — группирует финальный VALID пул.
    # L2/L3 promoted ключи без L0 сигналов попадают в группу "other".
    # Оригинальный result["keywords"] не меняется.
    _t0 = time.time()
    try:
        result = group_valid_keywords(result, seed=seed)
        _timings["grouping"] = round(time.time() - _t0, 4)
    except Exception as e:
        logger.warning(f"[GROUPING] Failed: {e}")
        result["groups"] = {"order": [], "by_group": {}, "summary": {}}
    
    result["_trace"] = parser.tracer.finish_request()
    
    # Инжектим L1.5 stage в pipeline-трассу (после L0, перед L2)
    if _l1_5_stage_data and isinstance(result.get("_trace"), dict):
        stages = result["_trace"].setdefault("stages", [])
        # Найдём индекс l0_filter и вставим L1.5 сразу после него
        insert_idx = None
        for i, st in enumerate(stages):
            if st.get("name") == "l0_filter":
                insert_idx = i + 1
                break
        if insert_idx is not None:
            stages.insert(insert_idx, _l1_5_stage_data)
        else:
            stages.append(_l1_5_stage_data)
        
        # Добавим заблокированные ключи в таблицу
        if _l1_5_blocked_map:
            result["_trace"].setdefault("blocked_keywords", {}).update(_l1_5_blocked_map)

    # Инжектим L2.5 stage в pipeline-трассу (после l2_filter, перед l3).
    # Идемпотентно: если стадия уже есть — обновляем, иначе вставляем.
    if _l2_5_stage_data and isinstance(result.get("_trace"), dict):
        stages = result["_trace"].setdefault("stages", [])
        existing_idx = next((i for i, st in enumerate(stages) if st.get("name") == "l2_5_filter"), None)
        if existing_idx is not None:
            stages[existing_idx] = _l2_5_stage_data
        else:
            insert_idx = None
            for i, st in enumerate(stages):
                if st.get("name") == "l2_filter":
                    insert_idx = i + 1
                    break
            if insert_idx is not None:
                stages.insert(insert_idx, _l2_5_stage_data)
            else:
                stages.append(_l2_5_stage_data)
        if _l2_5_blocked_map:
            result["_trace"].setdefault("blocked_keywords", {}).update(_l2_5_blocked_map)

    # Q1: срезанные проверкой уточнения — в таблицу заблокированных (как срезы L2.5); цена — в общий l2_5_stats
    if _qual_blocked_map and isinstance(result.get("_trace"), dict):
        result["_trace"].setdefault("blocked_keywords", {}).update(_qual_blocked_map)
    _qst = result.pop("_l2_5_qualifier_stats", None)
    if isinstance(_qst, dict) and _qst:
        _b25 = result.get("l2_5_stats")
        if not isinstance(_b25, dict):
            _b25 = result["l2_5_stats"] = {}
        try:
            _b25["cost_usd"] = round(float(_b25.get("cost_usd") or 0) + float(_qst.get("cost_usd") or 0), 6)
        except (TypeError, ValueError):
            pass
        _b25["qualifier"] = _qst

    # sag_0.1: срезанные шагом «действие сида» — в таблицу заблокированных
    if _seedless_gate_blocked_map and isinstance(result.get("_trace"), dict):
        result["_trace"].setdefault("blocked_keywords", {}).update(_seedless_gate_blocked_map)

    # L2.5, второй заход: срезанные — в таблицу заблокированных (вне зависимости от стадии L2.5 выше)
    if _seedless_blocked_map and isinstance(result.get("_trace"), dict):
        result["_trace"].setdefault("blocked_keywords", {}).update(_seedless_blocked_map)
        # трейсер закрыл эти ключи как VALID (после L3) — убрать из выживших, поправить счётчики
        _tr = result["_trace"]
        _cut_low = {k.lower().strip() for k in _seedless_blocked_map}
        if isinstance(_tr.get("surviving_keywords"), list):
            _tr["surviving_keywords"] = [k for k in _tr["surviving_keywords"]
                                         if not (isinstance(k, str) and k.lower().strip() in _cut_low)]
        if isinstance(_tr.get("valid_keywords"), dict):
            for _k in [k for k in _tr["valid_keywords"] if isinstance(k, str) and k.lower().strip() in _cut_low]:
                _tr["valid_keywords"].pop(_k, None)
        if isinstance(_tr.get("output_count"), int) and isinstance(_tr.get("input_count"), int):
            _tr["output_count"] = max(0, _tr["output_count"] - len(_seedless_blocked_map))
            _tr["blocked_count"] = _tr["input_count"] - _tr["output_count"]

    result["_filter_timings"] = _timings  # ← реальные замеры времени
    result["_filters_enabled"] = {"pre": run_pre, "geo": run_geo, "bpf": run_bpf, "l0": run_l0, "l15": run_l15, "l2": run_l2, "l25": run_l25, "l3": run_l3, "rel": not parser.skip_relevance_filter}
    return result


class ApplyFiltersRequest(BaseModel):
    keywords: List[str]
    seed: str
    country: str = "ua"
    language: str = "ru"
    filters: str = "pre,geo,bpf,l0,l2"
    l2_pmi_valid: float = None
    l2_centroid_valid: float = None
    l2_centroid_trash: float = None
    l3_model: str = None      # ← модель L3 из UI (ключ реестра MODELS в l3_filter)
    l3_effort: str = None     # ← effort L3 из UI (low|medium|high)
    planner: bool = True      # ← kp_0.1: добавлять идеи планировщика Google (работает только при настроенном модуле)


@app.post("/api/apply-filters")
async def apply_filters_endpoint(req: ApplyFiltersRequest):
    """
    Применяет цепочку фильтров к готовому списку ключей без повторного парсинга.
    Принимает: keywords[], seed, country, language, filters, L2 пороги.
    Возвращает: keywords (VALID), keywords_grey (GREY), anchors (TRASH), trace, timings.
    """
    # kp_0.1: идеи планировщика Google добавляются к ключам парсера и идут через ту же цепочку.
    # kp is None (модуль не настроен или planner=false) → ключи и ответ ровно как до модуля.
    kp = await planner_before_filters(req.seed, req.keywords, req.country, req.language) if req.planner else None
    keywords_in = kp["keywords"] if kp else req.keywords

    # result = {                              # до kp_0.1 (точка отката)
    #     "seed": req.seed,
    #     "method": "apply-filters",
    #     "keywords": req.keywords,
    #     "anchors": [],
    #     "count": len(req.keywords),
    #     "anchors_count": 0,
    # }
    result = {
        "seed": req.seed,
        "method": "apply-filters",
        "keywords": keywords_in,
        "anchors": [],
        "count": len(keywords_in),
        "anchors_count": 0,
    }

    l2_config = _build_l2_config(req.l2_pmi_valid, req.l2_centroid_valid, req.l2_centroid_trash)
    l2_5_config = _build_l2_5_config()
    l3_config = _build_l3_config(model=req.l3_model, effort=req.l3_effort)

    result = apply_filters_traced(
        result,
        seed=req.seed,
        country=req.country,
        method="apply-filters",
        language=req.language,
        enabled_filters=req.filters,
        l2_config=l2_config,
        l2_5_config=l2_5_config,
        l3_config=l3_config,
        # sag_0.1: шаг «действие сида» — только идеи планировщика, которых нет у парсера
        # seedless_gate_keys=(set(kp.get("added") or []) if kp else None),   # sag_0.1: только планировщик
        seedless_gate_keys="all",                                              # sag_0.2: все ключи
    )

    if kp:   # kp_0.1: источники ключей, сводка по срезам, замер прошедших ключей
        try:
            result = await planner_after_filters(result, kp, req.country, req.language)
        except Exception as e:
            logger.error(f"[PLANNER] after-filters error: {e}")
            if isinstance(result, dict):
                result["planner"] = {"error": str(e)}

    return result


@app.get("/api/trace/last")
async def get_last_trace():
    """Возвращает последний отчёт трассировки"""
    return parser.tracer.finish_request() if parser.tracer.stages else {"message": "No trace available"}


@app.get("/api/trace/keyword")
async def trace_keyword(keyword: str = Query(..., description="Ключевое слово для трассировки")):
    """Трассировка конкретного ключевого слова через все фильтры"""
    return parser.tracer.get_keyword_trace(keyword)


@app.get("/api/trace/toggle")
async def toggle_tracer(enabled: bool = Query(True, description="Включить/выключить трассировку")):
    """Включение/выключение трассировки"""
    parser.tracer.enabled = enabled
    return {"tracer_enabled": enabled}


@app.get("/debug/l2-diag")
async def l2_diagnostic():
    """Возвращает L2 diagnostic dump (centroid distances, PMI, decisions)."""
    import json as _json
    try:
        with open("l2_diagnostic.json", "r", encoding="utf-8") as f:
            return _json.load(f)
    except FileNotFoundError:
        return {"error": "l2_diagnostic.json not found — run a search with L2 enabled first"}
    except Exception as e:
        return {"error": str(e)}


@app.get("/debug/l1_5-trace")
async def l1_5_trace_endpoint(
    seed: str = Query(None, description="Сид для диагностики (например 'аккумулятор на скутер')"),
):
    """
    Диагностика L1.5 Domain Anchor Filter.
    
    Показывает:
    - object_anchor / qualifier извлечённые из seed
    - Состояние RuWordNet (загружен / нет / ошибка)
    - Synonyms / hyponyms / hypernyms для object_anchor
    - Путь к ruwordnet.db и его размер
    
    Использование: GET /debug/l1_5-trace?seed=аккумулятор+на+скутер
    """
    import os
    from filters.l1_5_filter import (
        extract_object_anchor,
        get_synonyms_for,
        _get_wn,
        _RUWORDNET_DB_PATH,
    )
    
    info: dict = {"seed": seed}
    
    # Состояние RuWordNet DB
    db_exists = os.path.exists(_RUWORDNET_DB_PATH)
    info["ruwordnet_db"] = {
        "path": _RUWORDNET_DB_PATH,
        "exists": db_exists,
        "size_mb": round(os.path.getsize(_RUWORDNET_DB_PATH) / 1024 / 1024, 1) if db_exists else None,
    }
    
    # Попытка инициализации RuWordNet (триггерит скачивание если нужно)
    wn = _get_wn()
    info["ruwordnet_loaded"] = wn is not None
    
    # Если есть seed — проанализируем
    if seed:
        obj, qual, qtext = extract_object_anchor(seed)
        info["object_anchor"] = obj
        info["qualifier"] = qual
        info["qualifier_text"] = qtext
        
        if obj:
            synonyms = get_synonyms_for(obj)
            info["synonyms_count"] = len(synonyms)
            info["synonyms"] = sorted(list(synonyms))[:30]  # первые 30
    
    return info


# ─────────────────────────────────────────────────────────────────────
#  DEBUG: замер контраста action-anchor vs deal-pole (L1.5, разовый)
# ---------------------------------------------------------------------
#  Гипотеза "контраст полюсов": action засчитывать не по порогу
#  cos(слово, anchor) ≥ 0.87, а по margin = cos(слово, anchor) −
#  cos(слово, deal-pole-центроид). Этот эндпоинт ТОЛЬКО МЕРЯЕТ числа
#  (margin/breakdown), фильтр не меняет. Эмбеддинги берутся тем же путём,
#  что в _prove_action (get_e5_word_embedding → норм. вектор;
#  e5_cosine_sim → dot), поэтому cos_anchor сопоставим с _l1_5_diag.
# ─────────────────────────────────────────────────────────────────────
def _ap_split(arg, fallback):
    """'a,b , c' → ['a','b','c']; пусто/None → fallback."""
    if not arg:
        return list(fallback)
    parts = [p.strip().lower() for p in arg.split(",")]
    parts = [p for p in parts if p]
    return parts or list(fallback)


def _ap_centroid(words, embed_fn):
    """Нормированный центроид эмбеддингов слов. → (vec|None, used_words).
    Слова, которые не удалось встроить, пропускаются (не ломают центроид)."""
    import numpy as np
    vecs, used = [], []
    for w in words:
        e = embed_fn(w)
        if e is not None:
            vecs.append(np.asarray(e, dtype=np.float32))
            used.append(w)
    if not vecs:
        return None, []
    c = np.mean(np.stack(vecs, axis=0), axis=0)
    n = float(np.linalg.norm(c))
    if n > 0:
        c = c / n
    return c.astype(np.float32), used


def _ap_compute(anchor, pole_words, probe_words, embed_fn, cos_fn):
    """ЧИСТАЯ логика замера (тестируется на моке отдельно).

    Для каждого probe-слова:
      cos_anchor     = cos(probe, anchor_lemma)          ← воспроизводит diag
      cos_pole       = cos(probe, deal-pole centroid)
      margin         = cos_anchor − cos_pole             ← кандидат-критерий
      pole_breakdown = cos(probe, каждое слово полюса)   ← чем именно тянет
    Плюс служебное: anchor_vs_pole_centroid (близок ли сам якорь к сделке),
    pole_cohesion (плотен ли полюс)."""
    anchor_emb = embed_fn(anchor)
    centroid, pole_used = _ap_centroid(pole_words, embed_fn)

    results = []
    for w in probe_words:
        we = embed_fn(w)
        if we is None:
            results.append({"word": w, "error": "embedding_failed"})
            continue
        cos_anchor = round(cos_fn(we, anchor_emb), 3) if anchor_emb is not None else None
        cos_pole = round(cos_fn(we, centroid), 3) if centroid is not None else None
        margin = (round(cos_anchor - cos_pole, 3)
                  if (cos_anchor is not None and cos_pole is not None) else None)
        breakdown = {p: round(cos_fn(we, embed_fn(p)), 3) for p in pole_words}
        results.append({
            "word": w,
            "cos_anchor": cos_anchor,
            "cos_pole": cos_pole,
            "margin": margin,
            "pole_breakdown": breakdown,
        })

    anchor_vs_pole = (round(cos_fn(anchor_emb, centroid), 3)
                      if (anchor_emb is not None and centroid is not None) else None)
    pole_cohesion = ({w: round(cos_fn(embed_fn(w), centroid), 3) for w in pole_used}
                     if centroid is not None else {})

    return {
        "anchor": anchor,
        "anchor_embedded": anchor_emb is not None,
        "pole_words": pole_words,
        "pole_words_used": pole_used,
        "anchor_vs_pole_centroid": anchor_vs_pole,
        "pole_cohesion": pole_cohesion,
        "results": results,
    }


# Дефолты = решающий кейс доставки (открыть URL без параметров).
_AP_DEFAULT_ANCHOR = "доставка"
_AP_DEFAULT_POLE = ["купить", "заказ", "цена", "покупка", "продажа", "стоимость"]
_AP_DEFAULT_WORDS = ["заказ", "отправка", "купить", "доставить", "привоз", "заказать", "доставка"]


@app.get("/debug/action-poles")
def action_poles_endpoint(
    anchor: str = Query("", description="action-якорь сида (дефолт 'доставка')"),
    pole: str = Query("", description="контр-полюс через запятую (дефолт транзакц. набор)"),
    words: str = Query("", description="пробы через запятую"),
):
    """РАЗОВЫЙ замер контраста action-anchor vs deal-pole (L1.5).

    Sync def (не async): инференс E5 блокирующий — FastAPI выполнит его в
    threadpool, не морозя event loop на время батча.

    Примеры:
        /debug/action-poles
        /debug/action-poles?anchor=доставка&pole=купить,заказ,цена&words=заказ,отправка,купить
    """
    from filters.e5_model import (
        get_e5_word_embedding,
        e5_cosine_sim,
        warm_e5_word_cache,
        is_e5_loaded,
        EMBEDDING_BACKEND,
    )
    try:
        from filters.l1_5_filter_v2 import COS_ACTION_HIGH as _cos_action_high
    except Exception:
        _cos_action_high = None

    a = (anchor or _AP_DEFAULT_ANCHOR).strip().lower()
    pole_words = _ap_split(pole, _AP_DEFAULT_POLE)
    probe_words = _ap_split(words, _AP_DEFAULT_WORDS)

    # Прогреваем кеш одним батчем (как делает фильтр) — быстрее, тем же путём.
    try:
        warm_e5_word_cache([a] + pole_words + probe_words)
    except Exception:
        pass  # не критично: _ap_compute всё равно встроит по одному

    # Модель грузится лениво. Если так и не поднялась — честно скажем.
    if not is_e5_loaded() and get_e5_word_embedding(a) is None:
        return {
            "backend": EMBEDDING_BACKEND,
            "error": "e5_model_not_loaded",
            "hint": "модель грузится лениво при первом запросе; повтори через ~10-30с",
        }

    payload = _ap_compute(
        a, pole_words, probe_words,
        get_e5_word_embedding, e5_cosine_sim,
    )
    payload["backend"] = EMBEDDING_BACKEND
    payload["COS_ACTION_HIGH_current"] = _cos_action_high
    payload["note"] = (
        "cos_anchor сверь с _l1_5_diag (заказ≈0.900, отправка≈0.891, "
        "купить≈0.851). margin=cos_anchor-cos_pole — кандидат-критерий вместо "
        "порога 0.87. Это ТОЛЬКО замер, фильтр не изменён."
    )
    return payload


@app.get("/debug/l0-trace")
async def l0_trace_endpoint(
    label: str = Query("all", description="Фильтр: all / valid / trash / grey / no_seed"),
    tail: str = Query(None, description="Поиск по tail (подстрока)"),
    keyword: str = Query(None, description="Поиск по keyword (подстрока)"),
):
    """
    Возвращает L0 diagnostic trace — tail extraction + detector signals для каждого ключа.
    
    Примеры:
        /debug/l0-trace                     — все ключи
        /debug/l0-trace?label=trash         — только TRASH
        /debug/l0-trace?tail=бу             — ключи с tail содержащим "бу"
        /debug/l0-trace?keyword=авито       — ключи с keyword содержащим "авито"
        /debug/l0-trace?label=no_seed       — ключи где seed не найден
    """
    import json as _json
    try:
        with open("l0_diagnostic.json", "r", encoding="utf-8") as f:
            diag = _json.load(f)
    except FileNotFoundError:
        return {"error": "l0_diagnostic.json not found — run a search with L0 enabled first"}
    except Exception as e:
        return {"error": str(e)}
    
    traces = diag.get("trace", [])
    
    # Фильтрация по label
    if label != "all":
        if label == "no_seed":
            traces = [t for t in traces if t.get("tail") is None]
        else:
            traces = [t for t in traces if t.get("label", "").lower() == label.lower()]
    
    # Фильтрация по tail подстроке
    if tail:
        tail_lower = tail.lower()
        traces = [t for t in traces if t.get("tail") and tail_lower in t["tail"].lower()]
    
    # Фильтрация по keyword подстроке
    if keyword:
        kw_lower = keyword.lower()
        traces = [t for t in traces if kw_lower in t.get("keyword", "").lower()]
    
    return {
        "seed": diag.get("seed"),
        "target_country": diag.get("target_country"),
        "stats": diag.get("stats"),
        "filter": {"label": label, "tail": tail, "keyword": keyword},
        "filtered_count": len(traces),
        "trace": traces,
    }


@app.get("/api/light-search")
async def light_search_endpoint(
    seed: str = Query(..., description="Базовый запрос"),
    country: str = Query("ua", description="Код страны"),
    region_id: int = Query(143, description="ID региона для Yandex"),
    language: str = Query("auto", description="Язык"),
    use_numbers: bool = Query(False, description="Добавить цифры"),
    parallel_limit: int = Query(5, description="Параллельных запросов (suffix)"),
    source: str = Query("google", description="Источник (для совместимости)"),
    filters: str = Query("all", description="Фильтры: all / none / pre,geo,bpf,rel,l0,l15,l2,l3"),
    operator: str = Query("купить", description="Оператор для prefix парсера"),
    l2_pmi_valid: float = Query(None, description="L2: PMI VALID threshold"),
    l2_centroid_valid: float = Query(None, description="L2: Centroid VALID threshold"),
    l2_centroid_trash: float = Query(None, description="L2: Centroid TRASH threshold"),
):
    """LIGHT SEARCH: Suffix Map + Prefix Map + Infix Map (новые парсеры v2)"""
    if language == "auto":
        language = parser.detect_seed_language(seed)

    ef = filters.lower().strip()
    parser.skip_relevance_filter = ("rel" not in ef) and (ef != "all")

    correction = await parser.autocorrect_text(seed, language)
    if correction.get("has_errors"):
        seed = correction["corrected"]

    start_time = time.time()

    # ── Запускаем 3 парсера параллельно ───────────────────────────────
    sp = get_suffix_parser()
    pp = get_prefix_parser()
    ip = get_infix_parser()

    # ДИАГНОСТИКА ЗАМЕДЛЕНИЯ (авг 2026): замер каждого парсера отдельно.
    # Wall-времена трёх корутин печатаются одной строкой [LIGHT-PROF] —
    # виновник 30+ секундного хвоста виден сразу, без модульных прогонов.
    async def _timed(name, coro):
        _t = time.time()
        try:
            res = await coro
            return res
        finally:
            logger.info(f"[LIGHT-PROF] {name}={round(time.time() - _t, 2)}s")

    suffix_res, prefix_res, infix_res = await asyncio.gather(
        _timed("suffix", sp.parse(seed=seed, country=country, language=language,
                 parallel_limit=parallel_limit, include_numbers=use_numbers)),
        _timed("prefix", pp.parse(seed=seed, operator=operator, country=country, language=language)),
        _timed("infix", ip.parse(seed=seed, country=country, language=language)),
        return_exceptions=True,
    )

    # ── Merge keywords (dedup by lowercase) ───────────────────────────
    combined = {}  # lower → display

    suffix_count = 0
    if not isinstance(suffix_res, Exception) and suffix_res is not None:
        for kw_data in (suffix_res.all_keywords or []):
            kw = kw_data.get("keyword", "")
            if kw:
                combined[kw.lower().strip()] = kw
        suffix_count = len(suffix_res.all_keywords or [])
    elif isinstance(suffix_res, Exception):
        logger.error(f"[LIGHT] suffix parser error: {suffix_res}")

    prefix_count = 0
    if not isinstance(prefix_res, Exception) and prefix_res is not None:
        for kw in (prefix_res.all_keywords or {}):
            combined[kw.lower().strip()] = kw
        prefix_count = len(prefix_res.all_keywords or {})
    elif isinstance(prefix_res, Exception):
        logger.error(f"[LIGHT] prefix parser error: {prefix_res}")

    infix_count = 0
    if not isinstance(infix_res, Exception) and infix_res is not None:
        for kw in (infix_res.all_keywords or {}):
            combined[kw.lower().strip()] = kw
        infix_count = len(infix_res.all_keywords or {})
    elif isinstance(infix_res, Exception):
        logger.error(f"[LIGHT] infix parser error: {infix_res}")

    elapsed = time.time() - start_time

    logger.info(
        f"[LIGHT] seed='{seed}' | suffix={suffix_count} prefix={prefix_count} "
        f"infix={infix_count} | merged={len(combined)} | {round(elapsed,2)}s"
    )

    result = {
        "seed": seed,
        "method": "light_search",
        "keywords": sorted(combined.values()),
        "anchors": [],
        "count": len(combined),
        "anchors_count": 0,
        "suffix_count": suffix_count,
        "prefix_count": prefix_count,
        "infix_count": infix_count,
        "elapsed_time": round(elapsed, 2),
    }

    l2_config = _build_l2_config(l2_pmi_valid, l2_centroid_valid, l2_centroid_trash)
    l3_config = _build_l3_config()
    result = apply_filters_traced(
        result, seed, country, method="light-search",
        language=language, enabled_filters=filters,
        l2_config=l2_config, l3_config=l3_config,
    )

    if correction.get("has_errors"):
        result["original_seed"] = correction["original"]
        result["corrections"] = correction.get("corrections", [])

    return apply_smart_fix(result, seed, language)


# --- Релевантный поиск: воркер (новый режим РЯДОМ со старым; /api/light-search не меняется) ---
# /api/relevant-search + /relevant-search. Регистрация после light_search_endpoint: воркер
# вызывает его напрямую как функцию, чтобы сырьё вариантов совпадало с index/autopilot.
try:
    from utils.relevant_worker import register_relevant_worker      # файл в utils/
except ImportError:
    from relevant_worker import register_relevant_worker            # файл в корне
# register_relevant_worker(app, light_search_endpoint)  # v0.1: только сбор сырья
register_relevant_worker(app, light_search_endpoint,
    filter_ctx={"apply": apply_filters_traced, "l2": _build_l2_config,   # v0.2: конвейер —
                "l25": _build_l2_5_config, "l3": _build_l3_config})      # фильтры со своим сидом на источник

# --- Счёт запросов прямого поиска: /api/light-search-count (Andrew 29.12.2026) ---
# Отдельный эндпоинт РЯДОМ с /api/light-search (тот не меняется): те же три парсера с теми же параметрами,
# без фильтров; отдаёт только числа — сколько HTTP-запросов ушло, сколько подсказок вернулось, сколько разных.
# Сбой импорта не должен ронять сервис — только сообщение в лог.
try:
    from parser.light_count_endpoint import register_light_count_endpoint
    register_light_count_endpoint(app, parser, get_suffix_parser, get_prefix_parser, get_infix_parser)
except Exception as _light_count_err:  # noqa: BLE001
    print(f"[light-search-count] не подключён: {_light_count_err!r}")


@app.get("/api/deep-search")
async def deep_search_endpoint(
    seed: str = Query(..., description="Базовый запрос"),
    country: str = Query("ua", description="Код страны (ua/us/de...)"),
    region_id: int = Query(143, description="ID региона для Yandex (143=Киев)"),
    language: str = Query("auto", description="Язык (auto/ru/uk/en)"),
    use_numbers: bool = Query(False, description="Добавить цифры 0-9"),
    parallel_limit: int = Query(10, description="Параллельных запросов", alias="parallel"),
    include_keywords: bool = Query(True, description="Включить список ключей"),
    filters: str = Query("all", description="Фильтры: all / none / pre,geo,bpf,rel,l0,l15,l2,l3"),
    l2_pmi_valid: float = Query(None, description="L2: PMI VALID threshold"),
    l2_centroid_valid: float = Query(None, description="L2: Centroid VALID threshold"),
    l2_centroid_trash: float = Query(None, description="L2: Centroid TRASH threshold"),
):
    """DEEP SEARCH: глубокий поиск (новые парсеры + морфология) — этап 2"""
    return {"status": "not_implemented", "message": "Deep Search будет подключён на этапе 2 (новые парсеры)", "seed": seed}


@app.get("/api/parse/morphology")
async def parse_morphology_endpoint(
    seed: str = Query(..., description="Базовый запрос"),
    country: str = Query("ua", description="Код страны"),
    region_id: int = Query(143, description="ID региона для Yandex"),
    language: str = Query("auto", description="Язык"),
    use_numbers: bool = Query(False, description="Добавить цифры"),
    parallel_limit: int = Query(10, description="Параллельных запросов"),
    source: str = Query("google", description="Источник: google/yandex/bing"),
    filters: str = Query("all", description="Фильтры: all / none / pre,geo,bpf,rel")
):
    """Только MORPHOLOGY метод"""

    if language == "auto":
        language = parser.detect_seed_language(seed)

    ef = filters.lower().strip()
    parser.skip_relevance_filter = ("rel" not in ef) and (ef != "all")

    correction = await parser.autocorrect_text(seed, language)
    if correction.get("has_errors"):
        seed = correction["corrected"]

    result = await parser.parse_morphology(seed, country, language, use_numbers, parallel_limit, source, region_id)
    
    result = apply_filters_traced(result, seed, country, method="morphology", language=language, enabled_filters=filters)

    if correction.get("has_errors"):
        result["original_seed"] = correction["original"]
        result["corrections"] = correction.get("corrections", [])

    return apply_smart_fix(result, seed, language)



# === Memory Audit Endpoint ===
@app.get("/debug/memory-audit")
def memory_audit():
    import sys, psutil, os
    process = psutil.Process(os.getpid())
    mem = process.memory_info()
    
    # Все загруженные модули и их размеры
    big_modules = {}
    for name, mod in sorted(sys.modules.items()):
        if hasattr(mod, '__file__') and mod.__file__:
            try:
                size = os.path.getsize(mod.__file__)
                top = name.split('.')[0]
                big_modules[top] = big_modules.get(top, 0) + size
            except:
                pass
    
    top_modules = sorted(big_modules.items(), key=lambda x: -x[1])[:20]
    
    return {
        "ram_mb": round(mem.rss / 1024 / 1024, 1),
        "ram_percent": round(process.memory_percent(), 1),
        "system_total_mb": round(psutil.virtual_memory().total / 1024 / 1024, 1),
        "system_available_mb": round(psutil.virtual_memory().available / 1024 / 1024, 1),
        "loaded_modules_top20": {name: f"{size/1024/1024:.1f}MB" for name, size in top_modules},
        "torch_loaded": "torch" in sys.modules,
        "transformers_loaded": "transformers" in sys.modules,
        "fastembed_loaded": "fastembed" in sys.modules,
        "natasha_loaded": "natasha" in sys.modules,
        "google_ads_loaded": "google.ads" in sys.modules,
    }


# === Memory Unload Endpoint — ручное освобождение моделей ===
@app.post("/debug/unload-models")
def unload_models():
    """
    Ручная выгрузка ML-моделей.
    MiniLM и Natasha обычно уже выгружены при старте (см. patch в main.py).
    Этот endpoint позволяет ещё раз почистить если что-то подгрузилось.
    """
    import gc, psutil, os
    process = psutil.Process(os.getpid())
    mem_before = process.memory_info().rss / 1024 / 1024
    freed = []

    try:
        from filters import shared_model
        if getattr(shared_model, "_model", None) is not None:
            shared_model._model = None
            freed.append("MiniLM (fastembed)")
    except Exception as e:
        freed.append(f"MiniLM_skip: {e}")

    try:
        global parser
        if hasattr(parser, "emb") and parser.emb is not None:
            parser.emb = None
            freed.append("Natasha NewsEmbedding")
        if hasattr(parser, "ner_tagger") and parser.ner_tagger is not None:
            parser.ner_tagger = None
            freed.append("Natasha NER")
        if hasattr(parser, "morph_vocab") and parser.morph_vocab is not None:
            parser.morph_vocab = None
            freed.append("Natasha MorphVocab")
        if hasattr(parser, "segmenter") and parser.segmenter is not None:
            parser.segmenter = None
            freed.append("Natasha Segmenter")
        parser.natasha_ready = False
    except Exception as e:
        freed.append(f"Natasha_skip: {e}")

    gc.collect()
    gc.collect()

    mem_after = process.memory_info().rss / 1024 / 1024
    return {
        "status": "ok",
        "ram_before_mb": round(mem_before, 1),
        "ram_after_mb": round(mem_after, 1),
        "freed_mb": round(mem_before - mem_after, 1),
        "freed_components": freed,
    }


# --- Ворота доступа (ag_0.5): владелец / 4 суперпользователя без лимитов / тестеры с балансом. После всех include_router. ---
# Пока в окружении нет ACCESS_OWNER_KEY — ворота выключены, сервер работает как раньше. Модуль самодостаточен.
from utils.access_gate import install_access_gate
install_access_gate(app)

# --- Личный кабинет (cab_0.1): сохранённые прогоны, проекты-дерево, выписка, отзывы, заявки. После ворот. ---
from utils.cabinet import install_cabinet
install_cabinet(app)

# --- Оплата и удаление аккаунта (pay_0.1): пополнение картой через Paddle, возврат остатка, настоящее удаление. После кабинета. ---
# Пока в окружении нет PADDLE_CLIENT_TOKEN / PADDLE_WEBHOOK_SECRET / PADDLE_PRICES — оплата выключена, остальное как раньше.
from utils.payments import install_payments
install_payments(app)
