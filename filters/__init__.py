"""
Filters module for FGS Parser1
Contains all filtering logic:
- batch_post_filter: Main geo-filter with multi-layer checks
- geo_garbage_filter: Advanced geo-filter (occupied territories, multiple cities, districts)
- pre_filter: Sanitary parsing cleanup (duplicates, echoes, repeats)
- infix_filter: Infix results filtering
- relevance_filter: Relevance keyword filtering
- l0_filter: Layer 0 structural classifier (26 detectors)
- l2_filter: Layer 2 semantic classifier (Dual Cosine embeddings)
- l2_5_filter: Layer 2.5 Gemini Flash-Lite valid-cleaner (semantic mismatches in VALID)
- l1_5_filter: Layer 1.5 Domain Anchor Filter (off-topic GREY → TRASH)
- l3_filter: Layer 3 DeepSeek LLM classifier (remaining GREY)
- keyword_grouping: Final VALID grouping by detector signals (geo/commerce/info/...)
"""
import json
import os
import logging

from .batch_post_filter import BatchPostFilter
from .geo_garbage_filter import filter_geo_garbage, OCCUPIED_TERRITORIES
from .geo_exist_filter import apply_geo_exist_filter, GeoExistConfig
from .pre_filter import pre_filter, apply_pre_filter
from .infix_filter import filter_infix_results
from .relevance_filter import filter_relevant_keywords
from .l0_filter import apply_l0_filter
from .l2_filter import L2Classifier, apply_l2_filter
from .l1_5_filter import apply_l1_5_filter, extract_object_anchor
from .l1_5_filter_v2 import apply_l1_5_filter_v2
from .l2_5_filter import apply_l2_5_filter, L2_5Config
from .l3_filter import apply_l3_filter, L3Config
from .keyword_grouping import group_valid_keywords, get_group_label

logger = logging.getLogger(__name__)

# ═══════════════════════════════════════════════════════════════
# Загрузка districts.json → {name: country_code}
# Формат файла: {"салтовка": {"city": "харків", "country": "ua"}}
# Формат для BPF: {"салтовка": "ua"}
# ═══════════════════════════════════════════════════════════════

_districts_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), 'districts.json')

if os.path.exists(_districts_path):
    try:
        with open(_districts_path, 'r', encoding='utf-8') as f:
            _raw = json.load(f)
        # DISTRICTS_EXTENDED = {k: v['country'] for k, v in _raw.items()}   # до П3 20.12
        # П3 (20.12): записи-числа и бренды/магазины районами не считаются (geo/district_junk.py)
        try:
            from geo.district_junk import is_junk as _dj_is_junk
        except Exception:  # noqa: BLE001
            def _dj_is_junk(_n):
                return False
        DISTRICTS_EXTENDED = {k: v['country'] for k, v in _raw.items() if not _dj_is_junk(k)}
        logger.info(f"[FILTERS] districts.json loaded: {len(DISTRICTS_EXTENDED):,} districts")
    except Exception as e:
        logger.error(f"[FILTERS] Error loading districts.json: {e}")
        DISTRICTS_EXTENDED = {}
else:
    logger.warning(f"[FILTERS] districts.json not found at {_districts_path}")
    DISTRICTS_EXTENDED = {}

__all__ = [
    'BatchPostFilter',
    'DISTRICTS_EXTENDED',
    'filter_geo_garbage',
    'apply_geo_exist_filter',
    'GeoExistConfig',
    'OCCUPIED_TERRITORIES',
    'pre_filter',
    'apply_pre_filter',
    'filter_infix_results',
    'filter_relevant_keywords',
    'apply_l0_filter',
    'L2Classifier',
    'apply_l2_filter',
    'apply_l2_5_filter',
    'L2_5Config',
    'apply_l3_filter',
    'L3Config',
    'apply_l1_5_filter',
    'apply_l1_5_filter_v2',
    'extract_object_anchor',
    'group_valid_keywords',
    'get_group_label',
]
