"""П3 (20.12, решение Andrew): записи districts.json, которые районами не являются, — не загружаются.

Запись районом не считается, если её название — число («99», «112», «5/5») или название бренда / магазина
из баз brands.json и retailers.json («днс», «redmond», «polaris»). Такие названия в ключах — модели, номера
и бренды, а фильтры резали ключи как «район чужого города» («ремонт пылесосов redmond» — район в Мексике).
Сам файл districts.json не меняется: записи просто не загружаются всеми загрузчиками районов
(filters/__init__.py, filters/geo_garbage_filter.py, filters/function_detectors.py, geo/districts.py).
Обычные слова («ботаника», «аэропорт», «буча») не трогаются: среди них настоящие районы.
Откат без выкладки: DISTRICT_JUNK_OFF=1.
"""
import json
import os
import re

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_NUM = re.compile(r"^[\d\s\-./_()№#]+$")
_NAMES = None


def _brand_names() -> set:
    global _NAMES
    if _NAMES is not None:
        return _NAMES
    names = set()
    try:
        with open(os.path.join(_ROOT, "brands.json"), encoding="utf-8") as f:
            names |= {str(x).strip().lower() for x in (json.load(f).get("brands") or []) if str(x).strip()}
    except Exception:  # noqa: BLE001
        pass
    try:
        with open(os.path.join(_ROOT, "retailers.json"), encoding="utf-8") as f:
            rt = json.load(f).get("retailers") or {}
        names |= {str(k).strip().lower() for k in rt if str(k).strip()}
    except Exception:  # noqa: BLE001
        pass
    _NAMES = names
    return names


def is_junk(name: str) -> bool:
    """Название записи districts.json — не район: число или бренд / магазин."""
    if os.environ.get("DISTRICT_JUNK_OFF", "").strip() == "1":
        return False
    n = (name or "").strip().lower()
    if not n:
        return False
    if _NUM.match(n):
        return True
    return n in _brand_names()
