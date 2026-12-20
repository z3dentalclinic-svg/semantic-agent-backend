"""
l0_filter.py — Серверная обёртка L0 классификатора.

Встраивается в пайплайн ПОСЛЕ всех существующих фильтров:
    pre_filter → geo_garbage → batch_post → deduplicate → L0

Принимает result dict с keywords → классифицирует каждый ключ →
разделяет на VALID / TRASH / GREY.

Результат:
    result["keywords"]       → VALID ключи (высокая уверенность)
    result["keywords_grey"]  → GREY ключи (для будущего perplexity)
    result["anchors"]       += TRASH ключи с пометкой [L0]
    result["_l0_trace"]      → детальный трейсинг каждого ключа
    result["_filter_timings"]["l0"] → тайминги L0 (extract_tail / classify / total)

ОПТИМИЗАЦИИ:
1. Персистентный кэш TailFunctionClassifier — не пересоздаётся на каждый батч.
   Кэш по ключу (seed, target_country). geo_db/brand_db загружаются один раз.
2. build_seed_ctx() вызывается один раз до цикла — seed одинаков для всего батча.
3. _filter_timings добавляется к result — для профилирования горячих точек.
"""

import logging
import re
import time
from typing import Dict, List, Set, Any, Optional

from .tail_extractor import (
    extract_tail, build_seed_ctx, _all_top_lemmas,
    _reset_extract_timings, _get_extract_timings,
    _is_cross_script,
)
from .tail_function_classifier import TailFunctionClassifier

logger = logging.getLogger(__name__)


# ============================================================
# Персистентный кэш классификатора.
# TailFunctionClassifier создаётся ОДИН РАЗ на (seed, target_country)
# и переиспользуется во всех последующих запросах с тем же seed.
#
# ВАЖНО: кэш хранит ссылку на geo_db / brand_db.
# Если эти базы пересоздаются при каждом запросе (новый dict) —
# кэш теряет смысл. Убедитесь что bases загружаются при старте сервера
# и передаются одним и тем же объектом.
# ============================================================
_CLASSIFIER_CACHE: Dict[tuple, TailFunctionClassifier] = {}


# ============================================================
# Буквы эксклюзивно украинского алфавита.
# Конечный набор из 4 символов (+ верхний регистр). Не ниша, не хардкод слов —
# базовое свойство алфавита. Используется для быстрой детекции UA-запросов
# в RU-пайплайне: если в kw есть хоть одна такая буква — это не RU, TRASH.
# ============================================================
_UA_EXCLUSIVE_LETTERS = frozenset('іїєґІЇЄҐ')


# ============================================================
# Украинские слова БЕЗ эксклюзивных UA-букв.
# Эти леммы не существуют в русском (купити, замовити, заказати) или
# существуют но НИКОГДА не встречаются в хвосте русского поискового
# запроса как осмысленная единица (пошта, ринок, ціни, вартість).
#
# Используются в fallback-проверке когда `tail is None`:
# если extractor не нашёл seed, и в kw присутствует хотя бы одно из
# этих слов — это UA-запрос для отдельного пайплайна → TRASH.
#
# НЕ используется на tail после успешного извлечения: там классификатор
# сам разбирает ключи типа "купити аккумулятор на скутер 12 в" (VALID
# через product_spec).
# ============================================================
_UA_AMBIGUOUS_WORDS = frozenset({
    'купити', 'замовити', 'заказати',
    'огляд', 'розстрочку', 'ринок',
    'ціни', 'вартість', 'пошта',
})


# Regex: числовые токены (целые числа как отдельные слова).
# Используется для обнаружения "wrong model" сценария:
# seed="купить айфон 16", kw="купить айфон 14 киев" → seed extractor
# вернул None (число 16 не найдено в kw, только 14) → TRASH.
#
# Boundary \b гарантирует что 16 НЕ матчится в 16gb, 2016, 160.
_NUMBER_TOKEN_RE = re.compile(r'\b\d+\b')


# ============================================================
# SANITY CHECK: отсев ложных L0 VALID на LATN-сидах.
#
# Проблема: tail_extractor на сидах с латинскими токенами (samsung galaxy s21,
# macbook pro, xiaomi redmi) возвращает пустой tail для ключей, в которых
# часть токенов сида отсутствует. Causes (существующие в Шагах 2/3/4):
#   - partial_match разрешает пропуск LATN-токенов seed (POS=None, не CONTENT)
#   - cross-script мост ошибочно связывает ремонт↔review, ремонт↔hotline
# Исправить эти баги системно требует большой правки в tail_extractor; это
# отдельная задача с риском регрессий на других LATN-паттернах.
#
# Текущий подход: принимаем как есть выход tail_extractor, но добавляем
# финальную проверку L0 VALID. Если kw не содержит обязательных content-слов
# seed (точное совпадение, лемма, или кросс-скрипт через brand_db / translit),
# переводим VALID → GREY с reason "sanity_mismatch". L2 затем через PMI/KNN
# может реабилитировать семантические синонимы (замена экрана, не работает,
# чистка) как близкие к reference words сида.
#
# Правило (подтверждено пользователем):
#   - len(seed) <= 2: все content-слова обязательны (строго)
#   - len(seed) >= 3: допустим 1 пропуск content-слова (soft, N-1 из N)
#   - LATN-модели (LATN-токены seed ОТСУТСТВУЮЩИЕ в brand_db) — ВСЕГДА строго.
#     Модель — уникальный идентификатор продукта: пропуск = другая модель.
#
# Cross-script поддержка (чтобы 'ремонт самсунг с21' при seed 'samsung galaxy
# s21 ремонт' оставался VALID):
#   - LATN-бренды seed считаются присутствующими, если в kw есть ЛЮБОЕ
#     cyr-слово из brand_db (т.е. "kw упоминает какой-то известный бренд").
#   - LATN-модели seed сравниваются с транслитерированным ключом (с21→s21).
#
# Безопасность для cyr-only сидов (цветы, зубы, кондиционер, скутер):
#   - latn_model пустой → model-check не срабатывает
#   - len >= 3 → soft rule допускает 1 пропуск
#   - Результат: 0 регрессий на 4 контрольных cyr-only датасетах.
# ============================================================

# Алгоритмическая транслитерация cyr→lat. Используется для проверки LATN-моделей
# сида в kw: слова вида "с21"/"м21"/"с24" в kw автоматически матчатся на
# "s21"/"m21"/"s24" в seed. Таблица не покрывает все фонетические варианты
# (х→h/kh, ц→ts/c) — это не нужно для моделей, которые обычно состоят из
# 1-2 букв + цифр.
_TRANSLIT_CYR_TO_LAT = str.maketrans({
    'а': 'a', 'б': 'b', 'в': 'v', 'г': 'g', 'д': 'd', 'е': 'e', 'ё': 'e',
    'ж': 'z', 'з': 'z', 'и': 'i', 'й': 'y', 'к': 'k', 'л': 'l', 'м': 'm',
    'н': 'n', 'о': 'o', 'п': 'p', 'р': 'r', 'с': 's', 'т': 't', 'у': 'u',
    'ф': 'f', 'х': 'h', 'ц': 'c', 'ч': 'c', 'ш': 's', 'щ': 's',
    'ъ': '',  'ы': 'y', 'ь': '',  'э': 'e', 'ю': 'u', 'я': 'a',
})


def _translit_cyr_to_lat(w: str) -> str:
    """Транслитерация кириллического слова в латиницу."""
    return w.translate(_TRANSLIT_CYR_TO_LAT)


def _model_match(kw_tok: str, seed_model: str) -> bool:
    """
    Совпадает ли токен ключа с моделью сида (для Условия C, класс A).
    Не точное равенство, а:
      1. транслитерация кир→лат с обеих сторон ('с21' → 's21'),
      2. точное совпадение ИЛИ префикс с ГРАНИЦЕЙ модели:
         seed 's21' ⊂ 's21+','s21s','s21fe','s21ultra' (варианты линейки S21),
         но НЕ 's210'/'s2199' (после модели идёт цифра → другой номер).
    Примеры: s21 ↔ s21/с21/s21+/s21fe/s21s = True; s21 ↔ s7/a52/s210 = False.
    """
    a = _translit_cyr_to_lat(kw_tok)
    b = _translit_cyr_to_lat(seed_model)
    if a == b:
        return True
    if a.startswith(b):
        rest = a[len(b):]
        # граница модели: следующий символ не цифра (иначе s210 ≠ s21)
        return bool(rest) and not rest[0].isdigit()
    return False


def _parse_seed_for_sanity(seed_ctx: dict, brand_db: Set[str]) -> Optional[dict]:
    """
    Разбирает seed на 3 категории content-токенов:
      - cyr_content: леммы cyr-слов с POS in {NOUN,VERB,ADJF,ADJS,INFN,PRTF,PRTS}
      - latn_brand:  LATN-токены seed, ПРИСУТСТВУЮЩИЕ в brand_db (бренды)
      - latn_model:  LATN-токены seed, ОТСУТСТВУЮЩИЕ в brand_db (модели/коды)

    Возвращает None если у seed нет ни одного content-токена (пустой/мусорный seed).

    Fix 3 (multi-lemma sanity, апрель 2026): для cyr-content используем ПОЛНЫЕ
    множества лемм из seed_ctx['lemmas_all'] (score ≥ 0.9×top_score), не только
    одну top-1 normal_form. Это решает лемма-ловушку pymorphy3 в sanity-check
    аналогично как Fix 1 в tail_extractor:
      - seed 'цветов' → normal_form[0]='цвет' (score 0.5), alt='цветок' (score 0.5)
      - kw 'цветы' → normal_form[0]='цветок' (score 0.65)
      - top-1 сравнение: 'цвет' vs {'цветок'} → НЕ пересекаются → false missing
      - multi-lemma: {'цвет','цветок'} vs {'цветок'} → пересекаются → OK

    Возвращаем структуру в двух формах:
      - 'cyr_content_sets': tuple[frozenset[str], ...] — per-seed-word множества
        лемм. Используется _sanity_check_valid для алгоритмического multi-lemma
        match через set intersection.
      - 'cyr_content': frozenset[str] — flat объединение всех лемм. Оставлено
        для backward-compat (если где-то снаружи читается).
    """
    words = seed_ctx['words']
    lemmas = seed_ctx['lemmas']
    lemmas_all = seed_ctx['lemmas_all']  # list[set[str]] — Fix 1
    pos = seed_ctx['pos']
    is_lat = seed_ctx['is_lat']
    is_number = seed_ctx['is_number']

    CONTENT_POS = {'NOUN', 'VERB', 'ADJF', 'ADJS', 'INFN', 'PRTF', 'PRTS'}

    cyr_content_sets: List[frozenset] = []  # per-seed-word множества лемм
    cyr_content_flat: Set[str] = set()       # flat для backward-compat
    latn_brand: Set[str] = set()
    latn_model: Set[str] = set()

    for i, w in enumerate(words):
        if is_number[i]:
            continue  # числа — отдельная логика (_seed_numbers), не трогаем
        p = pos[i]
        if p is None and is_lat[i]:
            # LATN-токен: разделяем на brand (в brand_db) или model (вне brand_db)
            if w in brand_db or lemmas[i] in brand_db:
                latn_brand.add(w)
            else:
                latn_model.add(w)
        elif p in CONTENT_POS:
            # cyr-контентное слово: храним ВСЕ леммы с score ≥ 0.9×top (из Fix 1)
            lem_set = frozenset(lemmas_all[i]) if lemmas_all[i] else frozenset({lemmas[i]})
            cyr_content_sets.append(lem_set)
            cyr_content_flat.update(lem_set)
        # PREP/CONJ/PRCL/INTJ и прочие функциональные — пропускаем

    # Длина seed в словах (как пишет пользователь), включая PREP/CONJ.
    # По ней определяется жёсткость правила: <=2 строго, >=3 soft (N-1).
    # Причина использовать words, а не content-токены: для сида "аккумулятор на
    # скутер" (3 слова, 2 content-токена) пользователь ожидает soft-поведение
    # (типа "аккумулятор для segway" остаётся VALID). А content_len=2 дал бы
    # строгое правило и ложную демотацию.
    seed_word_count = len(seed_ctx['words'])

    # Если нет ни одного content-токена — нечего проверять
    if len(cyr_content_sets) + len(latn_brand) + len(latn_model) == 0:
        return None

    return {
        'cyr_content_sets': tuple(cyr_content_sets),   # Fix 3: multi-lemma
        'cyr_content': frozenset(cyr_content_flat),     # backward-compat
        'latn_brand': frozenset(latn_brand),
        'latn_model': frozenset(latn_model),
        'seed_word_count': seed_word_count,
    }


def _sanity_check_valid(
    kw: str,
    sanity_ctx: dict,
    brand_db: Set[str],
    morph,
) -> Optional[str]:
    """
    Проверяет L0 VALID ключ на соответствие требованиям seed.

    Возвращает None если всё ок (ключ остаётся VALID).
    Возвращает строку-причину если ключ нужно демотировать в GREY.

    Причины:
      - "missing_model:<token>"   — LATN-модель seed отсутствует в kw
      - "missing_brand"           — ни один LATN-бренд seed не найден (ни прямо,
                                     ни через cyr-brand из brand_db)
      - "missing_intent:<lemma>"  — обязательное cyr-content слово отсутствует
                                     (intent-anchor в LATN-сиде)
      - "missing_content:<N>"     — пропущено больше допустимого cyr-content
                                     слов в cyr-only сиде

    Правила:
      1. LATN-модели (latn_model) — всегда все обязательны. Модель — уникальный
         идентификатор продукта, пропуск = другая модель. С translit fallback:
         "с21" в kw → засчитывается как "s21" из seed.
      2. LATN-бренды (latn_brand) — достаточно одного присутствующего (прямо
         в kw, или через любой cyr-brand из brand_db, напр. 'самсунг', 'макбук').
      3. CYR-content-слова:
         - Если в seed есть LATN-токены (бренды/модели) → сид товарный, cyr-слова
           являются intent-anchor (ремонт/купить/чехол). Все обязательны.
         - Если LATN в seed нет → сид чисто услуговый, cyr-слова квалификаторы.
           При seed_word_count <= 2 все обязательны, при >= 3 допустим 1 пропуск.
           Это сохраняет fallback поведение для сидов типа "установка
           кондиционера цена" (пропуск 'цена' → 'установка кондиционера olx' ok).

    Обоснование разделения:
      - "samsung galaxy s21 hotline" (LATN-сид без 'ремонт'): intent-mismatch,
        пользователь ищет магазин hotline, не ремонт.
      - "samsung galaxy s21 разборка", "... teardown": другой intent (teardown
        != ремонт), demote.
      - "установка кондиционера olx": cyr-сид, 'цена' опциональный квалификатор,
        OLX это ретейлер → commerce intent совместим с установкой. Keep.
      - "ремонт samsung s21" (без galaxy): все LATN-бренды seed покрыты через
        'samsung' в kw (N-1 достаточно для brand pool). Keep.
    """
    cyr_content = sanity_ctx['cyr_content']
    cyr_content_sets = sanity_ctx.get('cyr_content_sets', ())  # Fix 3: multi-lemma
    latn_brand = sanity_ctx['latn_brand']
    latn_model = sanity_ctx['latn_model']
    seed_word_count = sanity_ctx['seed_word_count']

    # Если в сиде нет ни content-слов — нечего проверять
    if not cyr_content and not latn_brand and not latn_model:
        return None

    is_latn_seed = bool(latn_brand or latn_model)

    # Собираем множества kw: точные слова + top-1 леммы + multi-lemma (Fix 3)
    # kw_lemmas_all[i] — ВСЕ леммы i-го слова kw со score ≥ 0.9×top_score.
    # Используется для пересечения с seed cyr_content_sets (аналог Fix 1).
    kw_words = kw.lower().split()
    kw_words_set = set(kw_words)
    kw_lemmas_set: Set[str] = set()
    kw_lemmas_all: List[frozenset] = []  # Fix 3: per-kw-word multi-lemma
    kw_has_cyr_brand = False
    for w in kw_words:
        parsed = morph.parse(w)
        top_lemma = parsed[0].normal_form if parsed else w
        kw_lemmas_set.add(top_lemma)
        # Multi-lemma через _all_top_lemmas (Fix 3 — тот же порог 0.9×top что Fix 1)
        kw_lemmas_all.append(frozenset(_all_top_lemmas(w)))
        if not kw_has_cyr_brand and any('\u0400' <= c <= '\u04ff' for c in w):
            if w in brand_db or top_lemma in brand_db:
                kw_has_cyr_brand = True
    kw_all = kw_words_set | kw_lemmas_set
    # Flat множество ВСЕХ лемм kw — для задач где direction проверки lemma-in-kw
    # (latn_model/brand уже через kw_all работают, здесь нужно для Fix 3 sanity)
    kw_lemmas_all_flat: Set[str] = set()
    for ls in kw_lemmas_all:
        kw_lemmas_all_flat |= ls
    kw_all_multi = kw_all | kw_lemmas_all_flat  # top-1 ∪ all-top

    # ── Шаг 1: latn_model обязательны строго (с translit) ────────────────
    kw_translit_cache = None
    for m in latn_model:
        if m in kw_all:
            continue
        if kw_translit_cache is None:
            kw_translit_cache = set()
            for w in kw_words:
                if any('\u0400' <= c <= '\u04ff' for c in w):
                    kw_translit_cache.add(_translit_cyr_to_lat(w))
        if m in kw_translit_cache:
            continue
        return f"missing_model:{m}"

    # ── Шаг 2: latn_brand хотя бы один ────────────────────────────────────
    if latn_brand:
        if not (latn_brand & kw_all):
            if not kw_has_cyr_brand:
                return "missing_brand"

    # ── Шаг 3: cyr_content по правилу длины/типа сида (Fix 3 multi-lemma) ─
    # Seed content слово считается "присутствующим" в kw если:
    #   - exact word match (raw text), ИЛИ
    #   - пересечение multi-lemma множеств seed-слова и любого kw-слова
    #     (множества из _all_top_lemmas, порог 0.5×top — решает цвет/цветок).
    #
    # Проверка raw word перед lemma-intersection — защита от edge case когда
    # слово и лемма различаются, но kw содержит seed_word буквально.
    missing_cyr = []
    if cyr_content_sets:
        # Fix 3 path: multi-lemma
        for seed_lem_set in cyr_content_sets:
            found = False
            # raw match: любая лемма этого seed-слова буквально в kw_words_set?
            if seed_lem_set & kw_words_set:
                found = True
            else:
                # multi-lemma intersection: любое kw-слово имеет общую лемму?
                for kw_lem_set in kw_lemmas_all:
                    if seed_lem_set & kw_lem_set:
                        found = True
                        break
            if not found:
                # Для сообщения missing — берём top-1 лемму (первую из множества)
                missing_cyr.append(next(iter(seed_lem_set)))
    else:
        # Fallback: старая логика (top-1 flat cyr_content, если cyr_content_sets пуст)
        missing_cyr = [cl for cl in cyr_content if cl not in kw_all]

    if is_latn_seed:
        # Товарный сид: cyr-content = intent-anchor, все обязательны
        if missing_cyr:
            return f"missing_intent:{missing_cyr[0]}"
    else:
        # Услуговый cyr-only сид: квалификаторы, soft при len>=3
        allowed = 0 if seed_word_count <= 2 else 1
        if len(missing_cyr) > allowed:
            return f"missing_content:{','.join(missing_cyr[:3])}"

    return None


def _check_last_word_skip_eligible(seed_ctx: dict) -> bool:
    """
    Проверяет, допустим ли fallback-экстракт с укороченным seed (без последнего слова).

    Структурный критерий: разрешаем пропуск последнего слова seed'а ТОЛЬКО когда
    это слово — самостоятельная сущность-квалификатор (цена/москва/лондон), а не
    грамматически зависимый объект (нимесил, скутер, машин).

    Условия (ВСЕ обязательны):
      1. seed >= 3 слов — короткие seed (2 слова) не затрагиваются правкой.
      2. Последнее слово — NOUN в nomn или accs (самостоятельная сущность, не
         зависимый модификатор). Падежи gent/datv/instr/loct обычно означают
         зависимость от предыдущего слова → разрывать нельзя.
      3. Предпоследнее слово — NOUN. Если там ADJF ("стиральных машин") или
         INFN ("принимать нимесил") — последнее слово связано грамматически
         с предыдущим в единое NP или является прямым объектом глагола.
      4. Предпоследнее слово не PREP/CONJ. Если seed вида "аккумулятор на скутер"
         или "холодильник и плита", последнее слово зависит от предлога/союза
         и не может быть пропущено. (Покрыто условием 3 — PREP/CONJ не NOUN,
         но комментарий оставляем для ясности.)

    Примеры eligible=True:
      - "установка кондиционера цена"  → 'цена' = nomn NOUN, 'кондиционера' = NOUN
      - "доставка цветов москва"       → 'москва' = nomn NOUN, 'цветов' = NOUN
      - "услуги юриста лондон"          → 'лондон' = accs NOUN, 'юриста' = NOUN
      - "курсы английского языка киев" → 'киев' = nomn NOUN, 'языка' = NOUN

    Примеры eligible=False:
      - "аккумулятор на скутер"  → предпоследнее 'на' — PREP, не NOUN
      - "как принимать нимесил"  → предпоследнее 'принимать' — INFN, не NOUN
      - "купить айфон 16"         → последнее '16' — не NOUN (число)
      - "ремонт стиральных машин" → предпоследнее 'стиральных' — ADJF, не NOUN
      - "пластика лица львов"     → последнее 'львов' в gent, не nomn/accs
    """
    words = seed_ctx['words']
    if len(words) < 3:
        return False

    pos = seed_ctx['pos']

    # Последнее и предпоследнее — NOUN
    if pos[-1] != 'NOUN' or pos[-2] != 'NOUN':
        return False

    # Падеж последнего слова: nomn (независимая сущность) или accs (часто
    # совпадает с nomn для неодуш. м.р., pymorphy выбирает один из вариантов
    # непредсказуемо для городов: "москва"→nomn, "лондон"→accs).
    # Gent/datv/instr/loct означают грамматическую зависимость — разрывать нельзя.
    from .shared_morph import morph as _m
    last_case = _m.parse(words[-1])[0].tag.case
    if last_case not in ('nomn', 'accs'):
        return False

    return True


def _get_classifier(
    seed: str,
    target_country: str,
    geo_db: Dict,
    brand_db: Set,
    retailer_db: Set,
) -> TailFunctionClassifier:
    """
    Возвращает персистентный классификатор для данного (seed, target_country).
    Создаёт новый только при первом вызове или при смене seed/country.
    """
    key = (seed.lower().strip(), target_country.lower())
    if key not in _CLASSIFIER_CACHE:
        logger.info(
            "[L0] Creating new classifier for seed='%s' country='%s' "
            "(geo_db=%d brand_db=%d retailer_db=%d)",
            seed, target_country,
            len(geo_db) if geo_db else 0,
            len(brand_db) if brand_db else 0,
            len(retailer_db) if retailer_db else 0,
        )
        _CLASSIFIER_CACHE[key] = TailFunctionClassifier(
            geo_db=geo_db,
            brand_db=brand_db,
            seed=seed,
            target_country=target_country,
            retailer_db=retailer_db,
        )
    return _CLASSIFIER_CACHE[key]


def apply_l0_filter(
    result: Dict[str, Any],
    seed: str,
    target_country: str = "ua",
    geo_db: Dict[str, Set[str]] = None,
    brand_db: Set[str] = None,
    retailer_db: Set[str] = None,
    own_geo_keywords: Set[str] = None,
    c5_intl_keywords: Set[str] = None,
    c5_own_keywords: Set[str] = None,   # С5 19.12: метка со своим местом рядом (None — как раньше: своё есть)
    c5_fixd_dir: bool = None,           # П9 19.12: пакет «куда» (ответ geo_garbage); None — считаем сами
) -> Dict[str, Any]:
    """
    Применяет L0 классификатор к списку ключевых слов.

    Args:
        result: dict с ключами "keywords", "anchors"
        seed: базовый запрос
        target_country: целевая страна
        geo_db: база городов Dict[str, Set[str]] (название → {коды_стран})
        brand_db: база брендов (set). Если None — пустой set
        retailer_db: база ритейлеров/маркетплейсов (set). Если None — пустой set.
                     Должен загружаться вызывающим кодом через databases.load_retailers_db().
        own_geo_keywords: set ключей (lowercase), для которых BPF определил наличие
                     города ЦЕЛЕВОЙ страны по расширенной базе (cities1000=661k форм).
                     L0-база (geo_db, cities15000=32k) не знает мелких UA-сёл
                     (таирово/хотов/тячев/...), поэтому detect_geo на них молчит, и
                     хвост уходит в category_mismatch → chargram=0 → ложный GREY.
                     Метка передаётся в classify(): если своя база город не нашла,
                     но ключ в own_geo_keywords — geo-сигнал считается подтверждённым.
                     Если None — обычное поведение (только своя база).

    Returns:
        result с обновлёнными keywords, keywords_grey, anchors, _l0_trace, _filter_timings
    """
    t_l0_start = time.perf_counter()
    # Детальные тайминги этапов L0 для диагностики узких мест
    _t_stage = {}

    if own_geo_keywords is None:
        own_geo_keywords = set()
    # С5 шаг 4: ключи, которые батч-фильтр пропустил с чужим местом по правилу С5 (направление или своё место
    # рядом с чужим). L0 их не режет как чужое гео и не даёт им VALID — решает L3.
    if c5_intl_keywords is None:
        c5_intl_keywords = set()

    keywords = result.get("keywords", [])
    if not keywords:
        result.setdefault("keywords_grey", [])
        result.setdefault("_l0_trace", [])
        _add_timings(result, 0.0, 0.0, 0.0)
        return result

    if geo_db is None:
        geo_db = {}
    if brand_db is None:
        brand_db = set()
    if retailer_db is None:
        retailer_db = set()

    # ── Pre-compute seed_ctx ОДИН РАЗ для всего батча ──────────────────────
    # Seed одинаков для всех ключей → лематизация seed не повторяется N раз.
    _t = time.perf_counter()
    seed_lower = seed.lower().strip()
    seed_ctx = build_seed_ctx(seed_lower)
    # Pre-compute: цельные числовые токены в seed (как frozenset для O(1) lookup).
    # Используется в NO_SEED-ветке ниже для классификации "wrong model"
    # сценария: seed="купить айфон 16", kw="купить айфон 14 киев" → 14 не
    # совпадает ни с одним числом seed → TRASH.
    _seed_numbers = frozenset(_NUMBER_TOKEN_RE.findall(seed_lower))

    # Pre-compute: fallback-экстракт с укороченным seed (без последнего слова).
    # Мотивация: когда пользователь вводит seed из 3+ слов, последнее слово
    # которого — самостоятельный квалификатор ('цена', 'москва', 'отзывы'),
    # то большинство реальных autocomplete-запросов его НЕ содержат (редкое
    # слово-триггер). Пример: seed="установка кондиционера цена" — 383 из 393
    # ключей без "цена" в них, но все про установку кондиционера. Без fallback
    # все они теряются в GREY 'seed не найден'.
    #
    # Eligibility строго морфологическая (см. _check_last_word_skip_eligible).
    # Cross-niche защита: для сидов из 2 слов, сидов с PREP между словами,
    # сидов с ADJF/INFN перед последним словом — правило НЕ срабатывает.
    _skip_last_eligible = _check_last_word_skip_eligible(seed_ctx)
    # П8 (20.12, решение Andrew): слова сида, которые — города («алматы» в «доставка цветов алматы»). Ключ
    # с этим городом в разговорном написании («цветы в алмате с доставкой») L0 искал без города и отдавал в GREY,
    # а там его резал L1.5. Откат: P8_OFF=1.
    _p8_city_words = []
    try:
        from ._geo_context import p8_on as _p8_on, p8_variant_of as _p8_variant_of
        from .function_detectors import _CITY_NORMALIZE as _p8_cn
        from .shared_morph import morph as _p8_m
        if _p8_on() and _p8_cn:
            for _sw in seed.lower().split():
                if ' ' in _sw or '-' in _sw or len(_sw) < 5:
                    continue
                if _sw in _p8_cn or _p8_m.parse(_sw)[0].normal_form in _p8_cn:
                    _p8_city_words.append(_sw)
    except Exception:  # noqa: BLE001
        _p8_city_words = []

    def _p8_sub(_kw: str) -> str:
        """П8: ключ, где город сида в другом написании заменён словом сида («в алмате» → «в алматы»)."""
        if not _p8_city_words or not _kw:
            return _kw
        _ws = _kw.lower().split()
        _sub = [(_p8_variant_of(_w, _p8_city_words, _p8_m, geo_db or {}) or _w) for _w in _ws]
        return " ".join(_sub) if _sub != _ws else _kw

    # Баг 6 (20.12, Andrew «правим баги»): разговорное написание не только города сида (П8), но и любого своего
    # города после предлога: «такси аэропорт астана в алмату» — Алматы второй город, а «алмату» L0 не знал и резал
    # как ошибку грамматики («в» + дательный падеж имени Алмат). Слово после предлога, которого нет ни в словаре,
    # ни в базе мест, отличается одной буквой от названия своего города (те же первые три буквы; город от 15 тыс.,
    # свой по правилам базы L0, районы не в счёт) → в хвосте заменяется этим названием, дальше хвост решается как
    # «в алматы» (второй свой город — L3). Откат: P8_OWN_OFF=1.
    _p6_own: Dict[str, list] = {}
    _p6_city_ok: Dict[str, bool] = {}
    _p6_tc = str(target_country or "").lower()
    try:
        import os as _p6_os
        from ._geo_context import p8_on as _p6_on, p8_variant_of as _p6_variant_of
        from .shared_morph import morph as _p6_m
        if (_p6_on() and _p6_os.environ.get("P8_OWN_OFF", "").strip() != "1" and geo_db and _p6_tc):
            for _n, _ccs in geo_db.items():
                if (_ccs and _p6_tc.upper() in _ccs and len(_n) >= 5 and ' ' not in _n and '-' not in _n
                        and re.fullmatch(r'[а-яё]+', _n)):
                    _p6_own.setdefault(_n[:3], []).append(_n)
    except Exception:  # noqa: BLE001
        _p6_own = {}
    _P6_PREPS = frozenset({"в", "во", "на", "до", "из", "с", "со", "от", "через", "по", "к", "ко", "под", "за", "у"})

    def _p6_own_city(_name: str) -> bool:
        """Баг 6: название — свой город от 15 тыс. по тем же правилам, что база городов L0 (без районов)."""
        _r = _p6_city_ok.get(_name)
        if _r is None:
            _r = False
            try:
                from geo import geobase as _p6_gb
                from .batch_post_filter import _RU_LANG_AREA as _p6_zone
                if _p6_gb.enabled():
                    _w, _m, _b = _p6_gb.city_index(1000)
                    _r = _b.get(_name, 0) >= 15000 and _p6_tc in _p6_gb.own_countries(_name, _w, _m, _p6_zone)
            except Exception:  # noqa: BLE001
                _r = False
            _p6_city_ok[_name] = _r
        return _r

    def _p6_tail_sub(_tail: str) -> str:
        """Баг 6: свой город в разговорном написании после предлога заменяется названием города («в алмату» →
        «в алматы»). Остальные слова хвоста не трогаются."""
        if not _p6_own or not _tail:
            return _tail
        _ws = _tail.split()
        _out = list(_ws)
        for _i in range(1, len(_ws)):
            if _ws[_i - 1].lower() not in _P6_PREPS:
                continue
            _w = _ws[_i].lower()
            _cands = [_c for _c in _p6_own.get(_w[:3], ()) if _p6_own_city(_c)]
            if not _cands:
                continue
            _v = _p6_variant_of(_w, _cands, _p6_m, geo_db or {})
            if _v:
                _out[_i] = _v
        return " ".join(_out) if _out != _ws else _tail

    if _skip_last_eligible:
        _short_seed = ' '.join(seed_ctx['words'][:-1])
        _short_seed_ctx = build_seed_ctx(_short_seed)
        # Lemma-guard: для валидации fallback требуем, чтобы ВСЕ леммы
        # укороченного seed присутствовали в kw как леммы (прямое совпадение,
        # без cross-script моста). Это отсекает случаи когда cross-script
        # из _extract_fuzzy_ordered ложно матчит контентное русское слово seed
        # на случайный latin-токен в kw (напр. 'установка vs', 'кондиционер vs
        # инструкция' — 'vs' ошибочно принимается за транслитерацию одного из
        # слов seed). Cross-script мост оставляем для полного seed (там он
        # важен для "купить iphone" при seed "купить айфон"), но в fallback —
        # консервативнее.
        _short_seed_lemmas_set = frozenset(_short_seed_ctx['lemmas'])
    else:
        _short_seed = None
        _short_seed_ctx = None
        _short_seed_lemmas_set = frozenset()

    # ── Pre-compute sanity-check контекст ──────────────────────────────────
    # Разбираем seed один раз: cyr_content / latn_brand / latn_model.
    # Использует тот же brand_db, который уже загружен для detect_brand.
    # Если brand_db пустой — latn_brand также пустой, весь LATN идёт в
    # latn_model (строгая проверка). Это безопасная деградация.
    _sanity_ctx = _parse_seed_for_sanity(seed_ctx, brand_db) if brand_db else None

    # ── Pre-compute: двухклассовая логика бренд/модель (Условие C) ─────────
    # При tail=None (сид не найден) проверяем соответствие бренду/модели сида.
    # ДВА КЛАССА сидов (структурный признак, без хардкода):
    #   Класс A — сид содержит МОДЕЛЬ-идентификатор: чистое число ('16') или
    #     alnum-токен ('s21','a52','p2015d'). Модель строга: в kw должна быть
    #     ТА ЖЕ модель + бренд. Другая/нет → wrong model → TRASH.
    #     ('iphone 16' vs 'iphone 15' → TRASH; 'samsung s21' vs 'a52' → TRASH)
    #   Класс B — сид содержит только БРЕНД/ЛИНЕЙКУ без модели ('hp laserjet',
    #     'iphone', 'asus'). Номер любой: в kw нужен ХОТЯ БЫ ОДИН бренд/линейка
    #     сида. Нет → TRASH. ('laserjet p2015d' ✓, 'драйвер 1018' ✗).
    #   CYR — нет latin-токенов ('доставка цветов') → Условие C no-op.
    # Бренд/линейка = чисто-буквенные latin-токены сида (hp, laserjet, samsung,
    # galaxy, iphone). Модель = число или alnum. Сравнение с kw — через
    # кросс-скрипт (самсунг↔samsung, айфон↔iphone). НЕ зависит от brand_db
    # (спасает от неполноты базы: 'gtx 1060' без бренда сида → TRASH).
    _ALNUM_MODEL_RE = re.compile(r'(?=[a-z0-9]*[a-z])(?=[a-z0-9]*[0-9])[a-z0-9]+$')
    _seed_brand_line: Set[str] = set()   # чисто-буквенные latin: hp, laserjet
    _seed_model_toks: Set[str] = set()   # модели: 16, s21, a52, p2015d
    for _w in seed_ctx['words']:
        if re.fullmatch(r'[a-z]+', _w):
            _seed_brand_line.add(_w)
        elif re.fullmatch(r'\d+', _w) or _ALNUM_MODEL_RE.fullmatch(_w):
            _seed_model_toks.add(_w)
    # Класс сида
    if _seed_model_toks:
        _seed_class = 'A'      # модель строга
    elif _seed_brand_line:
        _seed_class = 'B'      # бренд/линейка, номер любой
    else:
        _seed_class = 'CYR'    # no-op (услуги/гео/cyr-товары)
    _t_stage['seed_ctx'] = time.perf_counter() - _t

    # ── Персистентный классификатор ─────────────────────────────────────────
    _t = time.perf_counter()
    clf = _get_classifier(seed, target_country, geo_db, brand_db, retailer_db)
    # П18 (18.12): термины ниши этого пакета («сплит» в «сплит система») — не чужой город (Сплит, HR)
    try:
        from ._geo_context import compound_terms as _p18_ct
        from .shared_morph import morph as _p18_m
        clf._p18_compound = _p18_ct([k if isinstance(k, str) else (k.get("query") or "") for k in keywords],
                                    _p18_m, seed)
    except Exception:  # noqa: BLE001
        clf._p18_compound = set()
    # Б (20.12): в скольких ключах пакета встречается слово (без слов сида) — для «ошибки грамматики»
    clf._bg_freq = None
    try:
        import os as _bg_os
        if _bg_os.environ.get("BG_FREQ_OFF", "").strip() != "1":
            import re as _bg_re
            from .shared_morph import morph as _bg_m
            _bg_seed = set()
            for _w in _bg_re.findall(r'[а-яёa-z0-9-]+', (seed or "").lower()):
                _bg_seed.add(_w)
                try:
                    _bg_seed.add(_bg_m.parse(_w)[0].normal_form)
                except Exception:  # noqa: BLE001
                    pass
            _bg_cnt = {}
            for _k in keywords:
                _bg_txt = _k if isinstance(_k, str) else (_k.get("query") or _k.get("keyword") or "")
                for _w in set(_bg_re.findall(r'[а-яёa-z0-9-]+', str(_bg_txt).lower())):
                    if _w not in _bg_seed:
                        _bg_cnt[_w] = _bg_cnt.get(_w, 0) + 1
            clf._bg_freq = _bg_cnt
    except Exception:  # noqa: BLE001
        clf._bg_freq = None
    # П9 (19.12): пакет «куда» — несклоняемое «в баку» направление
    try:
        from ._geo_context import batch_fixd_dir as _p9_bfd
        from .shared_morph import morph as _p9_m
        clf._c5_fixd_dir = (bool(c5_fixd_dir) if c5_fixd_dir is not None else
                            _p9_bfd([k if isinstance(k, str) else (k.get("query") or "") for k in keywords], _p9_m))
    except Exception:  # noqa: BLE001
        clf._c5_fixd_dir = False
    _t_stage['get_classifier'] = time.perf_counter() - _t

    # ── Глобальный словарь morph-парсов для всего батча ────────────────────
    from .shared_morph import morph as _morph

    t_extract_total = 0.0
    t_classify_total = 0.0

    # Первый проход: собрать все хвосты и уникальные слова
    _reset_extract_timings()  # сбрасываем счётчики extract_tail перед батчем
    _t = time.perf_counter()
    _kw_tail_pairs = []
    _all_tail_words: set = set()
    _fallback_used_count = 0  # счётчик для логов
    _t_extract_primary = 0.0  # время основного extract_tail
    _t_extract_fallback = 0.0  # время fallback extract_tail (с укороченным seed)
    _t_extract_lemma_guard = 0.0  # время lemma-guard проверки
    _slow_kw_top: list = []  # топ-20 самых медленных kw для анализа
    for kw_item in keywords:
        kw = kw_item.strip() if isinstance(kw_item, str) else kw_item.get("query", "").strip()
        if not kw:
            continue
        _t0 = time.perf_counter()
        _t_primary_start = _t0
        tail = extract_tail(
            kw, seed, seed_ctx=seed_ctx,
            geo_db=geo_db, target_country=target_country,
        )
        # П8: сид не найден, но в ключе город сида в другом написании («в алмате») — ищем сид в ключе, где это
        # слово заменено словом сида; хвост — то, что останется от ключа
        if tail is None and _p8_city_words:
            _p8_kw = _p8_sub(kw)
            if _p8_kw != kw:
                tail = extract_tail(
                    _p8_kw, seed, seed_ctx=seed_ctx,
                    geo_db=geo_db, target_country=target_country,
                )
        _t_extract_primary += time.perf_counter() - _t_primary_start

        # Fallback: если основной extract не нашёл seed и критерий eligibility
        # выполнен, пробуем укороченный seed (без последнего слова). Это ловит
        # случаи когда пользователь не добавлял слово-квалификатор к основному
        # seed ("установка кондиционера в квартире" при seed="...цена"). Tail
        # при этом получается нормального вида — его обрабатывают существующие
        # детекторы (premod_adj, geo, info_intent, retailer, category_mismatch).
        #
        # Lemma-guard: принимаем fallback-tail ТОЛЬКО если ВСЕ леммы укороченного
        # seed реально присутствуют в kw как леммы (прямое lemma-совпадение,
        # без cross-script моста). Это отсекает ложные срабатывания Шага 2
        # _extract_fuzzy_ordered, где cross-script мост соединяет русское слово
        # seed с случайным latin-токеном в kw (vs, pro, new):
        #   kw="установка vs"            → cross-script: кондиционер↔vs → tail=''
        #   kw="кондиционер vs инструкция" → cross-script: установка↔vs → tail='инструкция'
        # На полном seed такие кейсы отсеиваются (там ещё 'цена' нужна), но
        # fallback с коротким seed их пропускает. Guard закрывает эту дыру.
        if tail is None and _skip_last_eligible:
            _t_fb_start = time.perf_counter()
            _tail_fb = extract_tail(
                kw, _short_seed, seed_ctx=_short_seed_ctx,
                geo_db=geo_db, target_country=target_country,
            )
            _t_extract_fallback += time.perf_counter() - _t_fb_start
            if _tail_fb is not None:
                # Lemma-guard: все леммы укороченного seed должны быть в kw.
                _t_lg_start = time.perf_counter()
                _kw_lemmas = {_morph.parse(w)[0].normal_form for w in kw.lower().split()}
                _t_extract_lemma_guard += time.perf_counter() - _t_lg_start
                if _short_seed_lemmas_set.issubset(_kw_lemmas):
                    tail = _tail_fb
                    _fallback_used_count += 1

        _kw_dt = time.perf_counter() - _t0
        t_extract_total += _kw_dt
        # топ медленных
        if len(_slow_kw_top) < 20:
            _slow_kw_top.append((_kw_dt, kw))
            _slow_kw_top.sort(reverse=True)
        elif _kw_dt > _slow_kw_top[-1][0]:
            _slow_kw_top[-1] = (_kw_dt, kw)
            _slow_kw_top.sort(reverse=True)
        # Баг 6: свой город в разговорном написании после предлога («в алмату» → «в алматы»)
        if tail and _p6_own:
            tail = _p6_tail_sub(tail)
        _kw_tail_pairs.append((kw_item, kw, tail))
        if tail:
            _all_tail_words.update(tail.lower().split())
    _t_stage['collect_tails_loop'] = time.perf_counter() - _t
    _t_stage['extract_primary'] = _t_extract_primary
    _t_stage['extract_fallback'] = _t_extract_fallback
    _t_stage['extract_lemma_guard'] = _t_extract_lemma_guard
    _t_stage['fallback_used'] = _fallback_used_count

    # Топ-10 самых медленных ключей для extract_tail
    _slow_str = " | ".join(f"{dt*1000:.1f}ms '{k[:40]}'" for dt, k in _slow_kw_top[:10])
    logger.info("[L0_SLOW_EXTRACT] %s", _slow_str)
    print(f"[L0_SLOW_EXTRACT] {_slow_str}", flush=True)

    # Per-stage extract_tail тайминги (Шаг 0/1/2/3/4)
    _ex_timings, _ex_counts = _get_extract_timings()
    _ex_str = " | ".join(f"{k}={v:.3f}s" for k, v in sorted(_ex_timings.items(), key=lambda x: -x[1]))
    _ex_cnt_str = " | ".join(f"{k}={v}" for k, v in _ex_counts.items())
    logger.info("[L0_EXTRACT_STAGES] %s", _ex_str)
    logger.info("[L0_EXTRACT_COUNTS] %s", _ex_cnt_str)
    print(f"[L0_EXTRACT_STAGES] {_ex_str}", flush=True)
    print(f"[L0_EXTRACT_COUNTS] {_ex_cnt_str}", flush=True)

    # Один проход morph.parse для всех уникальных слов
    _t = time.perf_counter()
    tail_parses = {w: _morph.parse(w) for w in _all_tail_words}
    _t_stage['morph_parse_batch'] = time.perf_counter() - _t

    # ── Pre-batch embeddings для category_mismatch ───────────────────────────
    # category_mismatch имеет каскад Stage 1 (chargram) → Stage 2 (MiniLM).
    # Индивидуальный inference на Stage 2 — главная причина тормозов L0.
    # Оптимизация: заранее вычисляем embeddings ОДНИМ батчем для tails,
    # которые попадут в Stage 2 (chargram в зоне 0.05-0.20). Stage 1 TRASH
    # и PASS не требуют embedding'а и в pre_batch не идут.
    #
    # Экономия: 7-8 секунд (индивидуальные вызовы MiniLM) → ~0.3 секунды
    # (один батч для всех проблемных tails).
    _t = time.perf_counter()
    _stage2_count = 0
    try:
        from .category_mismatch_detector import (
            get_category_detector, _chargram_similarity, CategoryConfig
        )
        _cm_detector = get_category_detector()
        _cm_cfg = _cm_detector.config
        # Собираем tails-кандидаты для Stage 2 (между порогами chargram)
        _seed_for_cm = seed_lower
        _stage2_tails = []
        _seen = set()
        for _, _, tail in _kw_tail_pairs:
            if not tail:
                continue
            t_clean = tail.lower().strip()
            if t_clean in _seen:
                continue
            _seen.add(t_clean)
            cg = _chargram_similarity(_seed_for_cm, t_clean, _cm_cfg.ngram_size)
            if _cm_cfg.chargram_low < cg < _cm_cfg.chargram_high:
                _stage2_tails.append(t_clean)
        _stage2_count = len(_stage2_tails)
        if _stage2_tails:
            _cm_detector.pre_batch(_stage2_tails)
    except ImportError:
        # category_mismatch_detector не доступен (stub в тестах) — пропускаем
        pass
    except Exception as e:
        logger.warning("[L0] pre_batch for category_mismatch failed: %s", e)
    _t_stage['pre_batch_cm'] = time.perf_counter() - _t
    _t_stage['_stage2_count'] = _stage2_count

    valid_keywords = []
    grey_keywords = []
    trash_keywords = []
    trace_records = []

    # Замер всего основного цикла (включая classify, UA check, NO_SEED, etc.)
    _t_loop_start = time.perf_counter()
    _slow_classify_top: list = []
    _classify_count = 0
    _ua_skip_count = 0
    _no_seed_count = 0
    _empty_tail_count = 0
    def _m1_reason(_k: str) -> str:
        import os as _m1_os
        if _m1_os.environ.get("L0_M1_OFF", "").strip() == "1":
            return "Не русский язык: UA-буквы (і/ї/є/ґ) — нужна UA-копия пайплайна"
        _hit = sorted(_UA_EXCLUSIVE_LETTERS.intersection(_k))
        _set = set(_k)
        if _set & {'ї', 'є', 'ґ'}:
            _lang = "украинский"
        elif 'ў' in _set:
            _lang = "белорусский"
        elif _set & set('әғқңөұүһ'):
            _lang = "казахский"
        else:
            _lang = "украинский, белорусский или казахский"
        return f"Не русский язык ({_lang}): буква «{_hit[0] if _hit else '?'}»"

    for kw_item, kw, tail in _kw_tail_pairs:

        # ── UA-язык → TRASH (ДО любой другой классификации) ───────────────
        # Пайплайн настроен под RU-морфологию (pymorphy3, RU детекторы).
        # UA-запросы через него не проходят корректно — нужна отдельная
        # UA-копия фильтров (отложенный проект).
        #
        # Алгоритмический критерий: буквы {і, ї, є, ґ} существуют в UA
        # и отсутствуют в RU. Одна такая буква в kw = украинский запрос.
        # Проверяется на всём kw (а не на tail), чтобы ловить случаи
        # где seed не найден из-за UA-морфологии.
        #
        # Не трогает:
        #   - чистую латиницу (all on 6, straumann) — свои детекторы
        #   - смешанный алфавит (рrice) — detect_mixed_alphabet
        if _UA_EXCLUSIVE_LETTERS.intersection(kw):
            _ua_skip_count += 1
            trash_keywords.append(kw_item)
            trace_records.append({
                "keyword": kw,
                "tail": tail,
                "label": "TRASH",
                "decided_by": "l0",
                # "reason": "Не русский язык: UA-буквы (і/ї/є/ґ) — нужна UA-копия пайплайна",   # до М1 (20.12)
                # М1 (20.12, Andrew «надо исправить все баги»): причина называет букву и вероятный язык — «і» есть
                # в украинском, белорусском и казахском; решение то же. Откат текста: L0_M1_OFF=1.
                "reason": _m1_reason(kw),
                "signals": ["-wrong_language"],
            })
            continue

        # NO_SEED: extractor не нашёл seed в kw.
        # Решение label'а зависит от ДВУХ алгоритмических условий:
        #
        # Условие A — "wrong model" сценарий.
        # Если seed содержит целые числовые токены (например "купить айфон 16"
        # → seed_numbers = {"16"}), и в kw есть числа, но НИ ОДНО из них не
        # совпадает с seed_numbers — значит пользователь ищет ДРУГУЮ модель
        # или версию, семантически несовместимую с seed. Примеры:
        #   • "купить айфон 14 киев"      → 14 ∉ {16} → TRASH
        #   • "iphone 6 16gb"             → 6 ∉ {16} → TRASH (16gb не токен)
        #   • "купить айфон 9 плюс"       → 9 ∉ {16} → TRASH
        # Cross-niche защита: для сидов без чисел ("доставка цветов",
        # "имплантация зубов") seed_numbers пустой — условие никогда не
        # срабатывает. Для "аккумулятор на скутер" seed_numbers тоже пустой.
        #
        # Условие B — украинский язык без эксклюзивных букв.
        # UA-буквы {і, ї, є, ґ} уже ловит verify выше. Но есть украинские
        # слова на той же кириллице что и русский: "купити", "замовити",
        # "огляд", "розстрочку" и т.д. — они не отличаются от RU буквами,
        # но это всё равно украинский пайплайн.
        #
        # Если ни A ни B не сработали — оставляем GREY как раньше
        # (возможные валидные синонимы, перестановки, частичные совпадения).
        if tail is None:
            _no_seed_count += 1
            _kw_lower = kw.lower()
            _kw_words_set = set(_kw_lower.split())

            # Условие B — проверяем первым, дешевле (один set intersection)
            _ua_hit = _kw_words_set & _UA_AMBIGUOUS_WORDS
            if _ua_hit:
                trash_keywords.append(kw_item)
                trace_records.append({
                    "keyword": kw,
                    "tail": None,
                    "label": "TRASH",
                    "decided_by": "l0",
                    "reason": (
                        f"UA-слово в kw ('{sorted(_ua_hit)[0]}') — "
                        "нужна UA-копия пайплайна"
                    ),
                    "signals": ["-wrong_language"],
                })
                continue

            # Условие A — проверяем если seed содержит числа
            if _seed_numbers:
                _kw_numbers = _NUMBER_TOKEN_RE.findall(_kw_lower)
                # Есть числа в kw и ни одно не совпадает с seed-числом
                if _kw_numbers and not any(n in _seed_numbers for n in _kw_numbers):
                    trash_keywords.append(kw_item)
                    trace_records.append({
                        "keyword": kw,
                        "tail": None,
                        "label": "TRASH",
                        "decided_by": "l0",
                        "reason": (
                            f"seed не найден + другие числа "
                            f"{sorted(set(_kw_numbers))} "
                            f"≠ seed-числа {sorted(_seed_numbers)} → TRASH "
                            f"(wrong model/version)"
                        ),
                        "signals": ["-wrong_model"],
                    })
                    continue

            # Условие C — двухклассовая проверка бренд/модель (см. подготовку
            # _seed_class / _seed_brand_line / _seed_model_toks выше).
            #   B: нужен хотя бы один бренд/линейка сида в kw (номер любой).
            #   A: нужна модель сида в kw + бренд (другая модель → wrong model).
            #   CYR: no-op.
            # Сравнение через кросс-скрипт (самсунг↔samsung). Не зависит от
            # brand_db — ловит 'gtx 1060'/'драйвер 1018' (нет бренда сида).
            if _seed_class in ('A', 'B'):
                _brand_present = any(
                    (_b in _kw_words_set) or any(_is_cross_script(_b, _kw) for _kw in _kw_words_set)
                    for _b in _seed_brand_line
                )

                if _seed_class == 'B':
                    # бренд/линейка обязательна, модель любая
                    if not _brand_present:
                        trash_keywords.append(kw_item)
                        trace_records.append({
                            "keyword": kw, "tail": None, "label": "TRASH",
                            "decided_by": "l0",
                            "reason": (
                                f"seed не найден + нет бренда/линейки сида "
                                f"{sorted(_seed_brand_line)} в kw → TRASH (wrong/no brand)"
                            ),
                            "signals": ["-wrong_brand"],
                        })
                        continue
                else:  # класс A — модель строга (но бренд НЕ обязателен)
                    # Модель сида должна присутствовать в kw через _model_match:
                    # транслит ('с21'→'s21') + префикс-граница ('s21'⊂'s21fe',
                    # но не 's210'). Бренд опускать МОЖНО: 'ремонт s21 ultra'
                    # без 'samsung' — валид (s21 — уникальный идентификатор).
                    # Другая модель ('a52','s7','m21') не пройдёт _model_match.
                    # Интент (разборка/обзор/price) — не зона Условия C, это L1.5.
                    _model_present = any(
                        _model_match(_kw, _m)
                        for _kw in _kw_words_set
                        for _m in _seed_model_toks
                    )
                    if not _model_present:
                        trash_keywords.append(kw_item)
                        trace_records.append({
                            "keyword": kw, "tail": None, "label": "TRASH",
                            "decided_by": "l0",
                            "reason": (
                                f"seed не найден + модель сида {sorted(_seed_model_toks)} "
                                f"не найдена в kw → TRASH (wrong model)"
                            ),
                            "signals": ["-wrong_model"],
                        })
                        continue

            # С5 шаг 3 (2026-12-18): сид не найден — проверка чужого места по всему ключу. Чужая страна/город/район
            # без направления и без своего места режется («аренда авто в германии» при сиде «аренда авто без
            # залога», «купить айфон 16е в украине» при «купить айфон 16»): раньше такие ключи уходили в GREY,
            # и L3 решал их по-разному от прогона к прогону. «Из китая», «в москву» — направление, остаются GREY.
            try:
                # _c5_hit, _c5_reason = clf.c5_keyword_foreign(kw)   # до С5 шаг 4
                _kwl = kw.lower().strip()
                if _kwl in c5_intl_keywords and (c5_own_keywords is None or _kwl in c5_own_keywords):
                    # батч-фильтр видел своё место рядом с чужим — решает L3
                    _c5_hit, _c5_reason = False, ""
                elif _kwl in c5_intl_keywords:
                    # _c5_hit, _c5_reason = False, ""   # до С5 19.12
                    # С5 19.12: батч-фильтр пропустил только направление, своего места не видел — полная проверка
                    # (чужое место без направления, маршрут между двумя чужими местами)
                    _c5_hit, _c5_reason = clf.c5_keyword_foreign(kw)
                else:
                    _c5_hit, _c5_reason = clf.c5_keyword_foreign(kw)
            except Exception as _c5_e:  # noqa: BLE001
                logger.warning("[L0] С5: проверка ключа без сида не удалась: %s", _c5_e)
                _c5_hit, _c5_reason = False, ""
            if _c5_hit:
                trash_keywords.append(kw_item)
                trace_records.append({
                    "keyword": kw, "tail": None, "label": "TRASH",
                    "decided_by": "l0",
                    "reason": f"seed не найден + чужое гео без направления (С5): {_c5_reason}",
                    "signals": ["-foreign_geo"],
                })
                continue

            # Fallback: seed не найден, но ни A, ни B, ни C не сработали → GREY
            # Могут быть валидные синонимы, перестановки, частичные совпадения.
            grey_keywords.append(kw_item)
            trace_records.append({
                "keyword": kw,
                "tail": None,
                "label": "GREY",
                "decided_by": "l0",
                "reason": "seed не найден → GREY",
                "signals": [],
            })
            continue

        # Пустой хвост = запрос совпадает с seed → VALID
        if not tail:
            _empty_tail_count += 1
            valid_keywords.append(kw_item)
            trace_records.append({
                "keyword": kw,
                "tail": "",
                "label": "VALID",
                "decided_by": "l0",
                "reason": "запрос = seed",
                "signals": ["exact_seed"],
            })
            continue

        # ── classify с глобальным tail_parses ───────────────────────────────
        # own_geo: BPF подтвердил наличие города target-страны по расширенной базе.
        # Передаём как флаг — classify() использует его если своя geo_db молчит.
        _kw_own_geo = (kw.lower().strip() in own_geo_keywords) if own_geo_keywords else False
        t0 = time.perf_counter()
        # r = clf.classify(tail, tail_parses=tail_parses, kw=kw, own_geo=_kw_own_geo)   # до С5 шаг 4
        r = clf.classify(tail, tail_parses=tail_parses, kw=kw, own_geo=_kw_own_geo,
                         intl=(kw.lower().strip() in c5_intl_keywords) if c5_intl_keywords else False,
                         intl_own=(kw.lower().strip() in c5_own_keywords) if c5_own_keywords is not None else True)
        _classify_dt = time.perf_counter() - t0
        t_classify_total += _classify_dt
        _classify_count += 1
        # топ медленных classify
        if len(_slow_classify_top) < 20:
            _slow_classify_top.append((_classify_dt, kw, tail))
            _slow_classify_top.sort(reverse=True)
        elif _classify_dt > _slow_classify_top[-1][0]:
            _slow_classify_top[-1] = (_classify_dt, kw, tail)
            _slow_classify_top.sort(reverse=True)

        label = r["label"]
        all_signals = r["positive_signals"] + [f"-{s}" for s in r["negative_signals"]]

        trace_record = {
            "keyword": kw,
            "tail": tail,
            "label": label,
            "decided_by": "l0",
            "reason": "; ".join(r["reasons"][:3]),
            "signals": all_signals,
            "confidence": r["confidence"],
        }
        trace_records.append(trace_record)

        if label == "VALID":
            valid_keywords.append(kw_item)
        elif label == "TRASH":
            trash_keywords.append(kw_item)
        else:  # GREY
            grey_keywords.append(kw_item)

    # ── Обновляем result ─────────────────────────────────────────────────────
    _t_stage['main_loop'] = time.perf_counter() - _t_loop_start
    _t_stage['classify_count'] = _classify_count
    _t_stage['ua_skip_count'] = _ua_skip_count
    _t_stage['no_seed_count'] = _no_seed_count
    _t_stage['empty_tail_count'] = _empty_tail_count

    # Топ-10 самых медленных classify
    _slow_clf_str = " | ".join(
        f"{dt*1000:.1f}ms tail='{t[:30]}' kw='{k[:30]}'"
        for dt, k, t in _slow_classify_top[:10]
    )
    logger.info("[L0_SLOW_CLASSIFY] %s", _slow_clf_str)
    print(f"[L0_SLOW_CLASSIFY] {_slow_clf_str}", flush=True)

    # ── SANITY CHECK: демотируем ложные VALID в GREY ────────────────────────
    # Для LATN-heavy сидов (samsung galaxy s21 ремонт, ремонт macbook pro и т.п.)
    # tail_extractor пропускает через partial_match/cross-script ключи, в которых
    # нет обязательных content-слов seed. Проверяем каждый VALID ключ и если он
    # не соответствует правилам (см. _sanity_check_valid) — переводим в GREY,
    # где L2 через PMI/KNN попробует реабилитировать семантически близкие.
    # Cross-niche: на cyr-only seeds (цветы/зубы/кондиционер) правило либо
    # пропускает всё (len>=3 soft), либо требует все леммы (len==2 строго).
    _t_sanity_start = time.perf_counter()
    _sanity_demoted_count = 0
    _sanity_check_count = 0
    _t_sanity_inner = 0.0
    _t_sanity_trace_lookup = 0.0
    if _sanity_ctx is not None:
        _kept_valid = []
        for kw_item in valid_keywords:
            kw = kw_item if isinstance(kw_item, str) else kw_item.get("query", "")
            _t_si = time.perf_counter()
            # reason = _sanity_check_valid(kw, _sanity_ctx, brand_db, _morph)   # до П8 20.12
            reason = _sanity_check_valid(_p8_sub(kw), _sanity_ctx, brand_db, _morph)   # П8: «в алмате» = «в алматы»
            _t_sanity_inner += time.perf_counter() - _t_si
            _sanity_check_count += 1
            if reason is None:
                _kept_valid.append(kw_item)
                continue
            # Демотируем: добавляем в GREY, обновляем trace_record
            grey_keywords.append(kw_item)
            _sanity_demoted_count += 1
            _t_tl = time.perf_counter()
            for tr in trace_records:
                if tr.get("keyword") == kw and tr.get("label") == "VALID":
                    tr["label"] = "GREY"
                    tr["decided_by"] = "l0_sanity"
                    tr["reason"] = f"sanity_mismatch: {reason}"
                    tr["signals"] = tr.get("signals", []) + ["-sanity_mismatch"]
                    break
            _t_sanity_trace_lookup += time.perf_counter() - _t_tl
        valid_keywords = _kept_valid
    _t_stage['sanity_check'] = time.perf_counter() - _t_sanity_start
    _t_stage['sanity_inner_only'] = _t_sanity_inner
    _t_stage['sanity_trace_lookup'] = _t_sanity_trace_lookup
    _t_stage['sanity_check_count'] = _sanity_check_count
    _t_stage['sanity_demoted'] = _sanity_demoted_count

    result["keywords"] = valid_keywords
    result["count"] = len(valid_keywords)

    result["keywords_grey"] = grey_keywords
    result["keywords_grey_count"] = len(grey_keywords)

    # TRASH → якоря
    existing_anchors = result.get("anchors", [])
    for kw_item in trash_keywords:
        kw = kw_item if isinstance(kw_item, str) else kw_item.get("query", "")
        existing_anchors.append(kw)
    result["anchors"] = existing_anchors
    result["anchors_count"] = len(existing_anchors)

    result["_l0_trace"] = trace_records

    # ── Сохраняем диагностику ────────────────────────────────────────────────
    _t = time.perf_counter()
    try:
        import json as _json
        diag = {
            "seed": seed,
            "target_country": target_country,
            "stats": {
                "total": len(trace_records),
                "valid": len(valid_keywords),
                "trash": len(trash_keywords),
                "grey": len(grey_keywords),
                "no_seed": sum(1 for r in trace_records if r.get("tail") is None),
            },
            "trace": trace_records,
        }
        with open("l0_diagnostic.json", "w", encoding="utf-8") as f:
            _json.dump(diag, f, ensure_ascii=False, indent=2)
    except Exception as e:
        logger.warning("[L0] Failed to save diagnostic: %s", e)
    _t_stage['save_diagnostic'] = time.perf_counter() - _t

    # ── Тайминги ─────────────────────────────────────────────────────────────
    t_l0_total = time.perf_counter() - t_l0_start
    _add_timings(result, t_extract_total, t_classify_total, t_l0_total)

    # Детальный лог этапов — видно где 8 секунд прячется
    _stages_str = " | ".join(f"{k}={v:.3f}s" if isinstance(v, float) else f"{k}={v}"
                              for k, v in _t_stage.items())
    logger.info("[L0_STAGES] %s", _stages_str)
    print(f"[L0_STAGES] {_stages_str}", flush=True)  # дублирующий print для диагностики

    # ── Лог итогов ──────────────────────────────────────────────────────────
    total = len(trace_records)
    v = len(valid_keywords)
    t = len(trash_keywords)
    g = len(grey_keywords)

    logger.info(
        "[L0] seed='%s' | total=%d | VALID=%d (%d%%) | TRASH=%d (%d%%) | GREY=%d (%d%%)",
        seed, total,
        v, v * 100 // total if total else 0,
        t, t * 100 // total if total else 0,
        g, g * 100 // total if total else 0,
    )
    logger.info(
        "[L0_PROFILE] n=%d | extract_tail=%.3fs | classify=%.3fs | total=%.3fs",
        total, t_extract_total, t_classify_total, t_l0_total,
    )
    print(
        f"[L0_PROFILE] n={total} | extract_tail={t_extract_total:.3f}s | "
        f"classify={t_classify_total:.3f}s | total={t_l0_total:.3f}s",
        flush=True,
    )

    # ── Sanity: сумма этапов vs реальный total ─────────────────────────────
    # Если стадии сложились в X, а общее = X+Δ, то Δ — потерянное время
    # вне инструментированных блоков (что-то на стыке этапов или import).
    _stage_sum = sum(v for v in _t_stage.values() if isinstance(v, float))
    _missing = t_l0_total - _stage_sum
    print(
        f"[L0_BUDGET] stage_sum={_stage_sum:.3f}s | total={t_l0_total:.3f}s | "
        f"missing={_missing:.3f}s",
        flush=True,
    )

    # ── Per-detector тайминги (топ по убыванию) ─────────────────────────────
    if clf.detector_timings:
        sorted_det = sorted(clf.detector_timings.items(), key=lambda x: -x[1])
        _det_str = " | ".join(f"{k}={v:.3f}s" for k, v in sorted_det)
        logger.info("[L0_DETECTORS] %s", _det_str)
        print(f"[L0_DETECTORS] {_det_str}", flush=True)
        _det_total = sum(clf.detector_timings.values())
        print(f"[L0_DETECTORS_SUM] total={_det_total:.3f}s", flush=True)
        clf.detector_timings.clear()  # сброс после батча

    # ── Per-classify-stage тайминги (positive_loop / commerce_extra / negative_loop / arb) ─
    if hasattr(clf, 'classify_stages') and clf.classify_stages:
        sorted_cs = sorted(clf.classify_stages.items(), key=lambda x: -x[1])
        _cs_str = " | ".join(f"{k}={v:.3f}s" for k, v in sorted_cs)
        logger.info("[L0_CLASSIFY_STAGES] %s", _cs_str)
        print(f"[L0_CLASSIFY_STAGES] {_cs_str}", flush=True)
        _cs_total = sum(clf.classify_stages.values())
        print(f"[L0_CLASSIFY_STAGES_SUM] total={_cs_total:.3f}s", flush=True)
        clf.classify_stages.clear()

    return result


def _add_timings(result: dict, t_extract: float, t_classify: float, t_total: float):
    """Добавляет L0-тайминги к _filter_timings result'а."""
    if "_filter_timings" not in result:
        result["_filter_timings"] = {}
    result["_filter_timings"]["l0"] = {
        "extract_tail": round(t_extract, 4),
        "classify": round(t_classify, 4),
        "total": round(t_total, 4),
    }
