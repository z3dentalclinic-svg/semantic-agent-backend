"""
TailFunctionClassifier v22 — исправленный классификатор.

Изменения относительно v1:
1. Пустой хвост = VALID (запрос = seed), не TRASH
2. Арбитраж с ВЕСАМИ сигналов (гео/бренд > эвристик)
3. Добавлен detect_noise_suffix (12-й детектор)
4. Приоритет: позитивный сигнал из БД перевешивает эвристический негатив
"""

import time
from typing import Dict, List, Tuple, Set
from .function_detectors import (
    detect_geo, detect_brand, detect_commerce, detect_reputation,
    detect_location, detect_action, detect_time,
    detect_fragment, detect_meta,
    detect_dangling, detect_duplicate_words, detect_brand_collision,
    detect_noise_suffix, detect_type_specifier,
    detect_seed_echo, detect_broken_grammar,
    detect_number_hijack, detect_short_garbage,
    # Новые детекторы
    detect_contacts,
    detect_technical_garbage, detect_mixed_alphabet, detect_standalone_number,
    detect_verb_modifier, detect_conjunctive_extension,
    detect_prepositional_modifier,
    # Новые мягкие детекторы
    detect_truncated_geo, detect_truncated_geo_fast, detect_truncated_geo_foreign, detect_orphan_genitive, detect_single_infinitive,
    detect_foreign_geo,
    c5_seed_geo,  # С5 шаг 3 (2026-12-18): места и страны сида
    c5_own_district_in,  # С5 шаг 3: свой район с собственным названием в хвосте/ключе
    c5_reason_words,     # С5 шаг 4: слова чужого места из причины
    # Info-intent detector — информационные/research/how-to запросы как positive
    detect_info_intent,
    # Premod/Postmod adjective — позиционные детекторы согласованных модификаторов
    detect_premod_adjective, detect_postmod_adjective,
    # District guard — районы чужих городов при городском seed
    detect_wrong_district, detect_unknown_district,
    # Wrong geo token — голый одиночный токен ОТДЕЛЬНОГО города ≠ seed
    detect_wrong_geo_token,
    # Хелпер: доп-гео после seed-города → снять структурные позитивы (→ GREY→L3)
    content_after_seed_city,
    kw_has_seed_city,   # С5 19.12 (правило 2): город сида в ключе
    # Множество городов seed — для гейта own_geo (городской seed vs нет)
    _extract_seed_cities,
    # Product spec — технические спецификации товара (12в, 4т, 220 ом)
    detect_product_spec,
    # Retailer — онлайн-магазины и маркетплейсы (Rozetka, Amazon, OLX)
    detect_retailer,
    detect_retailer_foreign,
    # Model variant — короткие латинские модификаторы модели/единиц (pro, ultra, gb, hz)
    detect_model_variant,
    # Helpers
    _is_service_seed, COMMERCE_INFN_LEMMAS,
)

# Category mismatch detector (использует embeddings, ленивая загрузка)
try:
    from .category_mismatch_detector import detect_category_mismatch
    CATEGORY_MISMATCH_AVAILABLE = True
except ImportError:
    CATEGORY_MISMATCH_AVAILABLE = False
    def detect_category_mismatch(seed, tail):
        return (False, "")

from .shared_morph import morph
from ._geo_context import direction_positions as _c5_direction_positions, c5_on as _c5_on  # С5 шаг 3
from ._geo_context import c5_route_ff_on as _c5_route_ff_on, direction_groups as _c5_direction_groups  # С5 19.12
from ._geo_context import c5_own2_on as _c5_own2_on  # С5 19.12: второй свой город рядом с городом сида — в L3
import re as _re_c5l  # С5 шаг 3: латинские названия городов

# Накопленные тайминги по детекторам — суммируются за весь батч.
# Читается и сбрасывается из l0_filter после каждого батча.


# Веса сигналов: чем выше, тем сильнее влияние на решение
SIGNAL_WEIGHTS = {
    # Позитивные — опираются на БАЗЫ ДАННЫХ (высокая надёжность)
    'geo':        1.0,    # город из 65k базы — почти гарантия
    'brand':      1.0,    # бренд из проверенной базы
    
    # Позитивные — опираются на ПАТТЕРНЫ (средняя надёжность)
    'commerce':   0.8,
    'reputation': 0.8,
    'location':   0.9,    # "рядом" — типичный поисковый паттерн
    'action':     0.7,
    'time':       0.8,    # "круглосуточно", "срочно" — универсальный сигнал
    'type_spec':  0.85,   # согласование с seed — надёжный лингвистический сигнал
    'contacts':   0.85,   # "телефон", "адрес" — конкретный интент
    'verb_modifier': 0.85,  # наречие при глаголе seed — лингвистически надёжный
    'conjunctive': 0.8,    # "и подарков" — расширение запроса
    'prep_modifier': 0.85,  # "при болях", "после еды" — лингвистически надёжный (PREP+case)
    'info_intent': 0.9,     # информационный/research/how-to/troubleshooting запрос — структурный сигнал (вопросительные слова, "это" на конце, "не + VERB")
    'premod_adj':  0.75,    # ADJF/PRTF перед seed, согласованное с ним — модификатор типа ("базальная имплантация")
    'postmod_adj': 0.75,    # ADJF/PRTF после seed, согласованное с ним — модификатор вида ("имплантация жевательных зубов")
    
    # Негативные — ЭВРИСТИКИ (могут ошибаться)
    'fragment':        0.8,
    'meta':            0.9,    # мета-вопросы довольно надёжно ловятся
    'dangling':        0.6,    # может ошибаться (pymorphy не идеален)
    'duplicate':       0.9,    # дубликат почти всегда мусор
    'brand_collision': 0.5,    # спорный сигнал, низкий вес
    'noise_suffix':    0.7,
    'seed_echo':       0.9,    # повтор слова из seed — почти всегда мусор
    'broken_grammar':  0.8,    # сломанное управление предлога
    'number_hijack':   0.85,   # генитив-паразит на числе из seed
    'short_garbage':   0.9,    # бессмысленные 1-2 символьные токены
    'tech_garbage':    0.95,   # email/URL/телефон — почти 100% мусор
    'mixed_alpha':     0.9,    # смешанные алфавиты
    'standalone_num':  0.7,    # голое число — может ошибиться (модели)
    'category_mismatch': 0.5,  # мягкий — embeddings ненадёжно классифицируют категории
    'truncated_geo':     0.85,  # обрезанный составной город — довольно надёжно
    'truncated_geo_foreign': 0.95,  # обрезок ИНОСТРАННОГО составного города — hard (foreign-гео)
    'foreign_geo':       0.95,  # город/страна из чужого региона — очень надёжно (geo_db)
    'intl_geo':          0.3,   # С5: чужое место как направление или при гео сида — решает L3 (GREY)
    'orphan_genitive':   0.5,   # мягкий — может быть валидным ("фильтров")
    'single_infinitive': 0.5,   # мягкий — может быть валидным интентом
    'intent_mismatch':   0.9,   # информационный seed + коммерческий tail — надёжный конфликт
    'wrong_district':    0.95,  # известный район ЧУЖОГО города при городском seed — hard block
    'wrong_geo_token':   0.95,  # голый гео-токен чужого города/района при городском seed — hard block
    'unknown_district':  0.4,   # мягкий — район, которого нет в базе, но структура валидна
    'product_spec':      0.85,  # технические параметры товара (12 в, 4т, 220 ом) — надёжный сигнал
    'retailer':          0.85,  # упоминание ритейлера/маркетплейса — сильный коммерческий интент
    'retailer_foreign':  0.95,  # ритейлер чужого региона — hard (foreign-маркетплейс, мусор для target)
    'model_variant':     0.75,  # короткий латинский модификатор (pro/ultra/gb/hz) — структурный сигнал для англ. моделей и ед. измерения
}

# Мягкие негативные сигналы — эвристики с высокой вероятностью ошибки.
# Если ВСЕ негативные сигналы из этого множества → максимум GREY, никогда TRASH.
# Два мягких сигнала вместе не должны давать TRASH (напр. category_mismatch + orphan_genitive).
_SOFT_NEGATIVES = frozenset({
    'category_mismatch',  # chargram — не знает семантику частей/типов объекта
    'orphan_genitive',    # "ремонт двигателей пылесосов" — валидная конструкция
    'brand_collision',    # спорный сигнал
    'unknown_district',   # 'X район' валидной структуры, нет в базе — L3 разрулит
    'standalone_num',     # голое число ('12', '150') — может быть товарный параметр, L3 решит
    'truncated_geo',      # обрезок города — часто ложные на товарных терминах
                          # (pro/корпус/макс — продуктовые суффиксы, не города)
    'intl_geo',           # С5 (2026-12-18): международный запрос — решает L3
    # single_infinitive намеренно НЕ здесь:
    # в сочетании с category_mismatch (chargram=0) = голый несвязанный инфинитив → TRASH
})


# ============================================================
# Константы уровня модуля.
# Вычисляются ОДИН РАЗ при импорте — не пересоздаются на каждый вызов classify().
# ============================================================

# Наборы для intent_mismatch check — тоже уровень модуля
_GEO_COMPATIBLE_INTERROGATIVES = frozenset({'где', 'куда', 'откуда'})
_GEO_INCOMPATIBLE_INTERROGATIVES = frozenset({
    'как', 'почему', 'зачем', 'когда', 'что', 'кто', 'чем',
    'чего', 'какой', 'какая', 'какое', 'какие',
})
_COMMERCE_INCOMPATIBLE = (
    _GEO_COMPATIBLE_INTERROGATIVES | _GEO_INCOMPATIBLE_INTERROGATIVES |
    frozenset({'можно', 'нужно', 'стоит', 'сколько'})
)

# Сильные позитивные сигналы — если есть хотя бы один,
# category_mismatch пропускается (Stage 0 short-circuit).
# Эти детекторы уже надёжно валидировали хвост → дорогой embed не нужен.
# Сильные позитивные сигналы — если есть хотя бы один,
# category_mismatch пропускается (Stage 0 short-circuit).
# Любой позитивный детектор уже подтвердил что хвост содержит валидный интент —
# дорогая semantic проверка не даёт дополнительной точности.
# category_mismatch — мягкий safety-net для хвостов БЕЗ позитивов.
_STRONG_POSITIVES_SKIP_MISMATCH = frozenset({
    # Database / structural
    'geo', 'brand',
    # Pattern-based strong positives
    'location', 'contacts', 'time',
    'verb_modifier', 'prep_modifier', 'conjunctive', 'info_intent',
    'premod_adj', 'postmod_adj',
    # Commerce / reputation / action / type — если сработали, интент подтверждён
    'commerce', 'reputation', 'action', 'type_spec',
    # Product spec — технические параметры на товарном seed уже валидируют интент
    'product_spec',
    # Retailer — ритейлер/маркетплейс в хвосте = конкретный коммерческий интент
    'retailer',
})


class TailFunctionClassifier:
    """Классификатор хвостов на основе детекторов функций."""
    
    def __init__(self, geo_db: Set[str], brand_db: Set[str], seed: str = "ремонт пылесосов", target_country: str = "ua", retailer_db: Set[str] = None):
        self.geo_db = geo_db
        self.brand_db = brand_db
        # retailer_db опциональный — если None, детектор не будет ничего ловить.
        # Загружать его должен вызывающий код через databases.load_retailers_db().
        self.retailer_db = retailer_db or set()
        self.seed = seed
        self.target_country = target_country

        # Pre-computed seed data — вычисляется один раз при создании классификатора,
        # а не на каждый вызов classify()
        self._seed_words_lower = seed.lower().split()
        self._seed_first_word = self._seed_words_lower[0] if self._seed_words_lower else ''
        self._seed_first_in_geo_incompatible = self._seed_first_word in _GEO_INCOMPATIBLE_INTERROGATIVES
        self._seed_first_in_commerce_incompatible = self._seed_first_word in _COMMERCE_INCOMPATIBLE
        # Pre-computed: seed сервисный (услуга/процесс) или товарный?
        # Используется в detect_single_infinitive и как флаг для commerce-infn positive.
        self._seed_is_service = _is_service_seed(seed) if seed else True
        # Тайминги детекторов — накапливаются за батч, сбрасываются из l0_filter
        self.detector_timings: Dict[str, float] = {}
        # Индекс для truncated_geo — строится один раз при создании классификатора
        from .function_detectors import _build_truncated_geo_index
        self._truncated_geo_index = _build_truncated_geo_index(geo_db) if geo_db else {}
        # С5 шаг 3 (2026-12-18): места сида (леммы) и их страны — для правила С5. Ключ, в котором найден сид
        # с местом, уже содержит «своё место»: чужое место в хвосте не режется, решает L3 (GREY).
        self._c5_seed_places, self._c5_seed_ccs = c5_seed_geo(seed, geo_db) if (seed and geo_db) else (set(), set())
        self._c5_cache: Dict[Tuple[str, bool], Tuple[str, str]] = {}

    def _c5_kw_seed_place(self, kw: str) -> bool:
        """С5 шаг 3: в ключе есть место сида (слово или его лемма). Сид в ключе может найтись не целиком
        («услуги юриста москва» при сиде «услуги юриста лондон») — тогда места сида в ключе нет."""
        if not self._c5_seed_places:
            return False
        if not kw:
            return True  # ключ не передан — ключ = сид + хвост
        for w in kw.lower().split():
            # if w in self._c5_seed_places or morph.parse(w)[0].normal_form in self._c5_seed_places:   # 1-я редакция
            if w in self._c5_seed_places or any(p.normal_form in self._c5_seed_places for p in morph.parse(w)):
                return True
        return False

    def _c5_scan(self, tail: str, tp: dict = None, kw: str = "") -> Tuple[str, str]:
        """С5 шаг 3: ('foreign' | 'intl' | 'none', причина) для хвоста.
        foreign — чужое место без направления и без места сида в ключе: режется, как раньше (TRASH);
        intl — чужое место как направление («в москву») или при месте сида в ключе («доставка цветов ереван
        москва»): решает L3 (GREY). Страны сида — свои (в сиде две страны или два города — обе свои)."""
        _has_place = self._c5_kw_seed_place(kw) if _c5_on() else False
        # П18 (18.12): слова-термины ниши этого пакета («сплит» в «сплит система») — не место
        _p18 = self._p18_skip(tail)
        # r = self._c5_cache.get((tail, _has_place))   # до П18
        # r = self._c5_cache.get((tail, _has_place, _p18))   # до П9 19.12
        _p9 = bool(getattr(self, '_c5_fixd_dir', False))   # П9: пакет «куда»
        r = self._c5_cache.get((tail, _has_place, _p18, _p9))
        if r is not None:
            return r
        own = self._c5_seed_ccs if _c5_on() else None
        # old = detect_foreign_geo(tail, self.geo_db, self.target_country, tp=tp, own_countries=own)   # до П18
        old = detect_foreign_geo(tail, self.geo_db, self.target_country, tp=tp, own_countries=own,
                                 skip_positions=set(_p18) or None)
        if not old[0]:
            r = ('none', '')
            if _c5_on():
                # своё место в хвосте («ташкент москва», «кишинев украина») не отменяет чужое: ключ со своим
                # и чужим местом — международный запрос, решает L3 (раньше такой ключ мог стать VALID)
                alt = detect_foreign_geo(tail, self.geo_db, self.target_country, tp=tp, own_countries=own,
                                         ignore_own=True, skip_positions=set(_p18) or None)
                if alt[0]:
                    r = ('intl', f"Международный запрос (С5) → L3: {alt[1]}")
                elif _has_place or c5_own_district_in(tail.lower().split(), self.target_country, tp):
                    # латинское название чужого города («austin», «oakland») при своём месте в ключе:
                    # у латиницы нет гео-разбора, поэтому смотрим базу напрямую; бренды не считаются
                    _own_set = {self.target_country.upper()} | set(self._c5_seed_ccs)
                    for _w in tail.lower().split():
                        if (_re_c5l.fullmatch(r'[a-z][a-z-]{3,}', _w) and _w in self.geo_db
                                and _w not in self.brand_db and not (self.geo_db[_w] & _own_set)):
                            r = ('intl', f"Международный запрос (С5) → L3: латиница '{_w}' "
                                         f"({', '.join(sorted(self.geo_db[_w]))})")
                            break
        elif not _c5_on():
            r = ('foreign', old[1])
        else:
            # dirs = _c5_direction_positions(tail.lower().split(), morph)   # до П9 19.12
            dirs = _c5_direction_positions(tail.lower().split(), morph, fixd_dir=_p9)
            dirs = set(dirs) | set(_p18)   # П18
            new = detect_foreign_geo(tail, self.geo_db, self.target_country, tp=tp, own_countries=own,
                                     skip_positions=dirs) if dirs else old
            # if new[0] and not self._c5_seed_places:   # 1-я редакция: место в сиде, а не в ключе
            # if new[0] and not _has_place:   # 2-я редакция: без своего района в хвосте
            # if new[0] and not _has_place and not c5_own_district_in(tail.lower().split(), self.target_country, tp):
            #     (3-я редакция: свой район искался и среди слов самого чужого места)
            if new[0] and not _has_place and not c5_own_district_in(
                    tail.lower().split(), self.target_country, tp, exclude=c5_reason_words(new[1])):
                r = ('foreign', new[1])
            else:
                # r = ('intl', f"Международный запрос (С5) → L3: {(new[1] or old[1])}")   # до С5 19.12
                # С5 19.12: все чужие места — направления, но их два, а своего места нет («доставка цветов
                # в сша из россии» в AM) — маршрут не нашего региона: режется, в L3 не уходит
                _ff = '' if (new[0] or _has_place) else self._c5_foreign_route(tail, tp, _p18)
                r = ('foreign', _ff) if _ff else ('intl', f"Международный запрос (С5) → L3: {(new[1] or old[1])}")
        if len(self._c5_cache) > 20000:
            self._c5_cache.clear()
        # self._c5_cache[(tail, _has_place)] = r   # до П18
        self._c5_cache[(tail, _has_place, _p18)] = r
        return r

    def _c5_foreign_route(self, text: str, tp: dict = None, skip=()) -> str:
        """С5 19.12: причина, если в text маршрут между двумя чужими местами и своего места нет, иначе ''.
        Каждая группа направления («в сша», «из россии») проверяется отдельно, «откуда» — тоже
        (обычно детектор его не смотрит: «из X в Y» — международная услуга). Своё место где угодно в
        ключе — значит, маршрут свой: детектор тогда ничего не находит."""
        if not _c5_route_ff_on() or not text or not self.geo_db:
            return ''
        words = text.lower().split()
        # groups = _c5_direction_groups(words, morph)   # до П9 19.12
        groups = _c5_direction_groups(words, morph, fixd_dir=bool(getattr(self, '_c5_fixd_dir', False)))
        if len(groups) < 2:
            return ''
        allpos = set(range(len(words)))
        _skip = set(skip or ())
        hits = []
        for g in groups:
            h = detect_foreign_geo(text, self.geo_db, self.target_country, tp=tp, own_countries=self._c5_seed_ccs,
                                   skip_positions=(allpos - set(g)) | _skip, district_bigrams=False,
                                   origin_ok=False)
            if h[0]:
                hits.append(h[1])
        if len(hits) < 2:
            return ''
        if c5_own_district_in(words, self.target_country, tp):
            return ''
        return "Маршрут между чужими местами (С5): " + "; ".join(hits[:2])

    def c5_route_only(self, kw: str) -> str:
        """С5 19.12: только проверка маршрута между двумя чужими местами для ключа, где сид не найден
        (для ключей с меткой батч-фильтра остальная проверка чужого места не нужна)."""
        if not _c5_on() or not kw or not self.geo_db or self._c5_kw_seed_place(kw):
            return ''
        words = kw.lower().split()
        seed_set = set(self._seed_words_lower)
        return self._c5_foreign_route(kw, None, {i for i, w in enumerate(words) if w in seed_set}
                                      | set(self._p18_skip(kw)))

    def _p18_skip(self, text: str) -> tuple:
        """П18: позиции слов text, которые в текущем пакете — часть термина ниши («сплит» в «сплит система»)."""
        cw = getattr(self, '_p18_compound', None)
        if not cw or not text:
            return ()
        return tuple(i for i, w in enumerate(text.lower().split()) if w in cw)

    def c5_keyword_foreign(self, kw: str) -> Tuple[bool, str]:
        """С5 шаг 3: ключ, в котором не найден сид, — чужое место без направления по всему ключу
        («аренда авто в германии», «купить айфон 16е в украине»). Слова сида и места сида — свои:
        если в ключе есть место сида, чужое место рядом не режется (решает L3)."""
        if not _c5_on() or not kw or not self.geo_db:
            return False, ""
        words = kw.lower().split()
        if self._c5_kw_seed_place(kw):
            return False, ""
        # if c5_own_district_in(words, self.target_country):  # свой район в ключе — своё место, решает L3
        #     return False, ""   # до С5 шаг 4 (2): проверка шла до поиска чужого места, без исключения его слов
        seed_set = set(self._seed_words_lower)
        # skip = set(_c5_direction_positions(words, morph))   # до П9 19.12
        skip = set(_c5_direction_positions(words, morph, fixd_dir=bool(getattr(self, '_c5_fixd_dir', False))))
        skip |= {i for i, w in enumerate(words) if w in seed_set}
        skip |= set(self._p18_skip(kw))   # П18: термин ниши («сплит система») — не чужой город
        # return detect_foreign_geo(kw, self.geo_db, self.target_country, own_countries=self._c5_seed_ccs,
        #                           skip_positions=skip)   # до С5 шаг 4
        hit = detect_foreign_geo(kw, self.geo_db, self.target_country, own_countries=self._c5_seed_ccs,
                                 skip_positions=skip, district_bigrams=False)
        # свой район в ключе (другое слово, не само чужое место) — своё место рядом с чужим: решает L3
        if hit[0] and c5_own_district_in(words, self.target_country, exclude=c5_reason_words(hit[1])):
            return False, ""
        # С5 19.12: чужие места только как направления, но их два и своего места нет — маршрут не нашего региона
        if not hit[0]:
            _ff = self._c5_foreign_route(kw, None, {i for i, w in enumerate(words) if w in seed_set}
                                         | set(self._p18_skip(kw)))
            if _ff:
                return True, _ff
        return hit
    
    # def classify(self, tail: str, tail_parses: dict = None, kw: str = "", own_geo: bool = False) -> Dict:  # до С5 шаг 4
    # def classify(self, tail: str, tail_parses: dict = None, kw: str = "", own_geo: bool = False,
    #              intl: bool = False) -> Dict:   # до С5 19.12
    def classify(self, tail: str, tail_parses: dict = None, kw: str = "", own_geo: bool = False,
                 intl: bool = False, intl_own: bool = True) -> Dict:
        """
        Классифицирует хвост запроса.

        tail_parses: глобальный словарь {слово → morph.parse(слово)} для всего батча.
        Строится один раз в l0_filter.py и передаётся сюда.
        Детекторы используют его вместо независимых вызовов morph.parse.

        kw: оригинальный ключевой запрос (kw=seed+tail в разных позициях).
        Нужен для позиционных детекторов (premod/postmod), которые определяют
        позицию tail относительно seed. Если kw не передан — позиционные
        детекторы просто не срабатывают, остальные работают как обычно.

        own_geo: BPF определил что в ключе есть город ЦЕЛЕВОЙ страны (по своей
        расширенной базе cities1000=661k форм). Своя L0-база (geo_db,
        cities15000=32k) такие мелкие UA-сёла (таирово/хотов/тячев) не знает,
        поэтому detect_geo молчит → хвост ушёл бы в category_mismatch
        (chargram=0 → ложный GREY). При own_geo=True L0 считает geo-сигнал
        подтверждённым (если своя база молчит) и подавляет truncated_geo/
        foreign_geo (их вердикт по таким хвостам ошибочен — это свой город).

        Returns:
            {
                'label': 'VALID' | 'TRASH' | 'GREY',
                'positive_signals': [...],
                'negative_signals': [...],
                'reasons': [...],
                'confidence': float,
                'positive_score': float,
                'negative_score': float,
            }
        """
        # ===== ПУСТОЙ ХВОСТ = запрос совпадает с seed → VALID =====
        if not tail or not tail.strip():
            return {
                'label': 'VALID',
                'positive_signals': ['exact_seed'],
                'negative_signals': [],
                'reasons': ['Запрос совпадает с seed — валидный поисковый запрос'],
                'confidence': 0.95,
                'positive_score': 1.0,
                'negative_score': 0.0,
            }

        # tp — ссылка на глобальный словарь батча (или None → детекторы сами парсят)
        tp = tail_parses

        positive_signals = []
        negative_signals = []
        reasons = []

        # Стадии classify — для диагностики
        # (агрегируются в self.classify_stages, читаются из l0_filter)
        if not hasattr(self, 'classify_stages'):
            self.classify_stages: Dict[str, float] = {}
        _stage_t0 = time.perf_counter()

        # ===== ПОЗИТИВНЫЕ ДЕТЕКТОРЫ =====
        detectors_positive = [
            ('geo',           lambda: detect_geo(tail, self.geo_db, self.target_country, tp=tp)),
            ('brand',         lambda: detect_brand(tail, self.brand_db, tp=tp)),
            ('commerce',      lambda: detect_commerce(tail, tp=tp)),
            ('reputation',    lambda: detect_reputation(tail, tp=tp)),
            ('location',      lambda: detect_location(tail, tp=tp)),
            ('action',        lambda: detect_action(tail, tp=tp)),
            ('time',          lambda: detect_time(tail, tp=tp)),
            ('type_spec',     lambda: detect_type_specifier(tail, self.seed, tp=tp)),
            ('contacts',      lambda: detect_contacts(tail, tp=tp)),
            ('verb_modifier', lambda: detect_verb_modifier(tail, self.seed, tp=tp)),
            ('conjunctive',   lambda: detect_conjunctive_extension(tail, self.seed, tp=tp)),
            ('prep_modifier', lambda: detect_prepositional_modifier(tail, self.seed, tp=tp)),
            ('info_intent',   lambda: detect_info_intent(tail, self.seed, tp=tp)),
            ('premod_adj',    lambda: detect_premod_adjective(tail, self.seed, kw, tp=tp)),
            ('postmod_adj',   lambda: detect_postmod_adjective(tail, self.seed, kw, tp=tp)),
            ('product_spec',  lambda: detect_product_spec(tail, self.seed, tp=tp)),
            ('retailer',      lambda: detect_retailer(tail, self.retailer_db, tp=tp)),
            ('model_variant', lambda: detect_model_variant(tail, self.seed, tp=tp)),
        ]

        for signal_name, detector in detectors_positive:
            _t0 = time.perf_counter()
            detected, reason = detector()
            self.detector_timings[signal_name] = self.detector_timings.get(signal_name, 0.0) + (time.perf_counter() - _t0)
            if detected:
                positive_signals.append(signal_name)
                reasons.append(f"✅ {reason}")

        # FIX (task: own_geo label): BPF подтвердил город target-страны по
        # расширенной базе (cities1000), которой нет в L0 geo_db (cities15000).
        # Если своя база город не нашла (geo не в positive_signals) — доверяем
        # метке BPF и проставляем geo. Это автоматически активирует Stage 0
        # short-circuit для category_mismatch (geo ∈ _STRONG_POSITIVES_SKIP_MISMATCH),
        # и хвост-город (таирово/хотов/тячев) не теряется в chargram=0.
        # own_geo от BPF доверяем ВСЛЕПУЮ только когда в seed НЕТ города:
        # тогда +geo спасает мелкую UA-локацию в хвосте (таирово/хотов/тячев),
        # которой нет в L0 geo_db. При ГОРОДСКОМ seed слепое доверие неверно —
        # UA-гео ≠ seed-город требует проверки вложенности, которой по имени нет;
        # пусть detect_geo / detect_wrong_geo_token / L3 решают (иначе село-омоним
        # вроде 'ёжик' из расширенной базы BPF стал бы VALID при seed='…днепр').
        if own_geo and 'geo' not in positive_signals and not _extract_seed_cities(self.seed, tp=tp):
            positive_signals.append('geo')
            reasons.append("✅ Город target-страны (подтверждён BPF, расширенная база)")

        # ===== ДОП-ГЕО ПОСЛЕ SEED-ГОРОДА → снять структурные позитивы → GREY→L3 =====
        # Правило: доп-гео (улица/район/локалитет) идёт ПОСЛЕ seed-города. Такой
        # хвост к городу по имени не привязать → не VALID, отдаём в L3. Снимаем
        # только СТРУКТУРНЫЕ/гео позитивы (geo/postmod_adj/premod_adj/type_spec/
        # model_variant) — на топонимах и согласованных прилагательных они ложны
        # (южный/юбилейный/жуковского цепляют postmod_adj за 'ремонт'; позняки/
        # победа — +geo как район из GEO_DB). Реальный интент после города
        # (отзывы/цена/на дому/срочно → reputation/commerce/location/time) НЕ
        # трогаем — он легитимен, ключ остаётся VALID. Отдельный город ≠ seed
        # (южное/харьков) ловит detect_wrong_geo_token (hard) → TRASH.
        # Редкий товарный модификатор после города (днепр аккумуляторных) тоже
        # уйдёт в GREY→L3 — таких мало, L3 разрулит (согласовано).
        # Без города в seed (ремонт пылесосов) флаг False → ничего не трогаем.
        if positive_signals and content_after_seed_city(kw, self.seed, tp=tp):
            _geo_struct = {'geo', 'postmod_adj', 'premod_adj', 'type_spec', 'model_variant'}
            _removed = [s for s in positive_signals if s in _geo_struct]
            if _removed:
                positive_signals[:] = [s for s in positive_signals if s not in _geo_struct]
                reasons.append(
                    f"⚠ снят структурный позитив после seed-города (доп-гео → GREY→L3): {_removed}"
                )

        self.classify_stages['positive_loop'] = self.classify_stages.get('positive_loop', 0.0) + (time.perf_counter() - _stage_t0)
        _stage_t0 = time.perf_counter()

        # Commerce-инфинитив на ТОВАРНОМ seed = валидный purchase intent.
        # detect_commerce держит "купить/заказать" как weak (нужен контекст из 2+ слов).
        # Здесь добавляем positive для единичного commerce-инфинитива ТОЛЬКО
        # когда seed явно товарный (не сервис), иначе "ремонт пылесосов купить"
        # ошибочно станет VALID.
        #
        # ТОЛЬКО РУССКИЙ: lemma-match через pymorphy3. Украинские инфинитивы
        # pymorphy3 не распознаёт как INFN → не попадут в этот блок → отдельный
        # UA-пайплайн обрабатывает их своей морфологией.
        if 'commerce' not in positive_signals and not self._seed_is_service:
            _tail_words = tail.lower().split()
            if len(_tail_words) == 1:
                _w = _tail_words[0]
                _p = (tail_parses.get(_w, None) if tail_parses else None)
                if _p is None:
                    _p = morph.parse(_w)
                if _p and _p[0].tag.POS == 'INFN' and _p[0].normal_form in COMMERCE_INFN_LEMMAS:
                    positive_signals.append('commerce')
                    reasons.append(f"✅ Коммерческий intent (товарный seed): '{_p[0].normal_form}'")

        # Симметричный блок для СЕРВИСНОГО seed: одиночный перфективный INFN —
        # commitment-интент пользователя ("курсы английского записаться",
        # "доставка цветов оплатить", "ремонт пылесосов забронировать").
        # Морфологическое правило без whitelist'а: INFN + perf aspect.
        # Покрывает записаться/оплатить/забронировать/подписаться/оформить/
        # пройти/начать/купить/заказать — все коммит-глаголы.
        # Impf (бегать, падать, смеяться) — не трактуем как commerce.
        if 'commerce' not in positive_signals and self._seed_is_service:
            _tail_words = tail.lower().split()
            if len(_tail_words) == 1:
                _w = _tail_words[0]
                _p = (tail_parses.get(_w, None) if tail_parses else None)
                if _p is None:
                    _p = morph.parse(_w)
                if _p and _p[0].tag.POS == 'INFN' and 'perf' in _p[0].tag:
                    positive_signals.append('commerce')
                    reasons.append(f"✅ Коммит-интент (сервисный seed): '{_p[0].normal_form}'")

        self.classify_stages['commerce_extra'] = self.classify_stages.get('commerce_extra', 0.0) + (time.perf_counter() - _stage_t0)
        _stage_t0 = time.perf_counter()

        # ===== НЕГАТИВНЫЕ ДЕТЕКТОРЫ =====
        detectors_negative = [
            ('fragment',        lambda: detect_fragment(tail, self.seed, tp=tp, kw=kw)),
            ('meta',            lambda: detect_meta(tail, self.seed, tp=tp)),
            ('dangling',        lambda: detect_dangling(tail, self.seed, self.geo_db, tp=tp)),
            ('duplicate',       lambda: detect_duplicate_words(tail, tp=tp)),
            ('brand_collision', lambda: detect_brand_collision(tail, self.brand_db, tp=tp)),
            ('noise_suffix',    lambda: detect_noise_suffix(tail, tp=tp)),
            ('seed_echo',       lambda: detect_seed_echo(tail, self.seed, tp=tp)),
            # ('broken_grammar',  lambda: detect_broken_grammar(tail, tp=tp)),   # до Б (20.12)
            ('broken_grammar',  lambda: detect_broken_grammar(tail, tp=tp, batch_freq=getattr(self, '_bg_freq', None))),
            ('number_hijack',   lambda: detect_number_hijack(tail, self.seed, tp=tp)),
            ('short_garbage',   lambda: detect_short_garbage(tail, tp=tp)),
            ('tech_garbage',    lambda: detect_technical_garbage(tail, tp=tp)),
            ('mixed_alpha',     lambda: detect_mixed_alphabet(tail, tp=tp)),
            ('standalone_num',  lambda: detect_standalone_number(tail, self.seed, tp=tp)),
            ('category_mismatch', lambda: detect_category_mismatch(self.seed, tail)),
            # tg_0.2 (П14): seed передаётся для правила «латинский хвост в кириллическом запросе — не обрезок»
            # ('truncated_geo',   lambda: detect_truncated_geo_fast(tail, self.geo_db, self._truncated_geo_index, tp=tp)),
            # ('truncated_geo_foreign', lambda: detect_truncated_geo_foreign(tail, self.geo_db, self._truncated_geo_index, self.target_country, tp=tp)),
            ('truncated_geo',   lambda: detect_truncated_geo_fast(tail, self.geo_db, self._truncated_geo_index, tp=tp, seed=self.seed)),
            ('truncated_geo_foreign', lambda: detect_truncated_geo_foreign(tail, self.geo_db, self._truncated_geo_index, self.target_country, tp=tp, seed=self.seed)),
            ('retailer_foreign', lambda: detect_retailer_foreign(tail, self.retailer_db, self.target_country, tp=tp)),
            # ('foreign_geo',     lambda: detect_foreign_geo(tail, self.geo_db, self.target_country, tp=tp)),  # до С5 шаг 3
            ('foreign_geo',     lambda: (self._c5_scan(tail, tp, kw)[0] == 'foreign', self._c5_scan(tail, tp, kw)[1])),
            ('intl_geo',        lambda: (self._c5_scan(tail, tp, kw)[0] == 'intl', self._c5_scan(tail, tp, kw)[1])),  # С5 шаг 3
            ('orphan_genitive', lambda: detect_orphan_genitive(tail, self.seed, tp=tp)),
            ('single_infinitive', lambda: detect_single_infinitive(tail, self.seed, tp=tp, seed_is_service=self._seed_is_service)),
            # District guard — районы чужих городов при городском seed.
            # wrong_district = HARD: биграмма 'X район' есть в базе, city ≠ seed_city.
            # unknown_district = SOFT: биграмма валидна структурно, но не в базе → GREY.
            ('wrong_district',   lambda: detect_wrong_district(tail, self.seed, tp=tp)),
            ('unknown_district', lambda: detect_unknown_district(tail, self.seed, tp=tp)),
            # Голый одиночный гео-токен чужого города/района (без маркера 'район').
            # HARD: detect_geo ставит +geo любому target-токену из geo_db, не сверяя
            # с seed-городом ('днепр позняки/победа/южное'). Сверяет true_city ↔ seed_cities.
            ('wrong_geo_token',  lambda: detect_wrong_geo_token(tail, self.seed, self.geo_db, self.target_country, tp=tp)),
        ]
        
        for signal_name, detector in detectors_negative:
            # ── Stage 0: short-circuit для category_mismatch ────────────────
            # Если сильный позитивный сигнал уже подтвердил хвост (geo, brand,
            # location и др.) — дорогой semantic детектор не запускается.
            # Эти сигналы надёжнее и специализированнее чем общий mismatch.
            if signal_name == 'category_mismatch':
                if set(positive_signals) & _STRONG_POSITIVES_SKIP_MISMATCH:
                    continue
                # RESCUE действий: хвост = ДЕЙСТВИЕ над объектом сида, а не
                # чужая категория. На гео/услуговом сиде объект сида вырезан
                # из хвоста ('поставить брекеты харьков' → хвост 'поставить'),
                # и chargram ложно режет чистый глагол. Признак спасения:
                #   • в хвосте есть глагол (INFN/VERB) — это действие, И
                #   • в хвосте НЕТ чужого существительного (не-гео NOUN).
                # Тогда 'поставить'/'снять' (чистый глагол) → спасаем;
                # 'маникюр'/'танцы' (чужое сущ., без глагола) → НЕ спасаем
                # (другая услуга рядом с сидом → category_mismatch режет);
                # 'купить щербет' (глагол + чужое сущ. 'щербет') → НЕ спасаем
                # (чужой объект). Только хвост (объект сида уже вырезан),
                # tail_parses содержит слова хвоста.
                _tail_has_verb = False
                _tail_has_foreign_noun = False
                for _tw in tail.split():
                    _tp = (tail_parses or {}).get(_tw)
                    if _tp is None:
                        _tp = morph.parse(_tw)
                    if any(_pp.tag.POS in ('INFN', 'VERB') for _pp in _tp):
                        _tail_has_verb = True
                    elif _tp[0].tag.POS == 'NOUN' and 'Geox' not in str(_tp[0].tag):
                        _tail_has_foreign_noun = True
                if _tail_has_verb and not _tail_has_foreign_noun:
                    continue
            # FIX (task: own_geo label): при own_geo подавляем geo-негативы.
            # BPF подтвердил что это город target-страны по расширенной базе.
            # truncated_geo даёт ложный обрезок ('хотов' → 'хот-спрингс'),
            # foreign_geo может сработать на коллизии — оба вердикта ошибочны
            # для подтверждённого своего города.
            # С5 шаг 3: международный запрос (intl_geo) при своём городе не подавляется — своё и чужое место
            # в ключе решает L3 (правило С5), а не VALID по позитивам.
            if own_geo and signal_name in ('truncated_geo', 'truncated_geo_foreign', 'foreign_geo'):
                continue
            _t0 = time.perf_counter()
            detected, reason = detector()
            self.detector_timings[signal_name] = self.detector_timings.get(signal_name, 0.0) + (time.perf_counter() - _t0)
            if detected:
                negative_signals.append(signal_name)
                reasons.append(f"❌ {reason}")

        self.classify_stages['negative_loop'] = self.classify_stages.get('negative_loop', 0.0) + (time.perf_counter() - _stage_t0)

        # С5 19.12 (решение Andrew, правило 2): второй свой город рядом с городом сида («доставка цветов москва
        # одинцово», «такси аэропорт минск бобруйск») не режется как «другой город» — решает L3 (VALID не выше GREY).
        # Без города сида в ключе («доставка цветов одинцово» при сиде с Москвой) — режется, как раньше.
        # Откат: C5_OWN2_OFF=1 (вместе с правилом в geo_garbage).
        if 'wrong_geo_token' in negative_signals and _c5_own2_on() and kw_has_seed_city(kw or tail, self.seed, tp=tp):
            negative_signals[:] = [x for x in negative_signals if x != 'wrong_geo_token']
            if 'intl_geo' not in negative_signals:
                negative_signals.append('intl_geo')
            reasons.append("⚠ С5: второй свой город рядом с городом сида — решает L3")

        # С5 шаг 4: батч-фильтр пропустил ключ с чужим местом по правилу С5 (направление или своё место рядом,
        # своё — по его расширенной базе: сёла, районы). Это международный запрос: не режем как чужое гео
        # и не даём VALID — решает L3.
        if intl and _c5_on():
            # if 'foreign_geo' in negative_signals:   # до С5 19.12
            if 'foreign_geo' in negative_signals and not intl_own:
                # С5 19.12: батч-фильтр пропустил только направление и своего места не видел, а L0 нашёл чужое место
                # без направления или маршрут между двумя чужими местами («имплантация зубов в китае из
                # казахстана» в UZ, «доставка цветов из китая в россию» в AM) — режется
                reasons.append("⚠ С5: метка батч-фильтра без своего места — чужое гео режется")
            elif 'foreign_geo' in negative_signals:
                negative_signals[:] = ['intl_geo' if x == 'foreign_geo' else x for x in negative_signals]
                reasons.append("⚠ С5: батч-фильтр нашёл направление или своё место — чужое гео решает L3")
            elif 'intl_geo' not in negative_signals:
                negative_signals.append('intl_geo')
                reasons.append("❌ Международный запрос (С5, метка батч-фильтра) → L3")
        _stage_t0 = time.perf_counter()
        
        # ===== ПРОВЕРКА КОНФЛИКТА ИНТЕНТОВ =====
        # Два типа конфликтов:
        # 1. Информационный seed + коммерческий tail: "как принимать нимесил цена"
        # 2. Гео-несовместимый seed + гео tail: "как принимать нимесил киев"
        #    НО: "где починить пылесос киев" → гео валидно (вопрос о месте)
        if positive_signals:
            # Гео-совместимые вопросы: ответ — МЕСТО → гео в tail валидно
            # Гео-несовместимые: ответ — СПОСОБ/ПРИЧИНА → гео в tail мусор
            # Commerce несовместимы с ЛЮБЫМ вопросительным seed
            # Используем pre-computed флаги из __init__ (не пересчитываем split/set-lookup)

            seed_first_word = self._seed_first_word

            # Commerce в хвосте информационного seed = конфликт
            if self._seed_first_in_commerce_incompatible and 'commerce' in positive_signals:
                negative_signals.append('intent_mismatch')
                reasons.append(f"⚠️ Конфликт интентов: seed информационный ('{seed_first_word}'), tail коммерческий")

            # Гео в хвосте гео-несовместимого seed = конфликт
            if self._seed_first_in_geo_incompatible and 'geo' in positive_signals:
                negative_signals.append('intent_mismatch')
                reasons.append(f"⚠️ Конфликт интентов: seed '{seed_first_word}' (не о месте), tail содержит гео")

        # ===== DISTRICT GUARD — подавление дублирующего location =====
        # Если сработал wrong_district или unknown_district, они ловили ту же
        # биграмму 'X район', которая даёт +location через тупой паттерн-матч
        # на слово "район". Этот +location информационно дублирует сигнал от
        # district-guard и в арбитраже неоправданно защищает ключ от мягкого
        # unknown_district (location=0.9 > unknown_district=0.4).
        #
        # Подавляем location когда он пришёл именно от district-биграммы:
        # детектор district уже обработал биграмму и вынес свой вердикт.
        # Другие location-паттерны (рядом, на дому, 'в моём районе') не
        # триггерят district-guard, поэтому безопасны.
        if ('wrong_district' in negative_signals or
                'unknown_district' in negative_signals):
            if 'location' in positive_signals:
                positive_signals.remove('location')
                reasons.append(
                    "⚠ location подавлен: сигнал дублирует district-guard"
                )

        # ===== PRODUCT SPEC — подавление дублирующих негативов =====
        # Если сработал product_spec, он валидировал короткий технический
        # tail ('12 в', '4т', '220ом'). На таких паттернах некоторые
        # негативные детекторы ошибочно срабатывают:
        #   — detect_fragment видит 'в' как PREP на конце ('12 в')
        #   — detect_short_garbage видит '4т' как неизвестный короткий токен
        #   — detect_standalone_number видит '12' как голое число
        #   — detect_broken_grammar видит некорректное согласование
        # Все эти сигналы ловят ту же цифро-буквенную структуру, которую
        # product_spec уже опознал как валидную спецификацию. Их негатив
        # информационно дублирующий и неоправданно ведёт ключ в GREY.
        #
        # Подавляем только когда product_spec сработал. Другие tail'ы
        # (обычные короткие мусорные 'аб', 'кх', голые числа без спека
        # паттерна) проходят через эти детекторы нормально.
        if 'product_spec' in positive_signals:
            _spec_suppressed = {
                'fragment', 'short_garbage', 'standalone_num',
                'broken_grammar',
            }
            _removed = [s for s in negative_signals if s in _spec_suppressed]
            if _removed:
                negative_signals[:] = [
                    s for s in negative_signals if s not in _spec_suppressed
                ]
                reasons.append(
                    f"⚠ подавлены дубликаты product_spec: {_removed}"
                )

        # ===== АРБИТРАЖ С ВЕСАМИ =====
        label, confidence, pos_score, neg_score = self._arbitrate(
            positive_signals, negative_signals
        )

        self.classify_stages['post_processing_and_arb'] = self.classify_stages.get('post_processing_and_arb', 0.0) + (time.perf_counter() - _stage_t0)

        return {
            'label': label,
            'positive_signals': positive_signals,
            'negative_signals': negative_signals,
            'reasons': reasons,
            'confidence': confidence,
            'positive_score': pos_score,
            'negative_score': neg_score,
        }
    
    def _arbitrate(
        self, positive: List[str], negative: List[str]
    ) -> Tuple[str, float, float, float]:
        """
        Арбитраж с весами.
        
        Ключевая логика:
        - Сигналы из БД (geo, brand) перевешивают эвристики (dangling)
        - При конфликте: если есть geo/brand → скорее VALID
        - Без сигналов вообще → GREY
        
        Returns:
            (label, confidence, positive_score, negative_score)
        """
        pos_score = sum(SIGNAL_WEIGHTS.get(s, 0.5) for s in positive)
        neg_score = sum(SIGNAL_WEIGHTS.get(s, 0.5) for s in negative)

        # С5 шаг 3 (2026-12-18, решение Andrew): международный запрос — чужое место как направление или при месте
        # сида. Само гео такой ключ не режет и не валидирует: решают остальные сигналы, но VALID не выше GREY —
        # окончательно решает L3. Мусор по другим сигналам — TRASH, как и без гео.
        if 'intl_geo' in negative:
            _rest = [s for s in negative if s != 'intl_geo']
            _lbl, _conf, _ps, _ns = self._arbitrate(positive, _rest)
            if _lbl == 'VALID':
                return 'GREY', 0.5, _ps, _ns + SIGNAL_WEIGHTS.get('intl_geo', 0.3)
            return _lbl, _conf, _ps, _ns
        
        has_positive = len(positive) > 0
        has_negative = len(negative) > 0
        
        # --- Случай 1: Только позитивные ---
        if has_positive and not has_negative:
            confidence = min(0.85 + pos_score * 0.05, 0.99)
            return 'VALID', confidence, pos_score, neg_score
        
        # --- Случай 2: Только негативные ---
        if has_negative and not has_positive:
            # Если ВСЕ негативные — мягкие эвристики, максимум GREY.
            # Два мягких вместе (category_mismatch + orphan_genitive = 1.0)
            # не должны давать TRASH — финальное решение за L3.
            if all(s in _SOFT_NEGATIVES for s in negative):
                return 'GREY', 0.4, pos_score, neg_score
            # Жёсткий TRASH только при наличии хотя бы одного не-мягкого сигнала
            # и neg_score >= 0.6
            if neg_score < 0.6:
                return 'GREY', 0.4, pos_score, neg_score
            confidence = min(0.85 + neg_score * 0.05, 0.99)
            return 'TRASH', confidence, pos_score, neg_score
        
        # --- Случай 3: Конфликт ---
        if has_positive and has_negative:
            # Абсолютные блокаторы — жёсткие вердикты, которые перевешивают
            # любые позитивы. foreign_geo: если в kw чужое гео при target=UA,
            # ключ не может быть "нашим" клиентом никакими коммерческими/info
            # сигналами. Это вердикт о неприменимости, не об интенте.
            # wrong_district: в хвосте известный район чужого города при
            # городском seed — аналогичная неприменимость таргетинга.
            # retailer_foreign: маркетплейс чужого региона (озон/яндекс на UA) —
            # неприменимость по площадке; даже +retailer/+commerce не спасает.
            # truncated_geo_foreign: обрезок иностранного города (йошкар→йошкар-ола/RU).
            absolute_blockers = {'foreign_geo', 'wrong_district',
                                 'retailer_foreign', 'truncated_geo_foreign',
                                 'wrong_geo_token'}
            if set(negative) & absolute_blockers:
                return 'TRASH', 0.9, pos_score, neg_score
            
            # Приоритет БД-сигналов: если geo или brand подтверждён,
            # а негатив — только эвристика, доверяем БД
            db_signals = {'geo', 'brand', 'verb_modifier', 'conjunctive',
                          'prep_modifier', 'info_intent',
                          'premod_adj', 'postmod_adj'}
            has_db_positive = bool(set(positive) & db_signals)
            
            # Жёсткие негативные (почти всегда правы)
            hard_negatives = {'duplicate', 'meta', 'tech_garbage', 'mixed_alpha', 'foreign_geo', 'intent_mismatch'}
            has_hard_negative = bool(set(negative) & hard_negatives)
            
            # ─── Info-intent guard ───────────────────────────────────────────
            # Если info_intent (структурный маркер реального пользовательского
            # запроса: вопросительное слово, "это" на конце, "не + VERB") в позитивах,
            # и ВСЕ негативы принадлежат whitelist мягких definition-эвристик —
            # это валидный info/research/how-to/troubleshooting запрос.
            #
            # Semantic Agent ищет максимально широкий пул ключей любой направленности:
            # коммерция, research, definition, how-to. Такие запросы — реальные
            # вопросы реальных людей, которых Google выдаёт в autocomplete.
            #
            # Whitelist негативов — только мягкие эвристики, которые на info-запросах
            # часто ложно срабатывают:
            #   meta — помечает "что такое/чем отличается/как называется" (это ВАЛИДНЫЕ паттерны)
            #   fragment — помечает "X это" и "не VERB" как обрывок (это НЕ обрывки на info-запросах)
            #   dangling — "чем опасна" имеет висячее ADJ (нормально для info)
            #   category_mismatch — chargram не умеет семантически проверять вопросы
            #
            # Жёсткие негативы (duplicate, tech_garbage, mixed_alpha, foreign_geo,
            # intent_mismatch) в whitelist НЕ входят — если они сработали, это
            # реальный мусор несмотря на info-маркер.
            if 'info_intent' in positive:
                _info_whitelist = {'meta', 'fragment', 'dangling', 'category_mismatch'}
                if all(s in _info_whitelist for s in negative):
                    confidence = 0.7
                    return 'VALID', confidence, pos_score, neg_score
            # ─────────────────────────────────────────────────────────────────
            
            if has_db_positive and not has_hard_negative:
                # БД говорит VALID, эвристика говорит TRASH → доверяем БД
                confidence = 0.75
                return 'VALID', confidence, pos_score, neg_score
            
            if has_hard_negative:
                # Мета-вопрос или дублирование → даже бренд не спасает
                if pos_score > neg_score * 1.5:
                    return 'GREY', 0.3, pos_score, neg_score
                return 'TRASH', 0.65, pos_score, neg_score
            
            # Обычный конфликт — по весам
            if pos_score > neg_score * 1.2:
                return 'VALID', 0.6, pos_score, neg_score
            elif neg_score > pos_score * 1.2:
                return 'TRASH', 0.6, pos_score, neg_score
            else:
                return 'GREY', 0.3, pos_score, neg_score
        
        # --- Случай 4: Ничего не сработало ---
        return 'GREY', 0.5, pos_score, neg_score


# ==================== ТЕСТЫ ====================

def run_tests():
    """Тестирование классификатора."""
    
    print("🧪 ТЕСТИРОВАНИЕ TailFunctionClassifier v2\n")
    
    from databases import load_geonames_db, load_brands_db
    
    print("Загрузка баз данных...")
    geo_db = load_geonames_db()
    brand_db = load_brands_db()
    print(f"✅ Загружено: {len(geo_db)} городов, {len(brand_db)} брендов\n")
    
    classifier = TailFunctionClassifier(geo_db, brand_db, seed="ремонт пылесосов")
    
    # Тестовые кейсы: (tail, expected_label, description)
    test_cases = [
        # VALID — позитивные сигналы
        ("",              "VALID", "Пустой хвост (= seed)"),
        ("киев",          "VALID", "Город UA"),
        ("samsung",       "VALID", "Бренд"),
        ("цена",          "VALID", "Коммерция"),
        ("отзывы",        "VALID", "Репутация"),
        ("рядом",         "VALID", "Локация"),
        ("своими руками",  "VALID", "Действие"),
        ("форум",         "VALID", "Репутация (форум)"),
        ("услуги",        "GREY",  "Нет позитивного детектора → GREY"),
        ("работа",        "GREY",  "Нет позитивного детектора → GREY"),
        ("на дому",       "VALID", "Локация (на дому)"),
        ("недорого",      "VALID", "Коммерция (недорого)"),
        
        # Country-aware geo — новые тесты
        ("тир",           "GREY",  "Тир = Ливан, не UA → нет geo → GREY"),
        ("або",           "GREY",  "Або — нет в UA geo → GREY"),
        
        # TRASH — негативные сигналы
        ("есть",          "TRASH", "Копула без объекта"),
        ("зачем",         "TRASH", "Мета-вопрос"),
        ("лучшие",        "TRASH", "Висячий модификатор"),
        ("и",             "TRASH", "Союз на конце (обрывок)"),
        ("для",           "TRASH", "Предлог на конце (обрывок)"),
        ("различия",      "TRASH", "Мусорный суффикс"),
        ("это что означает", "TRASH", "Мета-вопрос"),
        ("можно",         "TRASH", "Модальное без действия"),
        
        # GREY — конфликт или неопределённость
        ("xiaomi dreame", "GREY",  "Brand collision + brand → конфликт"),
        ("купить",        "GREY",  "Ни позитивный, ни негативный"),
    ]
    
    print("=" * 70)
    passed = 0
    
    for tail, expected, description in test_cases:
        result = classifier.classify(tail)
        label = result['label']
        
        status = "✅" if label == expected else "❌"
        if label == expected:
            passed += 1
        
        print(f"{status} {description}")
        print(f"   Хвост: '{tail}'")
        print(f"   Ожидалось: {expected}, Получено: {label} "
              f"(conf: {result['confidence']:.2f}, "
              f"+{result['positive_score']:.1f} / -{result['negative_score']:.1f})")
        
        if result['positive_signals']:
            print(f"   ✅ {', '.join(result['positive_signals'])}")
        if result['negative_signals']:
            print(f"   ❌ {', '.join(result['negative_signals'])}")
        print()
    
    print("=" * 70)
    print(f"\n📊 РЕЗУЛЬТАТ: {passed}/{len(test_cases)} "
          f"({passed/len(test_cases)*100:.1f}%)")
    
    return passed, len(test_cases)


if __name__ == "__main__":
    run_tests()
