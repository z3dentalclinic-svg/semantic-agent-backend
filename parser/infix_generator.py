"""
Infix Generator v2.7 — GT-валидированная оптимизация П0.

Changes vs v2.6:
  - GT-анализ 3 датасетов (айфон, акб, имплантация): unique_contrib + real-loss проверка
  - WC: удалена wc_nocp_chr (unique=0 на всех датасетах)
  - B: удалён предлог "в" (unique=0); "с" оставлен (1 реальная потеря)
  - C: "сколько" оставлен (11 реальных потерь; L+R парные → unique_contrib ложно=0)
  - D: удалена D_L_и_cpAL (unique=0)
  - E plain_nocp_chr: оставлены только и,в,д (остальные 26 unique=0)
  - E Lstar_cpAS: оставлены только б,е,к,о,п,т,у,ш,ю (остальные 20 unique=0)
  - Geo-in-gap fix: гэпы где w1 или w2 содержит гео-слово → skip
    (_preprocess снимает гео только с краёв; гео внутри сида давало мусорные запросы)
  - Итог: 104 → 55 запросов на gap (-47%), реальных GT потерь = 0

Changes vs v2.4:
  - E Chrome: возвращена plain_cpAL (одна вместо десяти)
    Анализ: все cpAL структуры дают одни ключи (~300 каждая),
    но без cpAL теряются 512 инфикс-расширений (гео, бренды).
    3 структуры × 26 букв = 78 E-запросов на gap (было 312)

Changes vs v2.3:
  - E Chrome: убраны 9 лишних cpAL структур (plain_cpAL оставлена)
    -234 запросов на gap

Changes vs v2.2:
  - skip_cp: PREP+NOUN токены больше не блокируют cp-группы
    (аккумулятор на скутер → все 6 групп, было только WC+A)

Changes vs v2.1:
  - WC: wc_nocp_ff убран (0 эксклюзивных)
  - A: A_*_nocp_ff убраны (0 эксклюзивных)

Changes vs v1.0:
  - E: optimized structures (cpAL chrome only)
  - WC: 5 → 1 (nocp_chr only)
  - A: 6 → 2 (nocp_chr only)
  - B: 16 per prep → 1 (B_L_{prep}_cpAL only)
  - C: 10 per word → 3 total
  - D: 10 per word → 3 total

Preprocessing:
  - Strip leading/trailing special chars from seed
  - Strip GEO tokens from seed edges (киев/лондон → убираем перед инфиксом)
  - Merge PREP+NOUN tokens
  - Merge atomic tokens (айфон 16, RTX 3060)
  - Skip gap if w1 is Q-marker
  - Skip full groups if w2 is T-marker → WC only
  - Skip cp-variants if w2 is multi-word token (склеенный предлог)
"""

import os   # ОАЭ 23.12: откат INFIX_GEO_TAIL_OFF (висящий предлог + гео в cp-структурах)
import re
import string as _string
from dataclasses import dataclass, field
from typing import List, Optional, Tuple, Set

# Пробуем импортировать geo_db из основного парсера
# Если недоступно — используем pymorphy3 Geox тег
_geo_db: Optional[Set[str]] = None
_morph = None

def _get_geo_set() -> Set[str]:
    """Загружает гео-базу один раз и кэширует."""
    global _geo_db
    if _geo_db is not None:
        return _geo_db

    # Попытка 1: load_geonames_db из databases (основной проект)
    try:
        from databases import load_geonames_db
        db = load_geonames_db()  # Dict[str, Set[str]] — город → {коды стран}
        _geo_db = set(db.keys())
        return _geo_db
    except Exception:
        pass

    # Попытка 2: через sys.modules (если уже загружено в памяти)
    try:
        import sys
        for mod in sys.modules.values():
            if hasattr(mod, 'GEO_DB'):
                db = mod.GEO_DB
                if isinstance(db, dict):
                    _geo_db = set(db.keys())
                elif isinstance(db, set):
                    _geo_db = set(w.lower() for w in db)
                if _geo_db:
                    return _geo_db
    except Exception:
        pass

    # Fallback: ручной набор для тестирования
    # Включает все вариации городов из тестовых датасетов
    _geo_db = {
        # Киев
        "киев", "київ", "kyiv", "kiev",
        # Днепр и вариации
        "днепр", "дніпро", "дніпр", "днепро", "dnipro", "dnepr",
        "днепропетровск", "дніпропетровськ",
        # Львов и вариации
        "львов", "львів", "lviv", "lvov",
        # Лондон и вариации
        "лондон", "london",
        # Харьков
        "харьков", "харків", "kharkiv", "kharkov",
        # Одесса
        "одесса", "одеса", "odessa", "odesa",
        # Запорожье
        "запорожье", "запоріжжя", "zaporizhzhia",
        # Другие UA города
        "донецк", "донецьк", "луганск", "луганськ",
        "николаев", "миколаїв", "херсон", "полтава",
        "чернигов", "чернігів", "черновцы", "чернівці",
        "ужгород", "ивано-франковск", "івано-франківськ",
        "тернополь", "тернопіль", "хмельницкий", "хмельницький",
        "житомир", "сумы", "суми", "луцк", "луцьк", "ровно", "рівне",
        "кропивницкий", "кропивницький", "винница", "вінниця",
        "кривой рог", "кривий ріг", "мариуполь", "маріуполь",
        "ирпень", "ірпінь", "буча", "бровары", "бровари",
        "борисполь", "бориспіль", "белая церковь", "біла церква",
        # RU города
        "москва", "moscow", "санкт-петербург", "петербург", "спб",
        "новосибирск", "екатеринбург", "казань", "нижний новгород",
        "самара", "омск", "ростов", "ростов-на-дону", "уфа", "красноярск",
        "пермь", "воронеж", "волгоград", "краснодар", "саратов",
        "тюмень", "тольятти", "ижевск", "барнаул", "ульяновск",
        "иркутск", "хабаровск", "ярославль", "владивосток", "махачкала",
        "томск", "оренбург", "кемерово", "новокузнецк", "рязань",
        "астрахань", "набережные челны", "пенза", "липецк", "тула",
        "киров", "чебоксары", "калининград", "брянск", "курск",
        "иваново", "магнитогорск", "улан-удэ", "сочи", "тверь",
        "ставрополь", "белгород", "нижний тагил", "архангельск",
        "владимир", "смоленск", "сургут", "чита", "орел",
        "волжский", "мурманск", "череповец", "вологда", "саранск",
        # BY города
        "минск", "гродно", "брест", "гомель", "витебск", "могилев",
        "минске", "гродне",
        # KZ города
        "алматы", "нур-султан", "астана", "шымкент", "актобе",
        "тараз", "павлодар", "усть-каменогорск", "семей",
        "атырау", "костанай", "петропавловск", "бишкек", "ташкент",
        # Другие СНГ
        "баку", "ереван", "тбилиси", "кишинев", "кишинів",
        "рига", "таллин", "вильнюс", "варшава", "warsaw",
        # Мировые
        "берлин", "berlin", "париж", "paris", "рим", "rome",
        "мадрид", "madrid", "барселона", "barcelona",
        "амстердам", "amsterdam", "вена", "vienna", "прага", "prague",
        "будапешт", "budapest", "варшава", "стамбул", "istanbul",
        "анкара", "ankara", "тель-авив", "дубай", "dubai",
        "нью-йорк", "new york", "лос-анджелес", "чикаго",
        "пекин", "beijing", "шанхай", "shanghai", "токио", "tokyo",
        "сеул", "seoul", "бангкок", "bangkok", "сингапур", "singapore",
    }
    return _geo_db

def _geo_lemma(geo: str) -> str:
    """ОАЭ 23.12 (3): гео сида в именительном («минске» → «минск», «нью йорке» → «нью йорк»): форма, в которой город
    стоит в начале запроса («минск ремонт телефонов»). Слово без разбора-топонима остаётся как есть; сбой — пусто."""
    global _morph
    try:
        if _morph is None:
            import pymorphy3
            _morph = pymorphy3.MorphAnalyzer(lang='ru')
        out = []
        for w in geo.lower().split():
            ps = _morph.parse(w)
            geox = [p for p in ps if 'Geox' in str(p.tag)]
            out.append((geox[0].normal_form if geox else w).replace('ё', 'е'))
        return " ".join(out)
    except Exception:  # noqa: BLE001
        return ""


def _is_geo_word(word: str) -> bool:
    """Определяет является ли слово гео-токеном."""
    global _morph
    w = word.lower().strip()
    if not w or len(w) < 3:
        return False
    # Проверяем geo_db
    geo_set = _get_geo_set()
    if w in geo_set:
        return True
    # Fallback: pymorphy3 Geox тег
    try:
        if _morph is None:
            import pymorphy3
            _morph = pymorphy3.MorphAnalyzer(lang='ru')
        parsed = _morph.parse(w)
        if parsed and parsed[0].score >= 0.3:
            tag = str(parsed[0].tag)
            if 'Geox' in tag:
                return True
    except Exception:
        pass
    return False


# ══════════════════════════════════════════════
# CONSTANTS
# ══════════════════════════════════════════════

LETTERS_RU = list("абвгдежзийклмнопрстуфхцчшщэюя")  # 26 букв

SYMBOL_UA = ":"
SYMBOL_RU = "&"

PREPS_RU = ["в", "на", "для", "с", "от", "под", "из", "без"]
# "в" восстановлен (v2.8): реальная потеря "айфон в америке цена 16 про макс"

# Только самые ценные по анализу дублей
QUESTIONS_KEEP = ["как", "сколько"]

# Финализаторы
FINALIZERS_KEEP = ["и", "или", "vs"]
# "и" восстановлена (v2.8): реальная потеря "17 айфон и 16 про сравнение"

# Буквы E-группы: не все 29 букв дают unique вклад в nocp/Lstar
# plain_cpAL — для всех 29 букв (все дают unique > 0)
# plain_nocp_chr — только и,в,д (остальные 26 unique=0 по GT-анализу)
# Lstar_cpAS — только б,е,к,о,п,т,у,ш,ю (остальные 20 unique=0)
# Baseline сравнение (104 vs 58): потери одинаковые, +46 запросов дают 0 GT выгоды
E_NOCP_LETTERS: frozenset = frozenset("ивд")        # plain_nocp_chr — только 3 буквы (GT-валидировано)
E_LSTAR_LETTERS: frozenset = frozenset("кушебюпот") # Lstar_cpAS — только 9 букв (GT-валидировано)

ALL_GROUPS = ["WC", "A", "B", "C", "D", "E"]
# WC восстановлена (v2.8): wc_nocp_chr давала реальные потери на айфоне
# "iphone 16 plus", "iphone 16 pro 256gb" — infix-эксклюзивы

# Q-маркеры — gap где w1 = Q-маркер пропускается (Google игнорирует правый якорь)
Q_MARKERS = {"как", "какой", "какая", "какое", "какие", "где", "сколько",
             "почему", "зачем", "когда", "куда", "откуда", "чей"}

# T-маркеры — gap где w2 = T-маркер запускаем только WC.
# цена/стоимость здесь намеренно: все 104 запроса gap'а с w2=цена
# возвращают один тип мусора "[X] цена [город]". WC даёт 15 качественных.
T_MARKERS = {"купить", "купи", "отзывы", "обзор",
             "характеристики", "аналоги", "сравнение", "форум",
             "цена", "стоимость"}

# Предлоги для склейки PREP+NOUN
PREP_MERGE = {"в", "во", "на", "для", "с", "со", "от", "под", "из", "без",
              "по", "за", "при", "до", "над", "через", "про", "об", "о",
              "к", "ко", "у", "между"}


# ══════════════════════════════════════════════
# RESEARCH CONSTANTS
# ══════════════════════════════════════════════
# Карта research-структур — зеркало suffix-research (E_LAT + SD + SDL + SDL_REV).
# Перенос на инфикс: вместо `{S} {pattern}` строим `{left_block} {pattern} {right_block}`,
# где left_block / right_block определяются по anchor-логике (см. _research_anchors).
#
# Pre-processing для research отличается от боевой матрицы:
#   - T_MARKERS / Q_MARKERS / geo НЕ пропускают gap, а становятся non-anchor токенами
#     (остаются в строке в исходных позициях, но gap'ы между ними не строятся)
#   - Atomic merge / PREP_MERGE применяются как обычно
#
# Объём на gap: ~8800 структур (E_LAT 338 + SD ~2450 + SDL 3000 + SDL_REV 3000)
# × 3 агента (chrome+firefox+safari, кроме E_LAT — chrome only) ≈ 26k реальных запросов

# 30 русских букв (ъ ы ь исключены — не дают unique вклада)
LETTERS_RU_FULL = list("абвгдеёжзийклмнопрстуфхцчшщэюя")

# 26 латинских букв
LETTERS_LAT = list(_string.ascii_lowercase)

# 10 цифр
DIGITS_SD = [str(i) for i in range(10)]

# 3 агента для research (Safari почти полностью покрывает Firefox по отчёту,
# но по требованию заказчика включаем все три)
ALL_AGENTS_RESEARCH = ("chrome", "firefox", "safari")


# ══════════════════════════════════════════════
# DATACLASS
# ══════════════════════════════════════════════

@dataclass
class InfixQuery:
    query: str
    gap_index: int
    w1: str
    w2: str
    group: str
    struct: str
    insert_val: str
    insert_type: str
    orientation: str
    cp: int
    cp_note: str
    agents: tuple
    priority: int = 1
    letter: Optional[str] = None
    is_new_research: bool = False  # research-блок: парсер маршрутизирует через research_pool



# ══════════════════════════════════════════════
# GENERATOR
# ══════════════════════════════════════════════

class InfixGenerator:
    """
    Generates optimized infix query variants for a seed.

    Usage:
        gen = InfixGenerator()
        queries = gen.generate("ремонт пылесосов")
        # → ~46 запросов (было 1367)
    """

    def generate(self, seed: str, groups: Optional[List[str]] = None) -> List[InfixQuery]:
        # 1. Предобработка сида
        S, geo_tokens = self._preprocess(seed)
        words = S.split()
        grp = set(groups) if groups else set(ALL_GROUPS)
        out: List[InfixQuery] = []

        # 2. Склейка токенов: предлоги + атомарные пары
        # _merge_tokens возвращает List[(token, is_atomic)]
        #   is_atomic=True  → latin/цифровая цепочка (samsung galaxy s21) → skip_cp
        #   is_atomic=False → PREP+NOUN (на скутер) → cp работает нормально
        tokens_with_flags = self._merge_tokens(words)
        tokens = [t for t, _ in tokens_with_flags]
        atomic_set = {t for t, is_atomic in tokens_with_flags if is_atomic}

        # 3. Gap'ы
        gaps = self._get_gaps(tokens)

        for gap_idx, w1, w2, full_coverage in gaps:
            # Q-маркер на w1 → пропускаем gap полностью
            if w1.lower() in Q_MARKERS:
                continue
            # Гео-маркер в w1 или w2 → пропускаем gap
            # _preprocess снимает гео только с краёв — если гео внутри сида,
            # оно остаётся токеном и становится якорем гэпа.
            # "харьков X недорого" или "кондиционер X киев" — некорректные запросы.
            # Проверяем каждое слово токена: PREP+NOUN ("в харькове") → "харькове" тоже проверяем.
            if (any(_is_geo_word(w) for w in w1.lower().split()) or
                    any(_is_geo_word(w) for w in w2.lower().split())):
                continue
            # T-маркер на w2 → только WC
            if w2.lower().split()[0] in T_MARKERS:
                active = grp & {"WC"}
            else:
                active = grp if full_coverage else (grp & {"WC"})

            # skip_cp только для атомарных токенов (latin/цифры), не для PREP+NOUN
            skip_cp = (w1 in atomic_set) or (w2 in atomic_set)

            # right_suffix — токены после w2 в исходном сиде.
            # Нужен чтобы сохранить семантический контекст в запросе.
            # Пример "аренда авто без залога", gap[0]:
            #   с suffix:   "аренда А авто без залога" → релевантные инфикс-ключи
            #   без suffix: "аренда А авто"            → generic "аренда авто [город]" мусор
            #
            # НО: если суффикс начинается с T_MARKER (цена/стоимость/купить...),
            # right_suffix убирается для gap[0] — Google фокусируется на T_MARKER
            # и возвращает только гео-вариации вместо инфикс-расширений.
            # Пример "установка кондиционера цена", gap[0]:
            #   с suffix:   "установка А кондиционера цена" → цена киев / цена минск ...
            #   без suffix: "установка А кондиционера"      → инверторного / настенного ...
            w1_idx = tokens.index(w1)
            w2_idx = tokens.index(w2)

            # left_prefix — все токены левее w1 (контекст для gap[N>0])
            # Пример: "ремонт пылесосов самсунг", gap[1]:
            #   left_prefix="ремонт" → "ремонт пылесосов [X] самсунг"
            #   без left_prefix:     → "пылесосов [X] самсунг" — теряем контекст
            left_prefix = " ".join(tokens[:w1_idx]) if w1_idx > 0 else ""

            # right_suffix — все токены правее w2
            raw_suffix = " ".join(tokens[w2_idx + 1:]) if w2_idx + 1 < len(tokens) else ""
            suffix_first_word = raw_suffix.split()[0] if raw_suffix else ""
            if gap_idx == 0 and suffix_first_word in T_MARKERS:
                right_suffix = ""
            else:
                right_suffix = raw_suffix

            # out.extend(self._generate_gap(gap_idx, w1, w2, active, geo_tokens,
            #                               skip_cp=skip_cp, right_suffix=right_suffix,
            #                               left_prefix=left_prefix))   # до ОАЭ 23.12 (2)
            # ОАЭ 23.12 (2): ядро кончается предлогом, чей объект — гео с края сида («ремонт телефонов в» + «минске»)
            _dangling = (tokens[-1] if (geo_tokens and tokens and tokens[-1] in PREP_MERGE
                                         and os.environ.get("INFIX_GEO_TAIL_OFF", "").strip() != "1") else "")
            # ОАЭ 23.12 (3): форма гео в начале cp-структур — «lemma» («минск ремонт [X] телефонов», как у сида с городом
            # в именительном) или «prep» («в минске ремонт [X] телефонов»). Выбор — по проверке A/B.
            _front = ""
            if _dangling:
                _form = os.environ.get("INFIX_GEO_FRONT", "lemma").strip()
                _front = (_geo_lemma(geo_tokens) if _form == "lemma" else "") or f"{_dangling} {geo_tokens}"
            out.extend(self._generate_gap(gap_idx, w1, w2, active, geo_tokens,
                                          skip_cp=skip_cp, right_suffix=right_suffix,
                                          left_prefix=left_prefix, dangling_prep=_dangling, geo_front_form=_front))

        # Research-блок (E_LAT + SD + SDL + SDL_REV) — полная карта 24-57k запросов/сид.
        # Использовался для GAP-анализа на 8 сидах. ОТКЛЮЧЁН — заменён battle_addon_v2.
        # Чтобы вернуть research-режим (для пересборки матрицы) — раскомментировать ниже:
        # self._append_research_block(seed, out)

        # BATTLE ADDON v2 — оптимизированная матрица 189 запросов/gap, ~78% покрытия.
        # Собрана на основе research-прогона 8 сидов 16 May 2026.
        # Состав: SDL plain (10 букв) + E_LAT (28 cyr) + OTHER (B_L/C_L/D_L/hyp_wcL) + SD top-4.
        # Chrome only. Все запросы помечены is_new_research=True для маршрутизации
        # через research_pool (~30 IP, sem=90).
        self._append_battle_addon_v2(seed, out)

        # OLD battle addon (FINAL v3) — отключён, оставлен для отката если v2 не работает.
        # self._append_battle_addon(seed, out)

        return out

    # ──────────────────────────────────────────
    # ПРЕДОБРАБОТКА
    # ──────────────────────────────────────────

    def _preprocess(self, seed: str) -> Tuple[str, str]:
        """
        Стрипаем спецсимволы и гео-токены с краёв сида.

        Возвращает:
            core       — сид без гео-краёв (для построения якорей)
            geo_tokens — гео-токены с краёв (строка, может быть пустой)

        Логика geo_tokens:
            - nocp структуры: geo добавляется в КОНЕЦ  → "w1 [X] w2 geo"
              Google видит оба якоря + гео как правый контекст
            - cp структуры:   geo добавляется в НАЧАЛО → "geo w1 [X] w2"
              geo оказывается в стабильном левом контексте,
              cp сдвигается на len(geo)+1
        """
        s = seed.strip().lower()
        # Убираем ведущие/хвостовые спецсимволы
        s = re.sub(r'^[^\w\s]+', '', s)
        s = re.sub(r'[^\w\s]+$', '', s)
        s = s.strip()

        # Собираем гео-токены с краёв (только если в ядре остаётся ≥2 слов)
        words = s.split()
        geo_collected = []

        while len(words) > 2 and _is_geo_word(words[-1]):
            geo_collected.insert(0, words.pop())   # правый край → в начало списка
        while len(words) > 2 and _is_geo_word(words[0]):
            words = words[1:]                       # левый край → просто убираем

        return ' '.join(words), ' '.join(geo_collected)

    # ──────────────────────────────────────────
    # СКЛЕЙКА ТОКЕНОВ
    # ──────────────────────────────────────────

    def _merge_tokens(self, words: List[str]) -> List[Tuple[str, bool]]:
        """
        Возвращает List[(token, is_atomic)] где:
          is_atomic=True  → latin/цифровая цепочка (samsung galaxy s21) → skip_cp
          is_atomic=False → одиночное слово или PREP+NOUN → cp работает нормально

        Два этапа:
        1. ИТЕРАТИВНАЯ склейка атомарных цепочек: латиница/цифра подряд → один токен
        2. Склейка PREP+NOUN → один токен (is_atomic=False)
        """
        if len(words) < 2:
            return [(w, False) for w in words]

        MODEL_WORDS = {"pro", "max", "plus", "ultra", "fe", "mini",
                       "lite", "note", "air", "se", "s", "e", "x"}

        def _can_merge(w: str, nw: str) -> bool:
            curr_has_lat = bool(re.search(r'[a-zA-Z0-9]', w))
            next_is_atom = bool(re.search(r'^[a-zA-Z0-9]', nw)) or nw.lower() in MODEL_WORDS
            return curr_has_lat and next_is_atom

        # Проход 1: атомарные цепочки (is_atomic=True)
        result: List[Tuple[str, bool]] = [(w, False) for w in words]
        while True:
            merged: List[Tuple[str, bool]] = []
            i = 0
            changed = False
            while i < len(result):
                tok, was_atomic = result[i]
                if i + 1 < len(result) and _can_merge(tok, result[i+1][0]):
                    merged.append((tok + " " + result[i+1][0], True))
                    i += 2
                    changed = True
                else:
                    merged.append((tok, was_atomic))
                    i += 1
            result = merged
            if not changed:
                break

        # Проход 2: PREP+NOUN (is_atomic=False — cp работает через предлог)
        result2: List[Tuple[str, bool]] = []
        i = 0
        while i < len(result):
            tok, is_atomic = result[i]
            if tok in PREP_MERGE and i + 1 < len(result) and result2:
                result2.append((tok + " " + result[i+1][0], False))
                i += 2
            else:
                result2.append((tok, is_atomic))
                i += 1

        return result2

    # ──────────────────────────────────────────
    # GAP СТРАТЕГИЯ
    # ──────────────────────────────────────────

    def _get_gaps(self, tokens: List[str]) -> List[Tuple[int, str, str, bool]]:
        """
        2 токена → gap[0] (full)
        3 токена → gap[0], gap[1] (full)
        4 токена → gap[0] full, gap[1] WC-only, gap[2] full
        5+ токенов → gap[0] full, gap[last] full
        """
        n = len(tokens)
        if n < 2:
            return []
        if n == 2:
            return [(0, tokens[0], tokens[1], True)]
        if n == 3:
            return [(0, tokens[0], tokens[1], True),
                    (1, tokens[1], tokens[2], True)]
        if n == 4:
            return [(0, tokens[0], tokens[1], True),
                    (1, tokens[1], tokens[2], False),
                    (2, tokens[2], tokens[3], True)]
        return [(0, tokens[0], tokens[1], True),
                (n - 2, tokens[n - 2], tokens[n - 1], True)]

    # ──────────────────────────────────────────
    # ГЕНЕРАЦИЯ ОДНОГО GAP'А
    # ──────────────────────────────────────────

    # def _generate_gap(self, gap_idx, w1, w2, groups, geo_tokens="", skip_cp=False, right_suffix="", left_prefix="") -> List[InfixQuery]:   # до ОАЭ 23.12 (2)
    def _generate_gap(self, gap_idx, w1, w2, groups, geo_tokens="", skip_cp=False, right_suffix="", left_prefix="",
                      dangling_prep="", geo_front_form="") -> List[InfixQuery]:
        out = []
        CHR = ("chrome",)
        FF  = ("firefox",)

        # FF-exclusive наборы (GT-валидировано, unified_firefox_structs.json)
        E_FF_PLAIN_CPAL = frozenset("вдмнопсбзикртэгжлфхцшю")  # 22 буквы
        E_FF_NOCP       = frozenset("ивбау")                    # 5 букв (и,в дубли + а,б,у новые)
        E_FF_LSTAR      = frozenset("вк")                       # 2 буквы

        # ── Гео-контекст ─────────────────────────────────────────
        # nocp: geo в конце  → "left_prefix w1 [X] w2 right_suffix geo"
        # cp:   geo в начале → "left_prefix geo w1 [X] w2 right_suffix"
        geo = geo_tokens.strip()
        lp = left_prefix.strip()  # левый контекст (токены до w1)

        # ОАЭ 23.12 (Andrew «да, чини»): ядро сида кончается предлогом, чей объект — гео с края сида («ремонт авто в» +
        # «дубае»). cp-структуры ставили гео в начало: «дубае ремонт [X] авто в», «ремонт дубае авто [X] в» — город без
        # предлога в середине, предлог висит в конце, подсказки — склейки («ремонт дубае авто из сша в» дошёл до VALID).
        # Тогда гео и в cp-структурах идёт в конце, за своим предлогом («ремонт [X] авто в дубае»); курсор считается
        # без гео. Сиды без висящего предлога («ремонт авто дубай») — как раньше. Откат: INFIX_GEO_TAIL_OFF=1.
        # _core_last = (right_suffix.split() or w2.split() or [""])[-1]
        # geo_tail = (bool(geo) and _core_last in PREP_MERGE
        #             and os.environ.get("INFIX_GEO_TAIL_OFF", "").strip() != "1")   # ОАЭ 23.12 (1)
        # ОАЭ 23.12 (2): проверка A/B на «ремонт телефонов в минске» показала, что cp-структуры с гео в начале давали и
        # живые ключи с городом впереди («минск ремонт телефонов», «киев доставка цветов на дом»). Поэтому гео в начало
        # идёт вместе со своим предлогом, а висящий предлог из хвоста убирается: «в минске ремонт [X] телефонов».
        # Только у гэпа, где правое слово — сам висящий предлог («телефонов | в»), гео в конце: «ремонт телефонов [X]
        # в минске». dangling_prep передаёт generate(); пусто — как раньше.
        geo_tail = bool(geo) and bool(dangling_prep) and not right_suffix and w2.split()[-1:] == [dangling_prep]
        # geo_front = f"{dangling_prep} {geo}" if (geo and dangling_prep and not geo_tail) else geo   # ОАЭ 23.12 (2)
        geo_front = ((geo_front_form or f"{dangling_prep} {geo}") if (geo and dangling_prep and not geo_tail)
                     else geo)   # ОАЭ 23.12 (3): форма из generate() — лемма или «в минске»
        rs_cp = right_suffix
        if geo and dangling_prep and not geo_tail and right_suffix.split()[-1:] == [dangling_prep]:
            rs_cp = " ".join(right_suffix.split()[:-1])

        # Сдвиги cp-позиции
        lp_shift  = len(lp) + 1 if lp else 0   # сдвиг на left_prefix
        # geo_shift = len(geo) + 1 if geo else 0  # сдвиг на гео (только для cp)   # до ОАЭ 23.12
        # geo_shift = len(geo) + 1 if (geo and not geo_tail) else 0  # ОАЭ 23.12 (1)
        geo_shift = len(geo_front) + 1 if (geo and not geo_tail) else 0  # ОАЭ 23.12 (2): гео в конце курсор не сдвигает

        def _w2_nocp():
            """w2 + right_suffix + гео в конце для nocp-структур."""
            parts = [w2]
            if right_suffix:
                parts.append(right_suffix)
            if geo:
                parts.append(geo)
            return " ".join(parts)

        def _w2_cp():
            """w2 + right_suffix для cp-структур (гео уже в начале через _w1_cp)."""
            # return f"{w2} {right_suffix}".strip() if right_suffix else w2   # до ОАЭ 23.12
            # _s = f"{w2} {right_suffix}".strip() if right_suffix else w2
            # return f"{_s} {geo}" if geo_tail else _s   # ОАЭ 23.12 (1)
            _s = f"{w2} {rs_cp}".strip() if rs_cp else w2   # ОАЭ 23.12 (2): висящий предлог ушёл в начало с гео
            return f"{_s} {geo}" if geo_tail else _s        # гэп у висящего предлога — гео за ним

        def _w1_nocp():
            """left_prefix + w1 для nocp-структур."""
            return f"{lp} {w1}".strip() if lp else w1

        def _w1_cp():
            """left_prefix + geo + w1 для cp-структур."""
            parts = []
            if lp:
                parts.append(lp)
            # if geo:   # до ОАЭ 23.12
            # if geo and not geo_tail:   # ОАЭ 23.12 (1)
            #     parts.append(geo)
            if geo and not geo_tail:   # ОАЭ 23.12 (2): гео со своим предлогом («в минске»)
                parts.append(geo_front)
            parts.append(w1)
            return " ".join(parts)

        def q(group, struct, query, cp, cp_note, insert_val, insert_type,
              orientation, agents=CHR, letter=None):
            return InfixQuery(
                query=query, gap_index=gap_idx, w1=w1, w2=w2,
                group=group, struct=struct,
                insert_val=insert_val, insert_type=insert_type,
                orientation=orientation, cp=cp, cp_note=cp_note,
                agents=agents, letter=letter,
            )

        n1 = len(w1)

        # ── WC: nocp_chr ─────────────────────────────────────────
        # Восстановлена (v2.8): реальные потери "iphone 16 plus", "iphone 16 pro 256gb"
        if "WC" in groups:
            base = f"{_w1_nocp()} * {_w2_nocp()}"
            out.append(q("WC", "wc_nocp_chr", base, -1, "без cp, chrome", "*", "wildcard", "N", CHR))

        # ── A: только nocp_chr ───────────────────────────────────
        if "A" in groups:
            for sym, cluster in [(SYMBOL_UA, "ua"), (SYMBOL_RU, "ru")]:
                base = f"{_w1_nocp()} {sym} {_w2_nocp()}"
                out.append(q("A", f"A_{cluster}_nocp_chr", base, -1, "без cp, chrome", sym, "symbol", "N", CHR))

        # ── B: только B_L_{prep}_cpAL ────────────────────────────
        if "B" in groups and not skip_cp:
            for prep in PREPS_RU:
                bl = f"{_w1_cp()} {prep} * {_w2_cp()}"
                cp_al = lp_shift + geo_shift + n1 + 1 + len(prep) + 1
                out.append(q("B", f"B_L_{prep}_cpAL", bl, cp_al, "после предлога", prep, "prep", "L", CHR))

        # ── C: как_cpAL + сколько_nocp_chr ────────────────────────
        if "C" in groups and not skip_cp:
            cl = f"{_w1_cp()} как * {_w2_cp()}"
            cp_al = lp_shift + geo_shift + n1 + 1 + len("как") + 1
            out.append(q("C", "C_L_как_cpAL", cl, cp_al, "после как", "как", "question", "L", CHR))

            cl2 = f"{_w1_nocp()} сколько * {_w2_nocp()}"
            out.append(q("C", "C_L_сколько_nocp_chr", cl2, -1, "без cp, chrome", "сколько", "question", "L", CHR))
            cr2 = f"{_w1_nocp()} * сколько {_w2_nocp()}"
            out.append(q("C", "C_R_сколько_nocp_chr", cr2, -1, "без cp, chrome", "сколько", "question", "R", CHR))

        # ── D: финализаторы с unique > 0 ─────────────────────────
        if "D" in groups and not skip_cp:
            for fin in FINALIZERS_KEEP:
                dl = f"{_w1_cp()} {fin} * {_w2_cp()}"
                cp_al = lp_shift + geo_shift + n1 + 1 + len(fin) + 1
                out.append(q("D", f"D_L_{fin}_cpAL", dl, cp_al, f"после {fin}", fin, "finalizer", "L", CHR))

        # ── E: plain_cpAL (все буквы) + nocp/Lstar (только с unique > 0) ──
        if "E" in groups and not skip_cp:
            for L in LETTERS_RU:
                w2n = _w2_nocp()
                w1n = _w1_nocp()
                w1c = _w1_cp()

                t_plain_n = f"{w1n} {L} {w2n}"
                t_plain   = f"{w1c} {L} {_w2_cp()}"
                t_Lstar   = f"{w1c} {L}* {_w2_cp()}"

                n1c = len(w1c)
                cp_plain = n1c + 2
                cp_Lstar = n1c + 3

                # plain_cpAL — для всех букв
                out.append(q("E", f"E_{L}_plain_cpAL", t_plain, cp_plain, "после L", L, "letter", "L", CHR, letter=L))

                # plain_nocp_chr — только и, в, д
                if L in E_NOCP_LETTERS:
                    out.append(q("E", f"E_{L}_plain_nocp_chr", t_plain_n, -1, "без cp", L, "letter", "N", CHR, letter=L))

                # Lstar_cpAS — только б,е,к,о,п,т,у,ш,ю
                if L in E_LSTAR_LETTERS:
                    out.append(q("E", f"E_{L}_Lstar_cpAS", t_Lstar, cp_Lstar, "после *", L, "letter", "L", CHR, letter=L))

        # ── FF-EXCLUSIVE структуры ────────────────────────────────────
        # GT-валидировано: unified_firefox_structs.json, 40 структур на gap

        # B: все 8 предлогов с Firefox
        if "B" in groups and not skip_cp:
            for prep in PREPS_RU:
                bl = f"{_w1_cp()} {prep} * {_w2_cp()}"
                cp_al = lp_shift + geo_shift + n1 + 1 + len(prep) + 1
                out.append(q("B", f"B_L_{prep}_cpAL", bl, cp_al, "после предлога", prep, "prep", "L", FF))

        # C: как_cpAL + сколько_nocp_chr с Firefox
        if "C" in groups and not skip_cp:
            cl = f"{_w1_cp()} как * {_w2_cp()}"
            cp_al = lp_shift + geo_shift + n1 + 1 + len("как") + 1
            out.append(q("C", "C_L_как_cpAL", cl, cp_al, "после как", "как", "question", "L", FF))
            cl2 = f"{_w1_nocp()} сколько * {_w2_nocp()}"
            out.append(q("C", "C_L_сколько_nocp_chr", cl2, -1, "без cp", "сколько", "question", "L", FF))

        # D: или_cpAL с Firefox
        if "D" in groups and not skip_cp:
            dl = f"{_w1_cp()} или * {_w2_cp()}"
            cp_al = lp_shift + geo_shift + n1 + 1 + len("или") + 1
            out.append(q("D", "D_L_или_cpAL", dl, cp_al, "после или", "или", "finalizer", "L", FF))

        # E: FF-exclusive буквы
        if "E" in groups and not skip_cp:
            for L in LETTERS_RU:
                w2n = _w2_nocp()
                w1n = _w1_nocp()
                w1c = _w1_cp()
                n1c = len(w1c)

                # plain_cpAL — 22 буквы
                if L in E_FF_PLAIN_CPAL:
                    t_plain = f"{w1c} {L} {_w2_cp()}"
                    cp_plain = n1c + 2
                    out.append(q("E", f"E_{L}_plain_cpAL", t_plain, cp_plain, "после L", L, "letter", "L", FF, letter=L))

                # plain_nocp_chr — 5 букв (и,в дубли + а,б,у новые)
                if L in E_FF_NOCP:
                    t_plain_n = f"{w1n} {L} {w2n}"
                    out.append(q("E", f"E_{L}_plain_nocp_chr", t_plain_n, -1, "без cp", L, "letter", "N", FF, letter=L))

                # Lstar_cpAS — 2 буквы (в новая + к дубль)
                if L in E_FF_LSTAR:
                    t_Lstar = f"{w1c} {L}* {_w2_cp()}"
                    cp_Lstar = n1c + 3
                    out.append(q("E", f"E_{L}_Lstar_cpAS", t_Lstar, cp_Lstar, "после *", L, "letter", "L", FF, letter=L))

        return out

    # ══════════════════════════════════════════════════════════════════
    # RESEARCH BLOCK — перенос карты suffix-research (E_LAT/SD/SDL/SDL_REV)
    # ══════════════════════════════════════════════════════════════════

    def _research_anchors(self, seed: str) -> Tuple[List[str], List[int]]:
        """
        Research-mode preprocessing.

        Отличия от _preprocess (боевой матрицы):
          - geo НЕ стрипается с краёв — остаётся в строке как non-anchor токен
          - T_MARKERS / Q_MARKERS НЕ пропускают gap — становятся non-anchor токенами
          - atomic merge / PREP_MERGE применяются как обычно

        Anchor — токен который НЕ является T/Q/geo маркером (или склеенным предлогом
        с geo-словом). Gap'ы строятся только между парами соседних anchor'ов.
        Pattern вставляется сразу после левого anchor'а; всё что между левым anchor'ом
        и правым anchor'ом (T/Q/geo маркеры) сохраняет свои позиции в right_block.

        Returns:
            tokens         — список токенов (после atomic + PREP merge)
            anchor_indices — индексы anchor-токенов в tokens
        """
        s = seed.strip().lower()
        s = re.sub(r'^[^\w\s]+', '', s)
        s = re.sub(r'[^\w\s]+$', '', s)
        s = s.strip()

        words = s.split()
        if len(words) < 2:
            return [], []

        # Atomic + PREP merge (как в боевой матрице)
        tokens_with_flags = self._merge_tokens(words)
        tokens = [t for t, _ in tokens_with_flags]

        # Identify anchors: НЕ T_MARKER, НЕ Q_MARKER, НЕ geo
        # Для merged токенов проверяем все составляющие слова
        anchor_indices: List[int] = []
        for i, tok in enumerate(tokens):
            sub_words = tok.lower().split()
            first = sub_words[0]
            # T/Q-маркер по первому слову токена
            if first in T_MARKERS or first in Q_MARKERS:
                continue
            # geo — любое слово в токене
            if any(_is_geo_word(w) for w in sub_words):
                continue
            anchor_indices.append(i)

        return tokens, anchor_indices

    def _meaningful_cps(self, base: str) -> List[Tuple[int, str]]:
        """
        Возвращает meaningful cp-позиции для строки base:
        границы токенов (после/перед каждым пробелом/спецсимволом),
        0, len, и -1 (без cp). Зеркало _meaningful_cps из suffix_generator.

        Используется для SD-структур research-блока.
        """
        cps: List[Tuple[int, str]] = [(-1, "без cp")]
        cps.append((0, "cp=0 начало"))

        for i, ch in enumerate(base):
            if ch in " *-:":
                if i + 1 <= len(base):
                    cps.append((i + 1, f"cp={i+1} после '{ch}'"))
                cps.append((i, f"cp={i} перед '{ch}'"))

        cps.append((len(base), f"cp={len(base)} конец"))

        # Дедуп по позиции
        seen = {}
        for cp, note in cps:
            if cp not in seen:
                seen[cp] = note
        return [(cp, note) for cp, note in seen.items()]

    def _build_research_letter_structures(
        self, left_block: str, right_block: str, letter: str,
        results: List[InfixQuery], gap_n: int, w1_val: str, w2_val: str,
        struct_type: str, agents: tuple,
    ):
        """
        13 letter-structures (зеркало _build_letter_structures из суффикса).
        Используется и для русского E (если понадобится в research), и для E_LAT.

        Pattern вставляется как блок: `{left_block} {pattern} {right_block}`.
        cp вычисляется относительно `{left_block} {pattern}` — позиции в pattern.
        """
        s = left_block
        L = letter
        rs = right_block

        def _full(base: str) -> str:
            """Дополнить base правым блоком (если есть)."""
            return f"{base} {rs}".strip() if rs else base

        def add(base: str, cp: int, struct_name: str):
            full = _full(base)
            results.append(InfixQuery(
                query=full, gap_index=gap_n, w1=w1_val, w2=w2_val,
                group=struct_type, struct=f"{L}_{struct_name}",
                insert_val=L, insert_type="research_letter",
                orientation="N", cp=cp, cp_note=f"{struct_type}_{struct_name}",
                agents=agents, letter=L,
                is_new_research=True,
            ))

        # 1. plain
        q = f"{s} {L}"
        add(q, len(q), "plain")
        # 1b. plain_nocp
        add(q, -1, "plain_nocp")
        # 2. trail
        q = f"{s} {L} "
        add(q, len(q), "trail")
        # 5. sandwich
        q = f"{s} * {L} *"
        add(q, len(q), "sandwich")
        # wcB_cpMid
        q = f"{s} * {L}"
        add(q, len(s) + 3, "wcB_cpMid")
        # Lwc cp варианты
        q = f"{s} {L} *"
        add(q, len(s) + 1 + len(L) + 1, "Lwc_cpAL")
        add(q, len(s) + 1, "Lwc_cpBL")
        # col_B_trail
        q = f"{s} : {L} "
        add(q, len(q), "col_B_trail")
        # L_col
        q = f"{s} {L} :"
        add(q, len(q), "L_col")
        # hyp_B_trail
        q = f"{s} - {L} "
        add(q, len(q), "hyp_B_trail")
        # hyp_Lwc
        q = f"{s} - {L} *"
        add(q, len(q), "hyp_Lwc")
        # hyp_wcL
        q = f"{s} - * {L}"
        add(q, len(q), "hyp_wcL")
        # L_hyp
        q = f"{s} {L} -"
        add(q, len(q), "L_hyp")

    def _build_research_SD(
        self, left_block: str, right_block: str, D: str,
        results: List[InfixQuery], gap_n: int, w1_val: str, w2_val: str,
    ):
        """
        SD структуры — 31 sd_base × meaningful_cps. Зеркало suffix-research SD.
        Включая 3 «мусорные» по отчёту суффикса (dstar_nosp/paren_open/dot) —
        в инфиксе их поведение может отличаться, проверяем честно.
        """
        s = left_block
        rs = right_block

        sd_bases = [
            ("plain",        f"{s} {D}"),
            ("plain_nosp",   f"{s}{D}"),
            ("plain_trail",  f"{s} {D} "),
            ("wcL",          f"{s} * {D}"),
            ("wcL_nosp1",    f"{s}* {D}"),
            ("wcL_nosp2",    f"{s} *{D}"),
            ("wcR",          f"{s} {D} *"),
            ("wcR_nosp",     f"{s} {D}*"),
            ("wcR_S2star",   f"{s} {D}*"),
            ("wcR_trail",    f"{s} {D} * "),
            ("wcM",          f"* {s} {D}"),
            ("wcM_nosp1",    f"*{s} {D}"),
            ("wcM_nosp2",    f"* {s}{D}"),
            ("wcM_nosp3",    f"*{s}{D}"),
            ("wcLR",         f"* {s} {D} *"),
            ("wcLM",         f"* {s} * {D}"),
            ("wcMR",         f"{s} * {D} *"),
            ("wcLMR",        f"* {s} * {D} *"),
            ("dwcL",         f"** {s} {D}"),
            ("dwcM",         f"{s} ** {D}"),
            ("dwcR",         f"{s} {D} **"),
            ("hyp",          f"{s} - {D}"),
            ("hyp_wc",       f"{s} - {D} *"),
            ("hyp_nosp",     f"{s}-{D}"),
            ("hyp_nosp_wc",  f"{s}-{D}*"),
            ("col",          f"{s}: {D}"),
            ("col_nosp",     f"{s}:{D}"),
            ("col_wc",       f"{s}: {D} *"),
            ("dstar_nosp",   f"{s} {D}**"),
            ("paren_open",   f"{s} ({D}"),
            ("dot",          f"{s} {D}."),
        ]

        for class_name, base in sd_bases:
            for cp_pos, _cp_note in self._meaningful_cps(base):
                tag = "nocp" if cp_pos == -1 else f"cp{cp_pos}"
                full = f"{base} {rs}".strip() if rs else base
                # Один запрос на агента — парсер берёт agents[0] и роутит соответственно.
                for ag in ALL_AGENTS_RESEARCH:
                    results.append(InfixQuery(
                        query=full, gap_index=gap_n, w1=w1_val, w2=w2_val,
                        group="SD", struct=f"{D}_{class_name}_{tag}_{ag[:3]}",
                        insert_val=D, insert_type="research_digit",
                        orientation="N", cp=cp_pos, cp_note=f"SD_{class_name}_{tag}",
                        agents=(ag,),
                        is_new_research=True,
                    ))

    def _build_research_SDL(
        self, left_block: str, right_block: str, L: str, D: str,
        results: List[InfixQuery], gap_n: int, w1_val: str, w2_val: str,
    ):
        """
        SDL структуры — суффикс {буква}{цифра}, 5 cp × 2 базы (plain + wcR).
        Зеркало suffix-research SDL.
        """
        s = left_block
        rs = right_block

        # База 1: plain
        base = f"{s} {L} {D}"
        after_seed = len(s)
        after_letter = len(s) + 1 + 1
        after_letter_space = after_letter + 1
        end = len(base)

        for cp, tag in [
            (-1, "nocp"),
            (after_seed, f"cp{after_seed}"),
            (after_letter, f"cp{after_letter}"),
            (after_letter_space, f"cp{after_letter_space}"),
            (end, f"cp{end}"),
        ]:
            full = f"{base} {rs}".strip() if rs else base
            for ag in ALL_AGENTS_RESEARCH:
                results.append(InfixQuery(
                    query=full, gap_index=gap_n, w1=w1_val, w2=w2_val,
                    group="SDL", struct=f"{D}_{L}_plain_{tag}_{ag[:3]}",
                    insert_val=f"{L}_{D}", insert_type="research_digit_letter",
                    orientation="N", cp=cp, cp_note=f"SDL_plain_{tag}",
                    agents=(ag,), letter=L,
                    is_new_research=True,
                ))

        # База 2: wcR
        base_wc = f"{s} {L} {D} *"
        end_wc = len(base_wc)
        before_wc = len(base) + 1

        for cp, tag in [
            (-1, "nocp"),
            (after_letter, f"cp{after_letter}"),
            (after_letter_space, f"cp{after_letter_space}"),
            (before_wc, f"cp{before_wc}"),
            (end_wc, f"cp{end_wc}"),
        ]:
            full = f"{base_wc} {rs}".strip() if rs else base_wc
            for ag in ALL_AGENTS_RESEARCH:
                results.append(InfixQuery(
                    query=full, gap_index=gap_n, w1=w1_val, w2=w2_val,
                    group="SDL", struct=f"{D}_{L}_wcR_{tag}_{ag[:3]}",
                    insert_val=f"{L}_{D}", insert_type="research_digit_letter",
                    orientation="N", cp=cp, cp_note=f"SDL_wcR_{tag}",
                    agents=(ag,), letter=L,
                    is_new_research=True,
                ))

    def _build_research_SDL_REV(
        self, left_block: str, right_block: str, D: str, L: str,
        results: List[InfixQuery], gap_n: int, w1_val: str, w2_val: str,
    ):
        """
        SDL_REV структуры — суффикс {цифра}{буква}, паразитный суффикс (идея Gemini).
        5 cp × 2 базы. Зеркало suffix-research SDL_REV — единственная реально
        работающая research-структура в суффиксе по отчёту (закрыла ~99% эксклюзивов).
        """
        s = left_block
        rs = right_block

        # База 1: plain
        base = f"{s} {D} {L}"
        after_seed = len(s)
        after_digit = len(s) + 1 + 1
        after_digit_space = after_digit + 1
        end = len(base)

        for cp, tag in [
            (-1, "nocp"),
            (after_seed, f"cp{after_seed}"),
            (after_digit, f"cp{after_digit}"),
            (after_digit_space, f"cp{after_digit_space}"),
            (end, f"cp{end}"),
        ]:
            full = f"{base} {rs}".strip() if rs else base
            for ag in ALL_AGENTS_RESEARCH:
                results.append(InfixQuery(
                    query=full, gap_index=gap_n, w1=w1_val, w2=w2_val,
                    group="SDL_REV", struct=f"{D}_{L}_rev_plain_{tag}_{ag[:3]}",
                    insert_val=f"{D}_{L}", insert_type="research_digit_letter",
                    orientation="N", cp=cp, cp_note=f"SDL_REV_plain_{tag}",
                    agents=(ag,), letter=L,
                    is_new_research=True,
                ))

        # База 2: wcR
        base_wc = f"{s} {D} {L} *"
        end_wc = len(base_wc)
        before_wc = len(base) + 1

        for cp, tag in [
            (-1, "nocp"),
            (after_digit, f"cp{after_digit}"),
            (after_digit_space, f"cp{after_digit_space}"),
            (before_wc, f"cp{before_wc}"),
            (end_wc, f"cp{end_wc}"),
        ]:
            full = f"{base_wc} {rs}".strip() if rs else base_wc
            for ag in ALL_AGENTS_RESEARCH:
                results.append(InfixQuery(
                    query=full, gap_index=gap_n, w1=w1_val, w2=w2_val,
                    group="SDL_REV", struct=f"{D}_{L}_rev_wcR_{tag}_{ag[:3]}",
                    insert_val=f"{D}_{L}", insert_type="research_digit_letter",
                    orientation="N", cp=cp, cp_note=f"SDL_REV_wcR_{tag}",
                    agents=(ag,), letter=L,
                    is_new_research=True,
                ))

    def _append_battle_addon(self, seed: str, results: List[InfixQuery]):
        """
        Минимальная research-добавка к боевой матрице (FINAL v3).

        Источник: GAP-анализ 8 сидов (300 GAP'ов). Cost-weighted greedy set cover
        на (struct × agent × letter) с дедупликацией дублей между структурами.

        Результат: 14 уникальных unit'ов, 95 запросов на anchor-пару,
        покрывает 77/77 GAP'ов (chrome+firefox, без safari).

        SD-структуры (6 типов, все chrome кроме wcL_nosp2):
          - paren_open  chrome  `{s} ({D}`     +53 GAP'ов (главный универсал)
          - wcR_nosp    chrome  `{s} {D}*`     +1 эксклюзив
          - dwcL        chrome  `** {s} {D}`   +1 эксклюзив
          - hyp_wc      chrome  `{s}-{D} *`    +1 эксклюзив
          - wcL_nosp1   chrome  `{s}* {D}`     +1 эксклюзив
          - wcL_nosp2   firefox `{s} *{D}`     +1 эксклюзив

        SDL (2 буквы из 30 — только с, ц дали эксклюзивы):
          - с, ц        chrome  `{s} {D}{L}`   +3 GAP'а суммарно

        SDL_REV (1 буква — только е дала эксклюзивы):
          - е           chrome  `{D}{L} {s}`   +2 GAP'а

        E_LAT (5 букв из 26 — только a,m,o,p,s дали эксклюзивы):
          - a,m,o,p,s   chrome  `{s} {L} *`    +14 GAP'ов

        Итого: 6×10 + 2×10 + 1×10 + 5×1 = 95 запросов на anchor-пару.
        Это абсолютный минимум при котором нет потерь — каждый unit
        имеет хотя бы 1 эксклюзивный GAP на 8 сидах анализа.

        Цифры: полный перебор 0-9 (каждая имеет эксклюзив на каком-то сиде).
        """
        tokens, anchor_indices = self._research_anchors(seed)
        if len(anchor_indices) < 2:
            return

        CHR = ("chrome",)
        FF  = ("firefox",)

        # Буквы доказавшие эксклюзивы по 8 сидам + проверка на айфон 16
        SDL_LETTERS     = list("сц")        # 2 буквы
        SDL_REV_LETTERS = list("е")         # 1 буква
        ELAT_LETTERS    = list("ampsobre")  # 8 букв (добавлены b, r — olx/shop by/re store)

        for gap_n, (i_left, i_right) in enumerate(
            zip(anchor_indices[:-1], anchor_indices[1:])
        ):
            left_block  = " ".join(tokens[:i_left + 1])
            right_block = " ".join(tokens[i_left + 1:])
            w1_val = tokens[i_left]
            w2_val = tokens[i_right]
            s  = left_block
            rs = right_block

            def _full(base: str) -> str:
                return f"{base} {rs}".strip() if rs else base

            def emit(group, struct, base, cp, cp_note, agents,
                     insert_val, insert_type, letter=None, skip_rs=False):
                results.append(InfixQuery(
                    query=base if skip_rs else _full(base),
                    gap_index=gap_n, w1=w1_val, w2=w2_val,
                    group=group, struct=struct,
                    insert_val=insert_val, insert_type=insert_type,
                    orientation="N", cp=cp, cp_note=cp_note,
                    agents=agents, letter=letter,
                    is_new_research=True,
                ))

            # ── SD: 6 структур × 10 цифр ──────────────────────────────
            for D in DIGITS_SD:
                # 1. paren_open chrome — главный универсал (+53 GAP'ов)
                base = f"{s} ({D}"
                emit("SD", f"{D}_paren_open", base, len(base),
                     "SD_paren_open_end", CHR, D, "research_digit", skip_rs=True)

                # 2. wcR_nosp chrome (+1 эксклюзив)
                base = f"{s} {D}*"
                emit("SD", f"{D}_wcR_nosp", base, len(base),
                     "SD_wcR_nosp_end", CHR, D, "research_digit", skip_rs=True)

                # 3. dwcL chrome (+1 эксклюзив)
                base = f"** {s} {D}"
                emit("SD", f"{D}_dwcL", base, len(base),
                     "SD_dwcL_end", CHR, D, "research_digit", skip_rs=True)

                # 4. hyp_wc chrome (+1 эксклюзив)
                base = f"{s}-{D} *"
                emit("SD", f"{D}_hyp_wc", base, len(base),
                     "SD_hyp_wc_end", CHR, D, "research_digit", skip_rs=True)

                # 5. wcL_nosp1 chrome (+1 эксклюзив)
                base = f"{s}* {D}"
                emit("SD", f"{D}_wcL_nosp1", base, len(base),
                     "SD_wcL_nosp1_end", CHR, D, "research_digit", skip_rs=True)

                # 6. wcL_nosp2 firefox (+1 эксклюзив)
                base = f"{s} *{D}"
                emit("SD", f"{D}_wcL_nosp2", base, len(base),
                     "SD_wcL_nosp2_end", FF, D, "research_digit", skip_rs=True)

                # 7. plain_nosp chrome — `{s}{D}` (без пробела, даёт N-значные числа)
                base = f"{s}{D}"
                emit("SD", f"{D}_plain_nosp", base, len(base),
                     "SD_plain_nosp_end", CHR, D, "research_digit", skip_rs=True)

                # 8. dwcM firefox — `{s} ** {D}` (даёт 512, длинные числовые хвосты)
                base = f"{s} ** {D}"
                emit("SD", f"{D}_dwcM", base, len(base),
                     "SD_dwcM_end", FF, D, "research_digit", skip_rs=True)

            # ── SDL: 2 буквы × 10 цифр chrome ─────────────────────────
            for D in DIGITS_SD:
                for L in SDL_LETTERS:
                    base = f"{s} {D}{L}"
                    emit("SDL", f"{D}_{L}_plain", base, len(base),
                         "SDL_plain_end", CHR, D, "research_digit", letter=L, skip_rs=True)
                    cp_after_D = len(s) + 1 + len(str(D))
                    emit("SDL", f"{D}_{L}_plain_cpD", base, cp_after_D,
                         "SDL_plain_afterD", CHR, D, "research_digit", letter=L, skip_rs=True)
                    base_wc = f"{s} {D}{L}*"
                    emit("SDL", f"{D}_{L}_wcR", base_wc, len(base_wc),
                         "SDL_wcR_end", CHR, D, "research_digit", letter=L, skip_rs=True)

            # ── SDL_REV: 1 буква × 10 цифр chrome ─────────────────────
            for D in DIGITS_SD:
                for L in SDL_REV_LETTERS:
                    base = f"{D}{L} {s}"
                    emit("SDL_REV", f"{D}_{L}_rev", base, len(base),
                         "SDL_REV_end", CHR, D, "research_digit", letter=L, skip_rs=True)

            # ── E_LAT: 8 букв chrome, 3 структуры ─────────────────────
            for L in ELAT_LETTERS:
                base = f"{s} {L} *"
                cp_AL = len(s) + 1 + len(L) + 1
                emit("E_LAT", f"{L}_Lwc_cpAL", base, cp_AL,
                     "E_LAT_Lwc_cpAL", CHR, L, "research_letter", letter=L, skip_rs=True)
                base_plain = f"{s} {L}"
                emit("E_LAT", f"{L}_plain", base_plain, len(base_plain),
                     "E_LAT_plain", CHR, L, "research_letter", letter=L, skip_rs=True)
                base_hyp = f"{s}-{L} *"
                emit("E_LAT", f"{L}_hyp_wcL", base_hyp, len(s) + 1 + 1 + len(L) + 1,
                     "E_LAT_hyp_wcL", CHR, L, "research_letter", letter=L, skip_rs=True)

    # ════════════════════════════════════════════════════════════════════════════
    #  BATTLE ADDON v2 — собран на основе research-прогона 8 сидов (16 May 2026)
    # ════════════════════════════════════════════════════════════════════════════
    #
    #  Источник: greedy set cover на 8 сидах (4071 chrome-only kw universe).
    #  Объём: 186 запросов на anchor-пару (gap), покрытие ~75% chrome universe.
    #
    #  Состав на 1 gap:
    #    1) SDL plain chrome  : 10 букв × 10 цифр × 1 cp     = 100 запр
    #    2) E_LAT кириллица   : 28 букв × 1 cp               =  28 запр
    #    3) OTHER B_L предлоги: 6 слов × 1 cp                =   6 запр  (без 'с','в' — дубли E_LAT)
    #    4) OTHER C_L/D_L conn: 2 слова × 1 cp               =   2 запр  (без 'и' — дубль E_LAT)
    #    5) OTHER hyp_wcL lat : 10 латинских букв × 1 cp     =  10 запр
    #    6) SD chrome top-4   : 4 структ × 10 цифр × 1 cp    =  40 запр
    #                                                        ──────────
    #                                                          186 запр
    #
    #  Покрытие per-seed (chrome universe):
    #    доставка цветов        : 67.3%
    #    имплантация зубов      : 80.7%
    #    hp laserjet (полный)   : 77.7%
    #    купить айфон 16        : 51.4%  (слабее из-за латинских моделей)
    #    установка кондиционера : 85.3%
    #    доставка суши          : 76.5%
    #    удаление зуба мудрости : 93.3%
    #    аренда перфоратора     : 93.1%
    #    среднее                : ~78%
    #
    # ════════════════════════════════════════════════════════════════════════════

    # --- константы выбранных параметров (по greedy cover) ---
    _BATTLE_V2_SDL_LETTERS  = list("чнплфдберо")              # 10 букв SDL plain
    _BATTLE_V2_ELAT_LETTERS = list("абвгдежзиклмнопрстуфхцчшщэюя")  # 28 букв E_LAT cyr
    _BATTLE_V2_HYP_LAT      = list("wpfcsgvdmh")              # 10 латинских букв hyp_wcL
    _BATTLE_V2_BL_PREPS     = ["без", "от", "для", "на", "из", "под"]   # 6 (без 'с', 'в' — дубли с E_LAT)
    _BATTLE_V2_CL_DL_WORDS  = [("C_L", "как"), ("D_L", "или")]            # 2 (без 'и' — дубль с E_LAT)
    _BATTLE_V2_SD_STRUCTS   = ["wcLM", "wcM_nosp2", "dwcM", "wcR_S2star"]

    def _append_battle_addon_v2(self, seed: str, results: List[InfixQuery]):
        """
        BATTLE ADDON v2 — оптимизированная матрица 189 запросов/gap.
        Заменяет _append_battle_addon (v3). См. шапку секции выше.

        Все запросы помечены is_new_research=True, чтобы парсер маршрутизировал
        их через research_pool (~30 IP, sem=90), а не через 2 основных IP.

        Chrome only — safari и firefox отключены сознательно:
          - safari: нет на проде (только в research-блоке)
          - firefox: даёт <3% уникальных kw на этих 8 сидах

        Все cp выбраны по семантике (одна позиция курсора на структуру):
          - SDL plain: cp = after_letter (после {D}{L}) — топ по greedy
          - E_LAT cpAL: cp = после буквы и пробела
          - B_L/C_L/D_L cpAL: cp = после слова и пробела
          - hyp_wcL: cp = после `{seed}-{L} `
          - SD: cp_note различается по структуре, см. ниже
        """
        tokens, anchor_indices = self._research_anchors(seed)
        if len(anchor_indices) < 2:
            return

        CHR = ("chrome",)

        for gap_n, (i_left, i_right) in enumerate(
            zip(anchor_indices[:-1], anchor_indices[1:])
        ):
            left_block  = " ".join(tokens[:i_left + 1])
            right_block = " ".join(tokens[i_left + 1:])
            w1_val = tokens[i_left]
            w2_val = tokens[i_right]
            s  = left_block
            rs = right_block

            def _full(base: str) -> str:
                return f"{base} {rs}".strip() if rs else base

            def emit(group, struct, base, cp, cp_note,
                     insert_val, insert_type, letter=None, skip_rs=False):
                results.append(InfixQuery(
                    query=base if skip_rs else _full(base),
                    gap_index=gap_n, w1=w1_val, w2=w2_val,
                    group=group, struct=struct,
                    insert_val=insert_val, insert_type=insert_type,
                    orientation="N", cp=cp, cp_note=cp_note,
                    agents=CHR, letter=letter,
                    is_new_research=True,
                ))

            # ── 1. SDL plain chrome: 10 букв × 10 цифр × 1 cp = 100 запр ─────
            # Структура: `{s} {D}{L} {rest}` , cp = после {D}{L}
            for D in DIGITS_SD:
                for L in self._BATTLE_V2_SDL_LETTERS:
                    base = f"{s} {D}{L}"
                    # cp = len(s) + 1 (пробел) + len(D) + len(L) — сразу после буквы
                    cp = len(s) + 1 + len(D) + len(L)
                    emit("SDL", f"{D}_{L}_plain", base, cp,
                         "SDL_plain_after_letter", D, "research_digit",
                         letter=L, skip_rs=False)

            # ── 2. E_LAT кириллица: 28 букв × 1 cp = 28 запр ─────────────────
            # Структура: `{s} {L} {rest}` , cp = после {L} и пробела (cpAL)
            for L in self._BATTLE_V2_ELAT_LETTERS:
                base = f"{s} {L}"
                cp = len(s) + 1 + len(L) + 1  # cpAL = после буквы и пробела
                emit("OTHER", f"E_{L}_plain_cpAL", base, cp,
                     "E_LAT_cpAL", L, "research_letter",
                     letter=L, skip_rs=False)

            # ── 3. OTHER B_L (предлоги): 8 слов × 1 cp = 8 запр ──────────────
            # Структура: `{s} {word} {rest}` , cp = после слова и пробела
            for word in self._BATTLE_V2_BL_PREPS:
                base = f"{s} {word}"
                cp = len(s) + 1 + len(word) + 1
                emit("OTHER", f"B_L_{word}_cpAL", base, cp,
                     "B_L_cpAL", word, "connector_token",
                     letter=word, skip_rs=False)

            # ── 4. OTHER C_L/D_L (connector words): 3 слова × 1 cp = 3 запр ──
            for group_label, word in self._BATTLE_V2_CL_DL_WORDS:
                base = f"{s} {word}"
                cp = len(s) + 1 + len(word) + 1
                emit("OTHER", f"{group_label}_{word}_cpAL", base, cp,
                     f"{group_label}_cpAL", word, "connector_token",
                     letter=word, skip_rs=False)

            # ── 5. OTHER hyp_wcL латиница: 10 букв × 1 cp = 10 запр ──────────
            # Структура: `{s}-{L} *` (skip_rs — wildcard уже в base, rs не нужен)
            # cp = после `{s}-{L} ` (позиция перед wildcard)
            for L in self._BATTLE_V2_HYP_LAT:
                base = f"{s}-{L} *"
                cp = len(s) + 1 + len(L) + 1  # после hyphen+letter+space
                emit("OTHER", f"{L}_hyp_wcL", base, cp,
                     "hyp_wcL_after_letter", L, "research_letter",
                     letter=L, skip_rs=True)

            # ── 6. SD chrome top-4: 4 структуры × 10 цифр × 1 cp = 40 запр ───
            # Каждая SD-структура имеет свой шаблон. Воспроизводим точно как в research.
            for D in DIGITS_SD:
                # wcLM: `* {s} *{D}*`  — wildcard слева, в середине, справа от D
                # cp = после `* {s} *{D}` (перед последним *)
                base = f"* {s} *{D}*"
                cp = 2 + len(s) + 2 + len(D)  # "* " + s + " *" + D
                emit("SD", f"{D}_wcLM", base, cp,
                     "SD_wcLM", D, "research_digit", skip_rs=True)

                # wcM_nosp2: `{s} *{D}` (без пробела между * и D)
                base = f"{s} *{D}"
                cp = len(s) + 1 + 1 + len(D)  # s + " " + "*" + D
                emit("SD", f"{D}_wcM_nosp2", base, cp,
                     "SD_wcM_nosp2", D, "research_digit", skip_rs=True)

                # dwcM: `{s} ** {D}` (двойной wildcard в середине)
                base = f"{s} ** {D}"
                cp = len(s) + 1 + 2 + 1 + len(D)  # s + " " + "**" + " " + D
                emit("SD", f"{D}_dwcM", base, cp,
                     "SD_dwcM", D, "research_digit", skip_rs=True)

                # wcR_S2star: `{s} {D} *2*` (D плюс stars справа)
                base = f"{s} {D} *2*"
                cp = len(s) + 1 + len(D) + 1 + 3  # s + " " + D + " " + "*2*"
                emit("SD", f"{D}_wcR_S2star", base, cp,
                     "SD_wcR_S2star", D, "research_digit", skip_rs=True)


    def _append_research_block(self, seed: str, results: List[InfixQuery]):
        """
        Главная точка входа research-блока. Прогоняет E_LAT + SD + SDL + SDL_REV
        для каждой пары соседних anchor-токенов.

        Anchor-логика:
          - tokens строятся через _research_anchors (без geo-strip, T/Q/geo не skip'ают)
          - для каждой пары anchor[i]/anchor[i+1]:
              left_block  = " ".join(tokens[:anchor[i]+1])  — всё включая левый anchor
              right_block = " ".join(tokens[anchor[i]+1:])  — всё после левого anchor
              pattern вставляется между ними: `{left} {pattern} {right}`

        Если anchor'ов меньше двух — research пустой (нечего исследовать).
        """
        tokens, anchor_indices = self._research_anchors(seed)
        if len(anchor_indices) < 2:
            return

        for gap_n, (i_left, i_right) in enumerate(
            zip(anchor_indices[:-1], anchor_indices[1:])
        ):
            left_block = " ".join(tokens[:i_left + 1])
            right_block = " ".join(tokens[i_left + 1:])

            w1_val = tokens[i_left]
            w2_val = tokens[i_right]

            # E_LAT — Latin Letter Sweep, Chrome only
            for L in LETTERS_LAT:
                self._build_research_letter_structures(
                    left_block, right_block, L,
                    results, gap_n, w1_val, w2_val,
                    struct_type="E_LAT", agents=("chrome",),
                )

            # SD — Цифровой перебор, 3 агента
            for D in DIGITS_SD:
                self._build_research_SD(
                    left_block, right_block, D,
                    results, gap_n, w1_val, w2_val,
                )

            # SDL — Суффикс {буква}{цифра}, 3 агента
            for D in DIGITS_SD:
                for L in LETTERS_RU_FULL:
                    self._build_research_SDL(
                        left_block, right_block, L, D,
                        results, gap_n, w1_val, w2_val,
                    )

            # SDL_REV — Суффикс {цифра}{буква}, 3 агента
            for D in DIGITS_SD:
                for L in LETTERS_RU_FULL:
                    self._build_research_SDL_REV(
                        left_block, right_block, D, L,
                        results, gap_n, w1_val, w2_val,
                    )

    def summary(self, queries: List[InfixQuery]) -> dict:
        by_group = {}
        for g in ALL_GROUPS:
            gq = [q for q in queries if q.group == g]
            by_group[g] = {
                "total": len(gq),
                "chrome": sum(1 for q in gq if "chrome" in q.agents),
                "firefox": sum(1 for q in gq if "firefox" in q.agents),
            }
        gaps = sorted(set(q.gap_index for q in queries))
        by_gap = {}
        for gi in gaps:
            gq = [q for q in queries if q.gap_index == gi]
            by_gap[gi] = {"total": len(gq), "w1": gq[0].w1, "w2": gq[0].w2}
        return {
            "total_queries": len(queries),
            "chrome_queries": sum(1 for q in queries if "chrome" in q.agents),
            "firefox_queries": sum(1 for q in queries if "firefox" in q.agents),
            "gaps": len(gaps),
            "by_group": by_group,
            "by_gap": by_gap,
        }
