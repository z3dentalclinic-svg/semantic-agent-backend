"""
Suffix Generator EN v0.4 — английская карта суффиксного парсера (ИССЛЕДОВАТЕЛЬСКАЯ).

Все структуры включены: в английской версии сработают другие связки, чем в русской,
поэтому ни один отсев, сделанный на русских датасетах, сюда не перенесён.
После прогонов на английских GT-датасетах лишнее комментируется (не удаляется).

Самодостаточный файл: не импортирует suffix_generator.py и morph_generator.py,
pymorphy3 не нужен. Исходные RU-файлы не изменены — эта карта собрана по ним
и по истории suffix_generator.py в git.

Интерфейс тот же, что у SuffixGenerator (generate / summary / SuffixQuery).

────────────────────────────────────────────────────────────────────────
КАРТА (всё активно)
  Type A      38 символов × v1/v2/v3
              (в RU осталось 2 представителя кластеров `:` и `&`; исходные 38 —
               из версии 2026-03-08)
  Type A_num  цифры 0-9: "seed * 7" × v1/v2/v3 — ВСЕГДА, без флага include_numbers
  Type B      13 предлогов × v1/v2/v3 + trailing space для каждого
  Type C      6 вопросов × v1/v2/v3
  Type D      14 финализаторов × v1/v2/v3 (включая problems — в RU «неисправности»
              были убраны как мусор)
  Type E      22 буквенные структуры × 26 букв a–z:
                13 из текущей RU-карты
              + 7 удалённых в RU как «0 unique»: col_B, col_Lwc, col_wcL, hyp_B,
                Lwc_cpEnd, wcB_cpEnd, wcB_cpStar
              + 2 удалённых в RU как «92-94% мусор»: wcB_trail, Lwc_trail
  SD          числовая: 5 структур × 10 цифр × до 7 cp × chrome+firefox
  SDL         числовая+буква: 10 цифр × 26 букв × (plain + wcR) × 5 cp × chrome+firefox
              (SD/SDL — раскомментированный полный addon-блок из suffix_generator.py;
               минимальная матрица из 12 строк, отобранная по русским сидам, НЕ перенесена)
  TRG         символьные триггеры конца сида из morph_generator.py (в RU-морфологии
              включены по умолчанию, по lessons_trigger_experiments.md делались
              под английский и на EN не проверялись)

  MORPH       (v0.3) варианты, где ломается само слово сида, — из morph_generator.py.
              В lessons_trigger_experiments.md у всех стоит «EN: не тест.».
              Ломается по очереди каждое слово сида (в RU — первое существительное
              через pymorphy3; в английском такого определителя нет).
                brute         срезать последнюю букву + окончание      repair → repais
                sep           срезать конечные гласные + окончание     repair → repairs, service → serviced
                stem_cut      укоротить слово на 2 буквы               repair → repa
                typo          удвоить первую букву                     repair → rrepair
                lat2cyr       подменить букву на похожую кириллическую (зеркало cyr2lat)
                double_space  исходный сид, "* " → "*  ", cp=3
                cp_one        исходный сид, cp=1
                ds_it         исходный сид, параметр ds=it, cp=2
                ds_sh         (v0.4) исходный сид, параметр ds=sh (Shopping), cp=2
                client_yt     исходный сид, client=youtube, cp=2
              Окончания: s, es, ed, ing, er.
              Каждый вариант сида идёт через БАЗОВЫЙ НАБОР:
                буквы      22 структуры × 26 букв        (тип M_E)
                звёздочки и пробелы  8 wildcard × v1/v2/v3   (тип M_A)
                цифры      "v * 7" × v1/v2/v3 + "v 7" с cp и без  (тип M_num)
              Варианты sep дополнительно идут в родном формате SEP (тип M_SEP):
                "{вариант}  {буква} {слово}", двойной пробел, cp сразу после варианта;
                слово — пусто или предлог/вопрос/финализатор без звёздочки.

  ЭКСПЕРИМЕНТ (v0.4) — блок по итогам ресерча и консилиума 05.12.2026, флаг include_experiments.
              Только на исходном сиде, найденные ключи не перепарсиваются.
                X_PQ    простой перебор "seed a"…"seed z" и "seed " с параметром pq=сид
                        (pq = «предыдущий запрос»), агент firefox, без cp — 27 запросов
                X_ZP    пустой q + pq=сид, client=gws-wiz-serp, cp=0 — 1 запрос
                        (связанные формулировки без ввода; тренды дня парсер помечает и в ключи не кладёт)
                X_YEAR  "seed 202" — год без последней цифры (берётся от текущего года),
                        cp в конце и без cp
                X_JOIN  слова сида через "+" и через "_" (для сида из 2+ слов)
              Биграммы (X_BG, "seed xy") строит парсер: вторая буква только там,
              где первая вернула полный лимит клиента.

ЧТО АДАПТИРОВАНО
  • Type B/C/D, наборы Q/T/PREP — английские слова
  • Алфавит a–z в Type E, SDL, TRG
  • Self-match по лемме (pymorphy3) → по основе слова (Snowball-стеммер,
    при отсутствии nltk — простое правило множественного числа)
  • S-маркер (pymorphy3 + русские суффиксы) → английские отглагольные суффиксы
  • SD: cp «после первого слова» считается по длине первого слова сида.
    В RU-блоке там стояли фиксированные 8 и 9.
  • В триггерах: № → #, русские предлоги → английские

ЧТО НЕ ПЕРЕНЕСЕНО И ПОЧЕМУ
  • cp-вариант v4 — в исходном коде у него тот же cp, что у v3 (конец сида),
    то есть это тот же самый запрос второй раз
  • Кластеры A_ua / A_ru и параметр region=ua/ru — заменены полным набором символов
  • 12 падежей через pymorphy3 — русская морфология
    (в английском их роль играют предлоги of/to/by/at/about в Type B и варианты sep)
  • Infix-триггеры и dense contact — вставка внутрь сида, территория инфикса
  • Type A v2 морф-карты (символ ПЕРЕД сидом) — территория префикса
  • Все skip-списки — собраны на русских датасетах; для EN пустые
  • Широкий research-блок 2026-05-06 (31 SD-структура, SDL «буква цифра»,
    агент safari) — в текущем suffix_generator.py его нет, остался только в git

Правило L6+ (сид из 6+ слов: только символы v1 + SD/SDL) оставлено как в RU.
"""

import datetime
from typing import List, Dict, Tuple, Set, Optional
from dataclasses import dataclass, field

try:
    from nltk.stem.snowball import SnowballStemmer
    _STEMMER = SnowballStemmer("english")
except Exception:  # nltk недоступен — работает простое правило ниже
    _STEMMER = None


# GENERATOR_BUILD = "suffix_en_0.3"
GENERATOR_BUILD = "suffix_en_0.4"


# ══════════════════════════════════════════════
# SUFFIX DEFINITIONS (English)
# ══════════════════════════════════════════════

SUFFIXES_EN = {
    # Type A: Symbols & wildcards — КАЛИБРОВОЧНЫЙ НАБОР (38 шт).
    # В RU-карте после замеров осталось 2 представителя кластеров (`:` и `&`):
    # все 16 «UA»-символов давали одинаковый результат, как и 22 «RU»-символа.
    # Для gl=us кластеры не измерялись, поэтому здесь исходные 38 символов.
    # После прогона на 4-5 датасетах — оставить по одному представителю на кластер.
    # v1+v2+v3 (в RU для Type A v3 был убран как «0-3 unique»).
    "A": [
        # ── Wildcards ──
        {"val": "*",       "label": "wildcard"},
        {"val": " *",      "label": "double_space"},
        {"val": "  *",     "label": "triple_space"},
        {"val": "* *",     "label": "double_wildcard"},
        {"val": "* * *",   "label": "triple_wildcard"},
        {"val": "* * * *", "label": "quad_space"},
        {"val": "**",      "label": "double_asterisk"},
        {"val": "***",     "label": "triple_asterisk"},
        # ── Punctuation ──
        {"val": "-",  "label": "hyphen"},
        {"val": ".",  "label": "dot"},
        {"val": "/",  "label": "slash"},
        {"val": ":",  "label": "colon"},
        {"val": "_",  "label": "underscore"},
        {"val": ",",  "label": "comma"},
        {"val": "?",  "label": "question_mark"},
        {"val": "'",  "label": "apostrophe"},
        {"val": "(",  "label": "lparen"},
        {"val": ")",  "label": "rparen"},
        {"val": "+",  "label": "plus"},
        {"val": "@",  "label": "at"},
        {"val": "%",  "label": "percent"},
        {"val": "$",  "label": "dollar"},
        {"val": '"',  "label": "quote"},
        {"val": "&",  "label": "ampersand"},
        {"val": "!",  "label": "exclamation"},
        {"val": "#",  "label": "hash"},
        {"val": "=",  "label": "equal"},
        {"val": "~",  "label": "tilde"},
        {"val": "|",  "label": "pipe"},
        {"val": "\\", "label": "backslash"},
        {"val": ";",  "label": "semicolon"},
        {"val": "[",  "label": "lbracket"},
        {"val": "]",  "label": "rbracket"},
        {"val": "{",  "label": "lbrace"},
        {"val": "}",  "label": "rbrace"},
        {"val": "<",  "label": "less"},
        {"val": ">",  "label": "greater"},
        {"val": "^",  "label": "caret"},
    ],

    # Type B: Prepositions. v1+v2+v3 (+ trail)
    # Первые 7 — соответствия русским в/на/для/с/от/под/без.
    # of/to/by/at/about — то, что в русском выражается падежом.
    # near — английский гео-триггер ("near me").
    "B": [
        {"val": "in *",      "label": "prep_in"},        # в
        {"val": "on *",      "label": "prep_on"},        # на
        {"val": "for *",     "label": "prep_for"},       # для
        {"val": "with *",    "label": "prep_with"},      # с
        {"val": "from *",    "label": "prep_from"},      # от / из
        {"val": "under *",   "label": "prep_under"},     # под
        {"val": "without *", "label": "prep_without"},   # без
        {"val": "of *",      "label": "prep_of"},        # род. падеж
        {"val": "to *",      "label": "prep_to"},        # дат. падеж
        {"val": "by *",      "label": "prep_by"},        # твор. падеж
        {"val": "at *",      "label": "prep_at"},        # предл. падеж
        {"val": "about *",   "label": "prep_about"},     # предл. падеж
        {"val": "near *",    "label": "prep_near"},
    ],

    # Type C: Questions. v1+v2+v3
    "C": [
        {"val": "how *",      "label": "q_how"},       # как
        {"val": "which *",    "label": "q_which"},     # какой
        {"val": "what *",     "label": "q_what"},      # какой / что
        {"val": "where *",    "label": "q_where"},     # где
        {"val": "how much *", "label": "q_how_much"},  # сколько
        {"val": "why *",      "label": "q_why"},       # почему
    ],

    # Type D: Finalizers. v1+v2+v3
    "D": [
        {"val": "buy *",          "label": "fin_buy"},           # купить
        {"val": "price *",        "label": "fin_price"},         # цена (товар)
        {"val": "cost *",         "label": "fin_cost"},          # цена (услуга)
        {"val": "reviews *",      "label": "fin_reviews"},       # отзывы
        {"val": "review *",       "label": "fin_review"},        # обзор
        {"val": "comparison *",   "label": "fin_comparison"},    # сравнение
        {"val": "specs *",        "label": "fin_specs"},         # характеристики
        {"val": "alternatives *", "label": "fin_alternatives"},  # аналоги
        {"val": "or *",           "label": "fin_or"},            # или
        {"val": "and *",          "label": "fin_and"},           # и
        {"val": "vs *",           "label": "fin_vs"},            # vs
        {"val": "instead of *",   "label": "fin_instead_of"},    # вместо
        {"val": "forum *",        "label": "fin_forum"},         # форум
        {"val": "problems *",     "label": "fin_problems"},      # неисправности (в RU убрано как мусор)
    ],

    # Numeric: "seed * 7". Всегда priority 1, всегда включено.
    "A_num": [
        {"val": f"* {i}", "label": f"num_{i}"} for i in range(10)
    ],
}


# ══════════════════════════════════════════════
# MARKER WORD SETS (for Q, T, P detection)
# ══════════════════════════════════════════════

Q_WORDS_EN = {"how", "what", "which", "where", "why", "when", "who", "whose", "whom"}

T_ROOTS_EN = {"buy", "buying", "purchase", "order",
              "price", "prices", "pricing",
              "cost", "costs",
              "cheap", "cheapest", "affordable",
              "discount", "sale", "deal", "deals"}

PREP_SET_EN = {"in", "on", "at", "for", "with", "from", "to", "of", "by",
               "near", "under", "over", "without", "about", "after", "before",
               "between", "through", "into", "during", "around", "via", "per"}

# ══════════════════════════════════════════════
# LETTER SWEEP — a–z, 26 букв, ничего не убрано (нет данных для отсева).
# Порядок — по частоте первых букв английских слов (приближение, не замер):
# частые идут первыми, чтобы Novelty Threshold срабатывал на хвосте.
# Пересортировать по результатам первых прогонов.
# ══════════════════════════════════════════════
LETTER_SWEEP_EN = list("scpdbramtfiehgluwonvjkqyzx")

# SDL addon — полный алфавит в обычном порядке
SDL_LETTERS_EN = list("abcdefghijklmnopqrstuvwxyz")


# ══════════════════════════════════════════════
# MORPH — варианты, где ломается слово сида (из morph_generator.py)
# ══════════════════════════════════════════════

# Окончания для brute и sep (в RU: и, а, е, у, ы, ом, ей, о, ю / а, у, е, ы, и, ов, ом)
MORPH_ENDINGS_EN = ["s", "es", "ed", "ing", "er"]

# Конечные гласные, которые срезает sep (в RU: аеёиоуыэюя). y на конце слова — гласная.
MORPH_VOWELS_EN = "aeiouy"

# Зеркало таблицы CYR2LAT из morph_generator.py: латинская буква → похожая кириллическая
LAT2CYR = {"a": "а", "e": "е", "o": "о", "p": "р", "c": "с", "y": "у", "x": "х"}

# Wildcard-подмножество Type A для базового набора («звёздочки и пробелы»)
WILDCARD_LABELS_EN = {"wildcard", "double_space", "triple_space", "double_wildcard",
                      "triple_wildcard", "quad_space", "double_asterisk", "triple_asterisk"}

# Варианты на уровне запроса, исходный сид: (kind, cp, двойной пробел, client, extra params, agents)
MORPH_REQUEST_LEVEL = [
    ("double_space", 3, True,  None,      None,         ("chrome", "firefox")),
    ("cp_one",       1, False, None,      None,         ("chrome", "firefox")),
    ("ds_it",        2, False, None,      {"ds": "it"}, ("chrome", "firefox")),
    ("ds_sh",        2, False, None,      {"ds": "sh"}, ("chrome", "firefox")),   # v0.4: Shopping
    ("client_yt",    2, False, "youtube", None,         ("chrome",)),
]


# ══════════════════════════════════════════════
# PRIORITY MATRIX (без изменений относительно RU)
# ══════════════════════════════════════════════

PRIORITY_MATRIX = {
    "Q":       {"A": 1, "B": 1, "C": 2, "D": 2},
    "T":       {"A": 1, "B": 1, "C": 2, "D": 1},
    "S":       {"A": 1, "B": 1, "C": 1, "D": 1},
    "L1":      {"A": 1, "B": 1, "C": 1, "D": 1},
    "L2":      {"A": 1, "B": 1, "C": 1, "D": 1},
    "L3":      {"A": 1, "B": 1, "C": 2, "D": 1},
    "L4":      {"A": 1, "B": 2, "C": 2, "D": 2},
    "L5+":     {"A": 1, "B": 2, "C": 2, "D": 2},
    "P":       {"A": 1, "B": 1, "C": 1, "D": 1},
    "DEFAULT": {"A": 1, "B": 1, "C": 1, "D": 1},
}


# ══════════════════════════════════════════════
# Skip-списки для EN — ПУСТЫЕ до калибровки на английских датасетах.
# Формат лейблов тот же: "{label}_{vN}", например "prep_in_v3".
# ══════════════════════════════════════════════
FF_BCD_SKIP_VARIANTS_EN: set = set()
CHROME_BCD_SKIP_EN: set = set()


# ══════════════════════════════════════════════
# S-marker: английские отглагольные суффиксы (услуга/действие).
# installation, cleaning, replacement, maintenance.
# Ограничение: нулевая деривация (repair, service, rental) без словаря
# не определяется — такие сиды S-маркер не получат.
# На состав отправляемых запросов при echelon=0 маркер не влияет,
# только на приоритет в трейсе.
# ══════════════════════════════════════════════
_DEVERBAL_SUFFIXES_EN = ("ation", "ition", "sion", "ment", "ance", "ence", "ing")
_DEVERBAL_MIN_STEM = 3


def _stem(word: str) -> str:
    """Основа английского слова для self-match (prices→price, buying→buy)."""
    w = word.lower()
    if w.endswith("'s"):
        w = w[:-2]
    if _STEMMER is not None:
        return _STEMMER.stem(w)
    # fallback: только множественное число
    if len(w) > 4 and w.endswith("ies"):
        return w[:-3] + "y"
    if len(w) > 4 and w.endswith(("ses", "xes", "zes", "ches", "shes")):
        return w[:-2]
    if len(w) > 3 and w.endswith("s") and not w.endswith("ss"):
        return w[:-1]
    return w


_T_STEMS_EN = {_stem(w) for w in T_ROOTS_EN}


@dataclass
class SeedAnalysis:
    """Result of seed marker detection (поля идентичны RU-версии)"""
    seed: str
    words: List[str]
    word_count: int
    markers: Dict[str, bool] = field(default_factory=dict)
    q_words_found: List[str] = field(default_factory=list)
    t_words_found: List[str] = field(default_factory=list)
    s_words_found: List[str] = field(default_factory=list)
    p_words_found: List[str] = field(default_factory=list)
    l_level: str = "L1"


@dataclass
class SuffixQuery:
    """Single generated query with metadata (поля идентичны RU-версии)"""
    query: str
    suffix_val: str
    suffix_label: str
    suffix_type: str  # A, A_num, B, C, D, E, SD, SDL, TRG, M_E, M_A, M_num, M_SEP, X_PQ, X_ZP, X_YEAR, X_JOIN (v0.4)
    priority: int     # 1 or 2 (0 = blocked)
    markers: List[str]
    blocked_by: Optional[str] = None   # If self-matched, reason
    cp_override: Optional[int] = None  # explicit cursor position; None = auto (len(query))
    variant: Optional[str] = None      # v1/v2/v3 / имя структуры
    is_new_research: bool = False       # True → addon SD/SDL, маршрутизируется по agents
    agents: tuple = ("chrome", "firefox")  # агенты для этого запроса
    # v0.3 — морф-блок
    seed_variant: str = ""                  # какой вариант сида: brute_s_w1, sep_ing_w2, typo_w1 … ("" — исходный сид)
    morph_kind: str = ""                    # brute / sep / stem_cut / typo / lat2cyr / double_space / cp_one / ds_it / ds_sh / client_yt
    client_override: Optional[str] = None   # другой client= вместо chrome/firefox (client_yt)
    extra_params: Optional[dict] = None     # доп. параметры запроса (ds_it)


class SuffixGeneratorEN:
    """
    Generates suffix queries for an English seed: marker detection + priority matrix.
    """

    def __init__(self, lang: str = "en"):
        self.lang = lang
        self.morph = None            # pymorphy3 для английского не используется
        self.suffixes = SUFFIXES_EN

    # ── Seed analysis ────────────────────────────────────────────────────

    def _is_t_word(self, word: str) -> bool:
        return word in T_ROOTS_EN or _stem(word) in _T_STEMS_EN

    def analyze_seed(self, seed: str) -> SeedAnalysis:
        """Detect all markers in the seed"""
        seed_lower = seed.lower().strip()
        words = seed_lower.split()
        analysis = SeedAnalysis(
            seed=seed_lower,
            words=words,
            word_count=len(words),
        )

        # ── L-marker (length) ──
        if len(words) >= 6:
            analysis.l_level = "L6+"
        elif len(words) >= 5:
            analysis.l_level = "L5+"
        elif len(words) == 4:
            analysis.l_level = "L4"
        elif len(words) == 3:
            analysis.l_level = "L3"
        elif len(words) == 2:
            analysis.l_level = "L2"
        else:
            analysis.l_level = "L1"

        # ── Q-marker (question words) ──
        for w in words:
            if w in Q_WORDS_EN:
                analysis.q_words_found.append(w)
        analysis.markers["Q"] = len(analysis.q_words_found) > 0

        # ── T-marker (transaction words) ──
        for w in words:
            if self._is_t_word(w):
                analysis.t_words_found.append(w)
        analysis.markers["T"] = len(analysis.t_words_found) > 0

        # ── P-marker (prepositions in seed) ──
        for w in words:
            if w in PREP_SET_EN:
                analysis.p_words_found.append(w)
        analysis.markers["P"] = len(analysis.p_words_found) > 0

        # ── S-marker (service/deverbal nouns) ──
        for w in words:
            if w in PREP_SET_EN or w in Q_WORDS_EN:
                continue  # skip function words
            if self._is_service_word(w):
                analysis.s_words_found.append(w)
        analysis.markers["S"] = len(analysis.s_words_found) > 0

        return analysis

    def _is_service_word(self, word: str) -> bool:
        """
        Action/service noun по отглагольному суффиксу.
        installation, cleaning, replacement, maintenance → True
        iphone, london, repair → False (repair — нулевая деривация, см. выше)
        """
        w = word.lower()
        if not w.isalpha():
            return False
        if w.endswith("s") and not w.endswith("ss"):
            w = w[:-1]  # installations → installation
        for suf in _DEVERBAL_SUFFIXES_EN:
            if w.endswith(suf) and len(w) - len(suf) >= _DEVERBAL_MIN_STEM:
                return True
        return False

    # ── CP variants ──────────────────────────────────────────────────────

    @staticmethod
    def _expand_cp_variants(seed_lower: str, suffix_val: str, suffix_label: str,
                            priority: int, markers: List[str], stype: str = "A") -> List[SuffixQuery]:
        """
        Generate cp variants for suffix queries (формулы 1:1 с RU expand_type_a).
        v1: cp = конец строки (после символа)
        v2: cp = перед символом
        v3: cp = на месте пробела между сидом и символом (= конец сида)

        Все типы: v1 + v2 + v3.
        v4 из версии 2026-03-08 не восстановлен: его cp совпадал с v3.
        """
        base = f"{seed_lower} {suffix_val}"
        seed_end = len(seed_lower)           # позиция конца сида = позиция пробела
        sym_start = seed_end + 1             # позиция начала символа
        sym_end = len(base)                  # конец строки

        variants = [
            (base, sym_end,   "v1"),
            (base, sym_start, "v2"),
            (base, seed_end,  "v3"),
        ]

        out = []
        for q, cp, vname in variants:
            out.append(SuffixQuery(
                query=q,
                suffix_val=suffix_val,
                suffix_label=f"{suffix_label}_{vname}",
                suffix_type=stype,
                priority=priority,
                markers=list(markers),
                cp_override=cp,
                variant=vname,
            ))
        return out

    # ── Main ─────────────────────────────────────────────────────────────

    def generate(self, seed: str, include_numbers: bool = False, include_letters: bool = True,
                 region: str = "us", include_triggers: bool = True,
                 include_morph: bool = True, include_base: bool = True,
                 include_experiments: bool = True
                 ) -> Tuple[SeedAnalysis, List[SuffixQuery]]:
        """
        Main method: analyze seed → generate suffix queries with priorities.
        Returns (analysis, queries).

        Args:
            include_numbers: принимается для совместимости сигнатуры, не используется —
                    числовые структуры (A_num, SD, SDL) в EN-карте включены всегда.
            include_letters: буквенный перебор Type E (22 структуры × 26 букв).
            region: принимается для совместимости сигнатуры, не используется
                    (кластеров символов по регионам в EN-карте нет).
            include_triggers: блок TRIGGERS из морф-карты (~1580 запросов). По умолчанию включён.
            include_morph: блок MORPH — варианты со сломанным словом сида. По умолчанию включён.
            include_base: всё остальное (A, A_num, B, C, D, E, SD, SDL, TRG). False — только MORPH,
                    чтобы прогнать морф-блок отдельным проходом.
            include_experiments: (v0.4) блок ЭКСПЕРИМЕНТ — X_PQ, X_ZP, X_YEAR, X_JOIN (36 запросов
                    на сид из 2+ слов). Работает только вместе с include_base.
        """
        analysis = self.analyze_seed(seed)
        seed_lower = seed.lower().strip()
        is_l6 = analysis.l_level == "L6+"

        results: List[SuffixQuery] = []

        # Collect active markers for matrix lookup
        active_markers = []
        if analysis.markers.get("Q"):
            active_markers.append("Q")
        if analysis.markers.get("T"):
            active_markers.append("T")
        if analysis.markers.get("S"):
            active_markers.append("S")
        # P-marker excluded from priority calc — only used for self-match

        l_key = analysis.l_level
        if l_key in ("L5+", "L6+"):
            l_matrix_key = "L5+"
        elif l_key in PRIORITY_MATRIX:
            l_matrix_key = l_key
        else:
            l_matrix_key = "DEFAULT"
        active_markers.append(l_matrix_key)

        # Seed words and stems for self-match
        seed_words = set(analysis.words)
        seed_stems = {_stem(w) for w in analysis.words}

        if is_l6:
            # L6+: только символы, v1 (cp не задан → парсер ставит конец строки)
            for s in self.suffixes["A"]:
                q = f"{seed_lower} {s['val']}".strip()
                results.append(SuffixQuery(
                    query=q, suffix_val=s["val"], suffix_label=s["label"],
                    suffix_type="A", priority=1, markers=[analysis.l_level],
                ))
        else:
            # ── Type A ──
            a_priority = self._calc_priority("A", active_markers)
            for s in self.suffixes["A"]:
                results.extend(self._expand_cp_variants(
                    seed_lower, s["val"], s["label"], a_priority, active_markers, stype="A"))

            # ── Types B, C, D ──
            last_word_is_t = self._is_t_word(analysis.words[-1]) if analysis.words else False
            for stype in ["B", "C", "D"]:
                priority = self._calc_priority(stype, active_markers)

                for s in self.suffixes[stype]:
                    suffix_val = s["val"]
                    suffix_label = s["label"]

                    # ── Self-Match Check ──
                    blocked = self._check_self_match(suffix_val, seed_words, seed_stems, analysis)
                    if blocked:
                        results.append(SuffixQuery(
                            query=f"{seed_lower} {suffix_val}".strip(),
                            suffix_val=suffix_val,
                            suffix_label=suffix_label,
                            suffix_type=stype,
                            priority=0,  # 0 = blocked
                            markers=list(active_markers),
                            blocked_by=blocked,
                        ))
                        continue

                    results.extend(self._expand_cp_variants(
                        seed_lower, suffix_val, suffix_label, priority, active_markers, stype=stype))

                    # Type B trailing space variant — "seed in " (без wildcard)
                    if stype == "B" and not last_word_is_t:
                        prep = suffix_val.replace(" *", "")
                        trail_q = f"{seed_lower} {prep} "
                        results.append(SuffixQuery(
                            query=trail_q,
                            suffix_val=prep,
                            suffix_label=f"{suffix_label}_trail",
                            suffix_type="B",
                            priority=priority,
                            markers=list(active_markers),
                            cp_override=len(trail_q),
                            variant="trail",
                        ))

            # ── Numeric suffixes: "seed * 7" — всегда (в RU только при include_numbers
            #    или цифре в сиде) ──
            for s in self.suffixes["A_num"]:
                results.extend(self._expand_cp_variants(
                    seed_lower, s["val"], s["label"], 1, active_markers, stype="A_num"))

            # ── Letter sweep (type E) — 22 structures × 26 letters ──
            if include_letters:
                for letter in LETTER_SWEEP_EN:
                    results.extend(self._build_letter_structures(seed_lower, letter))

        # ── Числовые SD/SDL — для всех уровней, включая L6+ ──
        results.extend(self._build_addon(seed_lower, analysis.words))

        # ── Triggers ──
        if include_triggers and not is_l6:
            results.extend(self._build_trigger_queries(seed_lower))

        # ── include_base=False: оставить только заблокированные (для трейса) и MORPH ──
        if not include_base:
            results = [r for r in results if r.priority == 0]

        # ── MORPH — как и в RU, не для L6+ ──
        if include_morph and not is_l6:
            results.extend(self._build_morph(seed_lower, analysis.words))

        # ── ЭКСПЕРИМЕНТ (v0.4) — как и триггеры, не для L6+ ──
        # Только вместе с базовой картой: проход «только MORPH» (include_base=False) остаётся только MORPH.
        if include_experiments and include_base and not is_l6:
            results.extend(self._build_experiments(seed_lower, analysis.words))

        return analysis, results

    # ── ЭКСПЕРИМЕНТ (v0.4): pq, пустой запрос, год без цифры, склейка слов ──

    @staticmethod
    def _build_experiments(seed_lower: str, words: List[str]) -> List[SuffixQuery]:
        """
        Только исходный сид. Ни один запрос не строится из найденных ключей.
          X_PQ    "seed a"…"seed z", "seed " + pq=сид; firefox, cp не отправляется
                  (те же строки и тот же cp, что у простого перебора, — разница только в pq)
          X_ZP    q пустой + pq=сид; client=gws-wiz-serp, cp=0
          X_YEAR  "seed 202"; cp в конце и без cp; chrome + firefox
          X_JOIN  "word1+word2", "word1_word2"; cp в конце; chrome + firefox
        """
        out: List[SuffixQuery] = []
        pq = {"pq": seed_lower}

        for ch in list(LETTER_SWEEP_EN) + [""]:
            q = f"{seed_lower} {ch}"
            out.append(SuffixQuery(
                query=q, suffix_val=ch or " ", suffix_label=f"pq_{ch or 'space'}",
                suffix_type="X_PQ", priority=1, markers=["experiment", "pq"],
                cp_override=-1, variant="pq_letter" if ch else "pq_space",
                agents=("firefox",), extra_params=dict(pq),
            ))

        out.append(SuffixQuery(
            query="", suffix_val="", suffix_label="zero_prefix_pq",
            suffix_type="X_ZP", priority=1, markers=["experiment", "zero_prefix"],
            cp_override=0, variant="zero_prefix",
            agents=("chrome",), client_override="gws-wiz-serp",
            extra_params={"pq": seed_lower, "xssi": "t"},
        ))

        year_head = str(datetime.date.today().year)[:3]      # 2026 → "202"
        q = f"{seed_lower} {year_head}"
        for cp, tag in ((len(q), "cp"), (-1, "nocp")):
            out.append(SuffixQuery(
                query=q, suffix_val=year_head, suffix_label=f"year_{year_head}_{tag}",
                suffix_type="X_YEAR", priority=1, markers=["experiment", "year"],
                cp_override=cp, variant="year_prefix",
            ))

        if len(words) >= 2:
            for sym, name in (("+", "plus"), ("_", "underscore")):
                q = sym.join(words)
                out.append(SuffixQuery(
                    query=q, suffix_val=sym, suffix_label=f"join_{name}",
                    suffix_type="X_JOIN", priority=1, markers=["experiment", "join"],
                    cp_override=len(q), variant=f"join_{name}",
                ))
        return out

    # ── Числовые структуры SD / SDL ──────────────────────────────────────

    @staticmethod
    def _build_addon(seed_lower: str, words: List[str]) -> List[SuffixQuery]:
        """
        Числовые структуры — раскомментированный полный ADDON-БЛОК из suffix_generator.py
        (в RU он закомментирован и заменён минимальной матрицей из 12 строк).

        SD  — сид + цифра:        5 структур × 10 цифр × до 7 cp × chrome+firefox
        SDL — сид + цифра + буква: 10 цифр × 26 букв × (plain + wcR) × 5 cp × chrome+firefox

        Отличия от RU-блока:
          - алфавит a–z;
          - cp «после первого слова» = длина первого слова сида (в RU — фиксированные 8 и 9);
          - совпавшие cp одной строки не дублируются (сид из одного слова).
        """
        out: List[SuffixQuery] = []
        DIGITS = [str(i) for i in range(10)]
        AGENTS = ("chrome", "firefox")

        # Опорные cp-позиции (цифра — 1 символ)
        _W1_END = len(words[0]) if words else len(seed_lower)   # после первого слова сида
        _W1_SP  = _W1_END + 1                                   # после первого слова + пробел
        _S_END  = len(seed_lower)        # после полного сида
        _S_SP   = len(seed_lower) + 1    # после сида + пробел
        _D_END  = len(seed_lower) + 2    # после сида + пробел + цифра
        _D_SP   = len(seed_lower) + 3    # после сида + пробел + цифра + пробел

        def _uniq(cps: List[int], q: str) -> List[int]:
            seen: List[int] = []
            for c in cps:
                if c <= len(q) and c not in seen:
                    seen.append(c)
            return seen

        # ── SD ──
        # plain:       [-1, 0, W1_END, W1_SP, S_END, S_SP, end]
        # dwcL:        те же позиции +3 (за "** ")
        # dstar_nosp:  как plain
        # wcR_trail:   как plain
        # plain_nosp:  без S_SP (нет пробела перед цифрой)
        def _sd_cps(q: str, offset: int = 0, has_seed_sp: bool = True) -> List[int]:
            cps = [-1, 0, _W1_END + offset, _W1_SP + offset, _S_END + offset]
            if has_seed_sp:
                cps.append(_S_SP + offset)
            cps.append(len(q))
            return _uniq(cps, q)

        _SD_SPECS = [
            ("plain",      lambda s, d: f"{s} {d}",    lambda q: _sd_cps(q)),
            ("dwcL",       lambda s, d: f"** {s} {d}", lambda q: _sd_cps(q, offset=3)),
            ("dstar_nosp", lambda s, d: f"{s} {d}**",  lambda q: _sd_cps(q)),
            ("wcR_trail",  lambda s, d: f"{s} {d} * ", lambda q: _sd_cps(q)),
            ("plain_nosp", lambda s, d: f"{s}{d}",     lambda q: _sd_cps(q, has_seed_sp=False)),
        ]

        for struct_name, qfn, cps_fn in _SD_SPECS:
            for D in DIGITS:
                q = qfn(seed_lower, D)
                for cp in cps_fn(q):
                    for agent in AGENTS:
                        out.append(SuffixQuery(
                            query=q, suffix_val=D,
                            suffix_label=f"{D}_{struct_name}_cp{cp}_addon_{agent}",
                            suffix_type="SD", priority=1,
                            markers=["addon"], cp_override=cp,
                            variant=struct_name, is_new_research=True,
                            agents=(agent,),
                        ))

        # ── SDL ──
        # plain: {seed} {D} {L}    cp: [-1, S_END, D_END, D_SP, end]
        # wcR:   {seed} {D} {L} *  cp: [-1, D_END, D_SP, before_star, end]
        for L in SDL_LETTERS_EN:
            for D in DIGITS:
                q_plain = f"{seed_lower} {D} {L}"
                _end_plain = len(q_plain)
                for cp in [-1, _S_END, _D_END, _D_SP, _end_plain]:
                    for agent in AGENTS:
                        out.append(SuffixQuery(
                            query=q_plain, suffix_val=f"{D}_{L}",
                            suffix_label=f"{D}_{L}_sdl_plain_cp{cp}_addon_{agent}",
                            suffix_type="SDL", priority=1,
                            markers=["addon"], cp_override=cp,
                            variant="sdl_plain", is_new_research=True,
                            agents=(agent,),
                        ))

                q_wcR = f"{seed_lower} {D} {L} *"
                _before_star = _end_plain + 1   # позиция перед *
                _end_wcR = len(q_wcR)
                for cp in [-1, _D_END, _D_SP, _before_star, _end_wcR]:
                    for agent in AGENTS:
                        out.append(SuffixQuery(
                            query=q_wcR, suffix_val=f"{D}_{L}",
                            suffix_label=f"{D}_{L}_sdl_wcR_cp{cp}_addon_{agent}",
                            suffix_type="SDL", priority=1,
                            markers=["addon"], cp_override=cp,
                            variant="sdl_wcR", is_new_research=True,
                            agents=(agent,),
                        ))

        return out

    # ── Type E ───────────────────────────────────────────────────────────

    @staticmethod
    def _build_letter_structures(seed_lower: str, letter: str) -> List[SuffixQuery]:
        """
        22 структуры для одной буквы — все, что когда-либо были в RU-карте:
          21 структура версии 2026-03-08 + plain_nocp (добавлена позже).
        Запросы и cp — 1:1 с RU-кодом (механика от языка не зависит).
        """
        s = seed_lower
        L = letter
        out = []

        def sq(query: str, cp: int, struct_name: str) -> SuffixQuery:
            return SuffixQuery(
                query=query,
                suffix_val=L,
                suffix_label=f"{L}_{struct_name}",
                suffix_type="E",
                priority=1,
                markers=["letter_sweep"],
                cp_override=cp,
                variant=struct_name,
            )

        # ── D1: буква без символов ──
        q = f"{s} {L}"
        out.append(sq(q, len(q), "plain"))           # seed a      (cp = конец)
        out.append(sq(q, -1, "plain_nocp"))          # seed a      (cp не передаётся)

        q = f"{s} {L} "
        out.append(sq(q, len(q), "trail"))           # seed a_     (trailing space)

        # ── D2: буква + wildcard ──
        q = f"{s} * {L}"
        out.append(sq(q, len(q), "wcB_cpEnd"))       # seed * a    (cp = конец)        [RU: убрано, 0 unique]

        q = f"{s} * {L} "
        out.append(sq(q, len(q), "wcB_trail"))       # seed * a_                       [RU: убрано, мусор]

        q = f"{s} {L} *"
        out.append(sq(q, len(q), "Lwc_cpEnd"))       # seed a *    (cp = конец)        [RU: убрано, 0 unique]

        q = f"{s} {L} * "
        out.append(sq(q, len(q), "Lwc_trail"))       # seed a *_                       [RU: убрано, мусор]

        q = f"{s} * {L} *"
        out.append(sq(q, len(q), "sandwich"))        # seed * a *

        # ── D3: cp варианты для wcB и Lwc ──
        q = f"{s} * {L}"
        out.append(sq(q, len(s) + 1, "wcB_cpStar"))  # seed * a    (cp перед *)        [RU: убрано, 0 unique]
        out.append(sq(q, len(s) + 3, "wcB_cpMid"))   # seed * a    (cp между * и буквой)

        q = f"{s} {L} *"
        out.append(sq(q, len(s) + 1 + len(L) + 1, "Lwc_cpAL"))  # seed a *  (cp после "a ")
        out.append(sq(q, len(s) + 1, "Lwc_cpBL"))                # seed a *  (cp перед "a")

        # ── D4: двоеточие + буква ──
        q = f"{s} : {L}"
        out.append(sq(q, len(q), "col_B"))           # seed : a                        [RU: убрано, 0 unique]

        q = f"{s} : {L} "
        out.append(sq(q, len(q), "col_B_trail"))     # seed : a_

        q = f"{s} : {L} *"
        out.append(sq(q, len(q), "col_Lwc"))         # seed : a *                      [RU: убрано, 0 unique]

        q = f"{s} : * {L}"
        out.append(sq(q, len(q), "col_wcL"))         # seed : * a                      [RU: убрано, 0 unique]

        q = f"{s} {L} :"
        out.append(sq(q, len(q), "L_col"))           # seed a :

        # ── D5: дефис + буква ──
        q = f"{s} - {L}"
        out.append(sq(q, len(q), "hyp_B"))           # seed - a                        [RU: убрано, 0 unique]

        q = f"{s} - {L} "
        out.append(sq(q, len(q), "hyp_B_trail"))     # seed - a_

        q = f"{s} - {L} *"
        out.append(sq(q, len(q), "hyp_Lwc"))         # seed - a *

        q = f"{s} - * {L}"
        out.append(sq(q, len(q), "hyp_wcL"))         # seed - * a

        q = f"{s} {L} -"
        out.append(sq(q, len(q), "L_hyp"))           # seed a -

        return out  # 22 структуры

    # ── Triggers (из morph_generator._build_trigger_queries, только конец сида) ──

    @staticmethod
    def _build_trigger_queries(seed: str) -> List[SuffixQuery]:
        """
        Символьные триггеры конца сида. Формат: "{seed}  {symbol} {letter}",
        cp строго на символе.

        Перенесено из морф-карты:
          - 12 символов × строчные буквы (cp на символе)
          - Double CP: тот же запрос с cp-1
          - Case-Switch: заглавная буква
          - Цифровой детонатор: 10 цифр × буквы
          - Точка без пробела: "seed.  a"
          - Alt-space: неразрывный пробел, топ-3 символа × первые 10 букв
          - Символ + предлог: 12 пар
        Не перенесено: infix-триггеры и dense contact (вставка внутрь сида).
        Замены: № → # ; русские предлоги → английские.
        """
        SYMBOLS = ['"', '(', '/', '+', '#', '?', '!', '-', '.', ':', '_', '[']
        DIGITS = list("0123456789")
        LETTERS_LOWER = list(LETTER_SWEEP_EN)
        LETTERS_UPPER = [l.upper() for l in LETTERS_LOWER]

        out: List[SuffixQuery] = []

        def make(query: str, cp: int, symbol: str, label: str, variant: str) -> SuffixQuery:
            return SuffixQuery(
                query=query,
                suffix_val=symbol,
                suffix_label=f"trg_{label}",
                suffix_type="TRG",
                priority=1,
                markers=["trigger"],
                cp_override=cp,
                variant=variant,
            )

        def sym_name(symbol: str) -> str:
            return symbol if symbol.isalnum() else hex(ord(symbol))[2:]

        for symbol in SYMBOLS:
            sl = sym_name(symbol)
            left = f"{seed}  {symbol}"
            cp_on_sym = len(left) - 1        # на символе
            cp_before_sym = cp_on_sym - 1    # на пробеле перед символом

            for letter in LETTERS_LOWER:
                q = f"{left} {letter}"
                out.append(make(q, cp_on_sym, symbol, f"{sl}_lo_{letter}", "cp_sym"))
                out.append(make(q, cp_before_sym, symbol, f"{sl}_lo_{letter}_dm1", "cp_sym_m1"))

            for letter in LETTERS_UPPER:
                q = f"{left} {letter}"
                out.append(make(q, cp_on_sym, symbol, f"{sl}_up_{letter}", "cp_sym_upper"))

        # Цифровой детонатор: seed  {digit} {letter}
        for digit in DIGITS:
            left = f"{seed}  {digit}"
            cp_on_digit = len(left) - 1
            for letter in LETTERS_LOWER:
                out.append(make(f"{left} {letter}", cp_on_digit, digit,
                                f"dig_{digit}_{letter}", "digit_trigger"))

        # Точка без пробела: seed.  {letter}
        left_dot = f"{seed}.  "
        cp_dot = len(f"{seed}.") - 1  # на точке
        for letter in LETTERS_LOWER:
            out.append(make(f"{left_dot}{letter}", cp_dot, ".",
                            f"dot_nospace_{letter}", "dot_prefix"))

        # Alt-space: seed + неразрывный пробел + пробел + symbol + letter
        for symbol in [":", "(", "#"]:
            sl = sym_name(symbol)
            left_alt = f"{seed}  {symbol}"
            cp_alt = len(left_alt) - 1
            for letter in LETTERS_LOWER[:10]:
                out.append(make(f"{left_alt} {letter}", cp_alt, symbol,
                                f"alt_{sl}_{letter}", "alt_space"))

        # Символ + предлог. Формат: "{seed}  {symbol} {prep} {letter}", cp на последней букве предлога
        SYM_PREP_PAIRS = [
            ("(", "for",     "lparen_for"),      # ( для
            ("+", "from",    "plus_from"),       # + от
            (":", "at",      "colon_at"),        # : при
            ("(", "of",      "lparen_of"),       # ( из
            ("/", "without", "slash_without"),   # / без
            ("[", "after",   "lbracket_after"),  # [ за
            ("+", "with",    "plus_with"),       # + со
            ("(", "on",      "lparen_on"),       # ( на
            (":", "by",      "colon_by"),        # : по
            ("/", "in",      "slash_in"),        # / во
            ("(", "before",  "lparen_before"),   # ( до
            ("+", "to",      "plus_to"),         # + к
        ]

        _sym_only_done: Set[str] = set()
        for symbol, prep, pair_label in SYM_PREP_PAIRS:
            # 1. Только символ — один раз на символ.
            # (в RU-карте запрос повторялся для каждой пары с тем же символом — 7 дублей)
            if symbol not in _sym_only_done:
                _sym_only_done.add(symbol)
                left_sym = f"{seed}  {symbol}"
                out.append(make(left_sym, len(left_sym) - 1, symbol,
                                f"sp_{sym_name(symbol)}_sym_only", "sym_only"))

            # 2. Символ + предлог
            left_prep = f"{seed}  {symbol} {prep}"
            cp_prep = len(left_prep) - 1
            out.append(make(left_prep, cp_prep, symbol,
                            f"sp_{pair_label}_prep_only", "prep_only"))

            # 3. Символ + предлог + буква
            for letter in LETTERS_LOWER:
                out.append(make(f"{left_prep} {letter}", cp_prep, symbol,
                                f"sp_{pair_label}_{letter}", "prep_letter"))

        return out

    # ── MORPH: варианты со сломанным словом сида ─────────────────────────

    @staticmethod
    def _morph_seed_variants(words: List[str]) -> List[Tuple[str, str, str]]:
        """
        → [(kind, tag, variant_seed)] — по очереди ломается каждое слово сида.
        Пропускаются: слова короче 3 букв, не чисто латинские, предлоги и вопросительные слова.
        tag = "{kind}_{окончание}_w{номер слова}", например brute_s_w1, sep_ing_w2, typo_w1.
        """
        out: List[Tuple[str, str, str]] = []
        for idx, w in enumerate(words):
            if not (w.isascii() and w.isalpha() and len(w) > 2):
                continue
            if w in PREP_SET_EN or w in Q_WORDS_EN:
                continue
            n = idx + 1

            def sub(new_word: str) -> str:
                ws = list(words)
                ws[idx] = new_word
                return " ".join(ws)

            # brute: срезаем последнюю букву (любую), клеим окончание
            stem = w[:-1]
            for e in MORPH_ENDINGS_EN:
                if stem + e != w:
                    out.append(("brute", f"brute_{e}_w{n}", sub(stem + e)))

            # sep: срезаем конечные гласные, клеим окончание
            sep_stem = w.rstrip(MORPH_VOWELS_EN) or w
            for e in MORPH_ENDINGS_EN:
                if sep_stem + e != w:
                    out.append(("sep", f"sep_{e}_w{n}", sub(sep_stem + e)))

            # stem_cut: укорачиваем слово на 2 буквы
            if len(w) > 4:
                out.append(("stem_cut", f"stem_cut_w{n}", sub(w[:-2])))

            # typo: удваиваем первую букву
            out.append(("typo", f"typo_w{n}", sub(w[0] + w)))

            # lat2cyr: первая буква из таблицы → похожая кириллическая
            for i, ch in enumerate(w):
                if ch in LAT2CYR:
                    out.append(("lat2cyr", f"lat2cyr_w{n}", sub(w[:i] + LAT2CYR[ch] + w[i + 1:])))
                    break
        return out

    def _build_base_set(self, v: str, kind: str, tag: str,
                        cp_force: Optional[int] = None, double_space: bool = False,
                        client_override: Optional[str] = None, extra_params: Optional[dict] = None,
                        agents: tuple = ("chrome", "firefox")) -> List[SuffixQuery]:
        """
        Базовый набор для одного варианта сида v:
          M_E    буквы: 22 структуры × 26 букв
          M_A    звёздочки и пробелы: 8 wildcard × v1/v2/v3
          M_num  цифры: "v * 7" × v1/v2/v3 и "v 7" (cp в конце / без cp)
        cp_force — принудительный cp для всех запросов (варианты уровня запроса, как в RU).
        """
        qs: List[SuffixQuery] = []

        for L in LETTER_SWEEP_EN:
            for q in self._build_letter_structures(v, L):
                q.suffix_type = "M_E"
                qs.append(q)

        for s in self.suffixes["A"]:
            if s["label"] in WILDCARD_LABELS_EN:
                qs.extend(self._expand_cp_variants(v, s["val"], s["label"], 1, [], stype="M_A"))

        for s in self.suffixes["A_num"]:
            qs.extend(self._expand_cp_variants(v, s["val"], s["label"], 1, [], stype="M_num"))
        for d in "0123456789":
            q = f"{v} {d}"
            qs.append(SuffixQuery(query=q, suffix_val=d, suffix_label=f"digit_{d}_plain",
                                  suffix_type="M_num", priority=1, markers=[],
                                  cp_override=len(q), variant="digit_plain"))
            qs.append(SuffixQuery(query=q, suffix_val=d, suffix_label=f"digit_{d}_plain_nocp",
                                  suffix_type="M_num", priority=1, markers=[],
                                  cp_override=-1, variant="digit_plain_nocp"))

        for q in qs:
            q.suffix_label = f"{tag}|{q.suffix_label}"
            q.seed_variant = tag
            q.morph_kind = kind
            q.markers = ["morph", kind]
            q.agents = agents
            q.client_override = client_override
            q.extra_params = dict(extra_params) if extra_params else None
            if double_space and "* " in q.query:
                q.query = q.query.replace("* ", "*  ", 1)
            if cp_force is not None:
                q.cp_override = min(cp_force, len(q.query))
        return qs

    def _build_sep_native(self, v: str, tag: str) -> List[SuffixQuery]:
        """
        Родной формат SEP из morph_generator.py:
          "{вариант}  {буква} {слово}" (двойной пробел), без слова — "{вариант}  {буква}"
          cp = len(вариант) — курсор сразу после сломанного сида.
        Слова — предлоги, вопросы и финализаторы английской карты без звёздочки.
        """
        suffix_map = [("", "plain")]
        for stype in ("B", "C", "D"):
            for s in self.suffixes[stype]:
                suffix_map.append((s["val"].replace(" *", ""), s["label"]))

        out: List[SuffixQuery] = []
        for L in LETTER_SWEEP_EN:
            for sfx_val, sfx_label in suffix_map:
                query = f"{v}  {L} {sfx_val}" if sfx_val else f"{v}  {L}"
                out.append(SuffixQuery(
                    query=query,
                    suffix_val=sfx_val,
                    suffix_label=f"{tag}|sep_{sfx_label}_{L}",
                    suffix_type="M_SEP",
                    priority=1,
                    markers=["morph", "sep"],
                    cp_override=len(v),
                    variant=sfx_label,
                    seed_variant=tag,
                    morph_kind="sep",
                ))
        return out

    def _build_morph(self, seed_lower: str, words: List[str]) -> List[SuffixQuery]:
        """
        Блок MORPH целиком.
          1. Сломанные варианты сида → базовый набор. Одинаковые строки варианта
             (brute и sep совпадают у слов на гласную) идут через базовый набор один раз.
          2. Варианты sep → дополнительно родной формат SEP.
          3. Варианты уровня запроса (double_space, cp_one, ds_it, client_yt) → базовый набор
             на исходном сиде с принудительным cp.
        Одинаковые запросы (строка, cp, агенты, client, параметры) не дублируются.
        """
        out: List[SuffixQuery] = []
        variants = self._morph_seed_variants(words)

        seen_variant_seeds: Set[str] = set()
        for kind, tag, v in variants:
            if v not in seen_variant_seeds:
                seen_variant_seeds.add(v)
                out.extend(self._build_base_set(v, kind, tag))
            if kind == "sep":
                out.extend(self._build_sep_native(v, tag))

        for kind, cp, dbl, client, extra, agents in MORPH_REQUEST_LEVEL:
            out.extend(self._build_base_set(seed_lower, kind, kind, cp_force=cp, double_space=dbl,
                                            client_override=client, extra_params=extra, agents=agents))

        deduped: List[SuffixQuery] = []
        seen: Set[tuple] = set()
        for q in out:
            key = (q.query, q.cp_override, q.agents, q.client_override,
                   tuple(sorted(q.extra_params.items())) if q.extra_params else ())
            if key in seen:
                continue
            seen.add(key)
            deduped.append(q)
        return deduped

    # ── Priority / self-match ────────────────────────────────────────────

    def _calc_priority(self, suffix_type: str, active_markers: List[str]) -> int:
        """min() rule across all active markers."""
        priorities = []
        for marker in active_markers:
            matrix_row = PRIORITY_MATRIX.get(marker, PRIORITY_MATRIX["DEFAULT"])
            priorities.append(matrix_row.get(suffix_type, 1))
        return min(priorities) if priorities else 1

    def _check_self_match(self, suffix_val: str, seed_words: Set[str],
                          seed_stems: Set[str], analysis: SeedAnalysis) -> Optional[str]:
        """
        Self-Match filter — blocks suffix if any meaningful word overlaps with seed.
        1. P-level: suffix preposition already in seed → block
        2. Word-level: suffix word in seed → block
        3. Stem-level: suffix word stem in seed stems → block (аналог lemma-level в RU)
        Returns reason string if blocked, None if OK.
        """
        suffix_parts = suffix_val.replace("*", "").strip().split()
        if not suffix_parts:
            return None  # pure wildcard — never blocked

        for suffix_keyword in suffix_parts:
            suffix_keyword = suffix_keyword.lower()

            # P-level: preposition self-match
            if suffix_keyword in PREP_SET_EN:
                if suffix_keyword in analysis.p_words_found:
                    return f"prep_self_match:{suffix_keyword}"
                continue  # preposition not in seed — OK, skip further checks

            # Token-level: word already in seed
            if suffix_keyword in seed_words:
                return f"word_self_match:{suffix_keyword}"

            # Stem-level
            suffix_stem = _stem(suffix_keyword)
            if suffix_stem in seed_stems:
                return f"lemma_self_match:{suffix_keyword}→{suffix_stem}"

        return None

    # ── Helpers (как в RU) ───────────────────────────────────────────────

    def get_queries_by_priority(self, queries: List[SuffixQuery], priority: int) -> List[SuffixQuery]:
        """Filter queries by priority level"""
        return [q for q in queries if q.priority == priority]

    def get_active_queries(self, queries: List[SuffixQuery]) -> List[SuffixQuery]:
        """Get all non-blocked queries (priority > 0)"""
        return [q for q in queries if q.priority > 0]

    def summary(self, analysis: SeedAnalysis, queries: List[SuffixQuery]) -> Dict:
        """Generate summary statistics for tracer"""
        active = [q for q in queries if q.priority > 0]
        blocked = [q for q in queries if q.priority == 0]
        p1 = [q for q in active if q.priority == 1]
        p2 = [q for q in active if q.priority == 2]

        by_type = {}
        # for stype in ["A", "A_num", "B", "C", "D", "E", "SD", "SDL", "TRG", "M_E", "M_A", "M_num", "M_SEP"]:
        for stype in ["A", "A_num", "B", "C", "D", "E", "SD", "SDL", "TRG", "M_E", "M_A", "M_num", "M_SEP",
                      "X_PQ", "X_ZP", "X_YEAR", "X_JOIN"]:
            type_qs = [q for q in active if q.suffix_type == stype]
            by_type[stype] = {
                "total": len(type_qs),
                "p1": len([q for q in type_qs if q.priority == 1]),
                "p2": len([q for q in type_qs if q.priority == 2]),
            }

        return {
            "seed": analysis.seed,
            "build": GENERATOR_BUILD,
            "word_count": analysis.word_count,
            "l_level": analysis.l_level,
            "markers": {k: v for k, v in analysis.markers.items() if v},
            "marker_details": {
                "Q": analysis.q_words_found,
                "T": analysis.t_words_found,
                "S": analysis.s_words_found,
                "P": analysis.p_words_found,
            },
            "total_generated": len(queries),
            "active": len(active),
            "blocked": len(blocked),
            "priority_1": len(p1),
            "priority_2": len(p2),
            "by_type": by_type,
            "blocked_details": [
                {"suffix": q.suffix_val, "reason": q.blocked_by}
                for q in blocked
            ],
        }
