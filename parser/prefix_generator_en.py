"""
Prefix Generator EN v0.8 — английская карта префиксного парсера. Состав карты закрыт Andrew 06.12.2026.
(v0.1–v0.7 — черновики на время обсуждения карты; история решений — ниже и в комментариях.)

Основа — suffix_generator_en.py (suffix_en_0.4): каждый тип суффиксной EN-карты перенесён на позицию
ПЕРЕД сидом. Формы слов-операторов (G1–G6), буквенные структуры с хвостом после сида и числовой блок
PD/PDL взяты из русского prefix_generator.py (числовой блок — из его версии в git, коммит cdc0313).
Русские файлы не изменены. Самодостаточный файл: ничего не импортирует из других карт.

Решение Andrew 06.12.2026: «русская карта устарела и к английскому не очень применима — взять суффикс EN,
адаптировать под префикс, добавить свои предложения, отдать на доработку четырём моделям, доработки не
применять». Решения после обсуждения: PMORPH сокращён (v0.2), PTRG оставлен, приняты семь кандидатов (v0.3).

Поля запроса и их имена те же, что у SuffixQuery (suffix_type / suffix_label / variant / cp_override …):
парсер и анализ связок читают их без переделки; идентификатор запроса для общей карты трёх парсеров —
(парсер, агент, тип, структура, позиция курсора, лейбл).

────────────────────────────────────────────────────────────────────────
ОБОЗНАЧЕНИЯ   S — сид, L — буква a–z, D — цифра 0–9, OP — слово-оператор, ␣ — пробел в конце строки.
Курсор (cp):  p0   — начало строки
              pOp  — сразу после оператора / символа / буквы (то, что «печатается», стоит слева от курсора)
              pS   — перед сидом
              pSe  — сразу после сида (только у строк с хвостом после сида)
              pEnd — конец строки
              nocp — параметр cp не отправляется

КАРТА (зеркало суффиксной EN-карты)
  PA      38 символов перед сидом: "{sym} S" × p0 / pOp / pS                      ← Type A
  PA_tail 8 wildcard с хвостом: "{wc} S *" × 5 cp и "{wc} S␣" × 2 cp              ← RU-префикс G5/G7/G8/G9
  PA_num  цифра через звёздочку "7 * S" (← Type A_num) отдельно не строится: это строка wcM блока PSD
  PB      13 предлогов    ┐ каждое слово-оператор идёт через одни и те же 7 форм:  ← Type B
  PC      6 вопросов      │   "OP S" ×3, "OP S *" ×5, "OP S␣" ×2, "OP * S *" ×3,   ← Type C
  PD      9 слов намерения ┘  "* OP S *" ×3, "* OP S" ×5, "OP␣␣S *" ×2 = 23 запроса ← Type D + RU G1–G6
  PE      26 буквенных структур × 26 букв:                                        ← Type E
            14 из русского префикса (9 рабочих + 5 удалённых там: nocp, trail, sandwich, L_col, col_B_trail —
               кода удалённых в git нет, восстановлены по именам и по аналогии с суффиксом)
          + 12 зеркал суффиксных структур, которых в русском префиксе не было
  PSD     цифра перед сидом: 28 строк × все границы слева от сида × 10 цифр        ← SD (RU PD из git)
  PSDL    цифра + буква перед сидом: "D L S" ×6 cp и "D L S *" ×5 cp × 10 × 26     ← SDL (RU PDL из git)
  PTRG    зеркало символьных триггеров: "L {sym}␣␣S", заглавная буква, цифра, точка,
          неразрывный пробел, символ + предлог                                    ← TRG
  PMORPH  v0.2, СОКРАЩЁН (решение Andrew 06.12.2026): только уровень запроса на исходном сиде —
          double_space, ds_it, ds_sh, client_yt; каждый идёт через базовый набор префикса: буквы (PM_E),
          wildcard (PM_A), цифры (PM_num). Поломки слова сида (brute / sep / stem_cut / typo / lat2cyr) и
          родной формат SEP (PM_SEP) отключены, код закомментирован.               ← MORPH
  PX_PQ   "L S" (cp после буквы) и "␣S" с параметром pq=сид, агент firefox        ← X_PQ
  PX_YEAR "202 S" — год без последней цифры перед сидом                           ← X_YEAR
  PBG     (v0.4) все 676 биграмм "xy S", курсор после биграммы — в карте, без условия.    ← X_BG
          (в суффиксе биграммы строил парсер: вторая буква только там, где первая вернула полный лимит)

НЕ ПЕРЕНЕСЕНО
  • X_ZP (пустой q + pq=сид) и X_JOIN (слова сида через + и _): это те же самые запросы, что в суффиксе, —
    они уже есть в сырье суффикса.
  • cp_one из уровня запроса: в префиксных строках cp=1 — это штатная позиция «после буквы».
  • Список пропусков PREFIX_SKIP, раскладка букв по firefox, особые случаи «почему» / «как» — отсевы
    с русских датасетов (правило: в английской карте активны все структуры).

ПРИНЯТО ANDREW 06.12.2026 (v0.3) — семь кандидатов из сводного документа, все подтверждены замером:
  PZ      нулевой префикс: "S", "S *", "S␣", курсор в начале                           3
  PCONN   буква через связку: "L OP S" 338, "L * OP S" 338, "LL OP S" 8 788 (13 предлогов)
  PQL     вопрос + буква: "OP L S" (6 вопросов × 26 букв)                              156
  PGAP    пустой слот после оператора: "OP␣␣S", курсор после первого пробела           33
  PDD     двузначное число: "DD S", курсор после числа                                 100
  Блок PP_* версии 0.1 (предложения Claude) закомментирован.

Правило вопросов (v0.5, Andrew 06.12.2026): если в сиде уже есть вопросительное слово (how, what, which,
where, why, when, who, whose, whom), вопросительные слова перед сидом не ставятся — блоки PC, PQL и
вопросы в PGAP для такого сида не строятся. В русском префиксе такой проверки не было; в суффиксе её
роль играла матрица приоритетов (маркер Q → вопросы во втором эшелоне).

Правило L6+ суффикса (сид из 6+ слов: только символы + цифры) в префиксе ОТКЛЮЧЕНО (v0.6, Andrew 06.12.2026):
длинный сид получает полную карту, как в русском префиксе.

v0.7 (Andrew 06.12.2026 «неестественные слова убираем»): из слов намерения убраны review, comparison, specs,
or, forum (замер 99 запросов на трёх сидах: 0–1 подсказка со словом перед сидом). Осталось 28 слов.

v0.8:
  • Лейблы числового блока PSD / PSDL больше не зависят от длины сида: позиция курсора справа от сида
    пишется как расстояние до конца строки (cpE0 — конец строки, cpE2 — два символа до конца).
    Позиции слева от сида — как раньше (cp0, cp1, …). Сами запросы не изменились.
  • Исправлен курсор у варианта double_space (PM_E / PM_A / PM_num): вставленный после звёздочки пробел
    не сдвигал курсор, стоящий правее, — он оказывался на символ левее, у части запросов внутри сида.
  • human_session_queries(seed) — список запросов блока «человеческая сессия» префикса
    (состав утверждён Andrew 06.12.2026, 21:50): 26 "L│ S", "│S", 10 "D│ S", 13 "*│ OP S", 6 "OP␣│␣S".
    Правила карты те же: предлог из сида не подставляется; при вопросительном слове в сиде вопросные
    запросы не строятся. В карту generate() эти запросы не входят — блок идёт отдельно, со своим трейсом.
"""

import datetime
from typing import List, Dict, Tuple, Set, Optional
from dataclasses import dataclass, field

try:
    from nltk.stem.snowball import SnowballStemmer
    _STEMMER = SnowballStemmer("english")
except Exception:  # nltk недоступен — работает простое правило ниже
    _STEMMER = None


# GENERATOR_BUILD = "prefix_en_0.1_draft"
# GENERATOR_BUILD = "prefix_en_0.2_draft"
# GENERATOR_BUILD = "prefix_en_0.3_draft"
# GENERATOR_BUILD = "prefix_en_0.4_draft"
# GENERATOR_BUILD = "prefix_en_0.5_draft"
# GENERATOR_BUILD = "prefix_en_0.6_draft"
# GENERATOR_BUILD = "prefix_en_0.7_draft"
GENERATOR_BUILD = "prefix_en_0.8"


# ══════════════════════════════════════════════
# СЛОВА И СИМВОЛЫ — те же наборы, что в suffix_generator_en.py (утверждены для суффикса)
# ══════════════════════════════════════════════

# Type A суффикса: 38 символов. val записан так, как он стоит ПОСЛЕ сида; перед сидом ставится val[::-1]
# (" *" → "* ": "seed  *" ↔ "*  seed").
SYMBOLS_EN = [
    {"val": "*",       "label": "wildcard"},
    {"val": " *",      "label": "double_space"},
    {"val": "  *",     "label": "triple_space"},
    {"val": "* *",     "label": "double_wildcard"},
    {"val": "* * *",   "label": "triple_wildcard"},
    {"val": "* * * *", "label": "quad_space"},
    {"val": "**",      "label": "double_asterisk"},
    {"val": "***",     "label": "triple_asterisk"},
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
]

WILDCARD_LABELS_EN = {"wildcard", "double_space", "triple_space", "double_wildcard",
                      "triple_wildcard", "quad_space", "double_asterisk", "triple_asterisk"}

# Type B суффикса — 13 предлогов
PREPS_EN = [("in", "prep_in"), ("on", "prep_on"), ("for", "prep_for"), ("with", "prep_with"),
            ("from", "prep_from"), ("under", "prep_under"), ("without", "prep_without"),
            ("of", "prep_of"), ("to", "prep_to"), ("by", "prep_by"), ("at", "prep_at"),
            ("about", "prep_about"), ("near", "prep_near")]

# Type C суффикса — 6 вопросов
QUESTIONS_EN = [("how", "q_how"), ("which", "q_which"), ("what", "q_what"), ("where", "q_where"),
                ("how much", "q_how_much"), ("why", "q_why")]

# Type D суффикса — 14 слов намерения; в префиксе осталось 9 (v0.7)
# v0.7 (решение Andrew 06.12.2026 «неестественные слова убираем»): убраны review, comparison, specs, or, forum.
# Замер 06.12.2026 (firefox, "OP│ S" на iphone repair / dental implants / import car from uk): у этих пяти слов
# подсказок, где слово стоит перед сидом, 0–1 на три сида (review 0, or 0, forum 0, specs 1, comparison 1).
# Прежний список оставлен для отката.
# INTENTS_EN = [("buy", "fin_buy"), ("price", "fin_price"), ("cost", "fin_cost"), ("reviews", "fin_reviews"),
#               ("review", "fin_review"), ("comparison", "fin_comparison"), ("specs", "fin_specs"),
#               ("alternatives", "fin_alternatives"), ("or", "fin_or"), ("and", "fin_and"), ("vs", "fin_vs"),
#               ("instead of", "fin_instead_of"), ("forum", "fin_forum"), ("problems", "fin_problems")]
INTENTS_EN = [("buy", "fin_buy"), ("price", "fin_price"), ("cost", "fin_cost"), ("reviews", "fin_reviews"),
              ("alternatives", "fin_alternatives"), ("and", "fin_and"), ("vs", "fin_vs"),
              ("instead of", "fin_instead_of"), ("problems", "fin_problems")]

Q_WORDS_EN = {"how", "what", "which", "where", "why", "when", "who", "whose", "whom"}

PREP_SET_EN = {"in", "on", "at", "for", "with", "from", "to", "of", "by",
               "near", "under", "over", "without", "about", "after", "before",
               "between", "through", "into", "during", "around", "via", "per"}

LETTER_SWEEP_EN = list("scpdbramtfiehgluwonvjkqyzx")      # порядок как в суффиксе
SDL_LETTERS_EN = list("abcdefghijklmnopqrstuvwxyz")
DIGITS = [str(i) for i in range(10)]

MORPH_ENDINGS_EN = ["s", "es", "ed", "ing", "er"]
MORPH_VOWELS_EN = "aeiouy"
LAT2CYR = {"a": "а", "e": "е", "o": "о", "p": "р", "c": "с", "y": "у", "x": "х"}

# Варианты уровня запроса на исходном сиде: (kind, двойной пробел, client, extra params, agents)
# cp_one не перенесён: в префиксных строках cp=1 — штатная позиция.
MORPH_REQUEST_LEVEL = [
    ("double_space", True,  None,      None,         ("chrome", "firefox")),
    ("ds_it",        False, None,      {"ds": "it"}, ("chrome", "firefox")),
    ("ds_sh",        False, None,      {"ds": "sh"}, ("chrome", "firefox")),
    ("client_yt",    False, "youtube", None,         ("chrome",)),
]

# Символы, по границам которых ставится курсор в числовом блоке (как в RU PD: _meaningful_cps)
_BOUNDARY_CHARS = " *-:"


def _stem(word: str) -> str:
    """Основа английского слова для self-match (prices→price). 1:1 с суффиксной картой."""
    w = word.lower()
    if w.endswith("'s"):
        w = w[:-2]
    if _STEMMER is not None:
        return _STEMMER.stem(w)
    if len(w) > 4 and w.endswith("ies"):
        return w[:-3] + "y"
    if len(w) > 4 and w.endswith(("ses", "xes", "zes", "ches", "shes")):
        return w[:-2]
    if len(w) > 3 and w.endswith("s") and not w.endswith("ss"):
        return w[:-1]
    return w


@dataclass
class SeedAnalysis:
    seed: str
    words: List[str]
    word_count: int
    p_words_found: List[str] = field(default_factory=list)
    q_words_found: List[str] = field(default_factory=list)   # v0.5: вопросительные слова сида (Q_WORDS_EN)
    l_level: str = "L1"


@dataclass
class PrefixQuery:
    """Поля и имена — как у SuffixQuery в suffix_generator_en.py (нужны парсеру и анализу без переделки)."""
    query: str
    suffix_val: str                    # символ / слово / буква / цифра, стоящие ПЕРЕД сидом
    suffix_label: str                  # уникальный лейбл запроса
    suffix_type: str                   # PA, PA_tail, PA_num, PB, PC, PD, PE, PSD, PSDL, PTRG, PM_E, PM_A, PM_num,
                                       # PM_SEP, PX_PQ, PX_YEAR, PZ, PCONN, PQL, PGAP, PDD, PBG
    priority: int                      # 1; 0 = заблокирован self-match
    markers: List[str]
    blocked_by: Optional[str] = None
    cp_override: Optional[int] = None  # позиция курсора; -1 = cp не отправляется
    variant: Optional[str] = None      # имя структуры / формы
    is_new_research: bool = False
    agents: tuple = ("chrome", "firefox")
    seed_variant: str = ""
    morph_kind: str = ""
    client_override: Optional[str] = None
    extra_params: Optional[dict] = None


class PrefixGeneratorEN:

    def __init__(self, lang: str = "en"):
        self.lang = lang

    # ── Seed analysis ────────────────────────────────────────────────────

    def analyze_seed(self, seed: str) -> SeedAnalysis:
        seed_lower = seed.lower().strip()
        words = seed_lower.split()
        a = SeedAnalysis(seed=seed_lower, words=words, word_count=len(words))
        n = len(words)
        a.l_level = "L6+" if n >= 6 else "L5+" if n == 5 else f"L{max(n, 1)}"
        a.p_words_found = [w for w in words if w in PREP_SET_EN]
        a.q_words_found = [w for w in words if w in Q_WORDS_EN]
        return a

    @staticmethod
    def _check_self_match(op: str, seed_words: Set[str], seed_stems: Set[str],
                          analysis: SeedAnalysis) -> Optional[str]:
        """Слово-оператор уже есть в сиде → запрос не строится (логика суффиксной карты)."""
        for w in op.lower().split():
            if w in PREP_SET_EN:
                if w in analysis.p_words_found:
                    return f"prep_self_match:{w}"
                continue
            if w in seed_words:
                return f"word_self_match:{w}"
            st = _stem(w)
            if st in seed_stems:
                return f"lemma_self_match:{w}→{st}"
        return None

    # ── Формы «оператор перед сидом» ─────────────────────────────────────

    @staticmethod
    def _q(query, val, label, stype, cp, variant, markers=None, **kw) -> PrefixQuery:
        return PrefixQuery(query=query, suffix_val=val, suffix_label=label, suffix_type=stype, priority=1,
                           markers=list(markers or []), cp_override=cp, variant=variant, **kw)

    def _symbol_forms(self, s: str, sym_val: str, label: str, stype: str, only_pop: bool = False) -> List[PrefixQuery]:
        """PA: "{sym} S" × p0 / pOp / pS. sym_val — как в суффиксной карте, перед сидом ставится в обратном порядке."""
        op = sym_val[::-1]
        q = f"{op} {s}"
        cps = [("pOp", len(op))] if only_pop else [("p0", 0), ("pOp", len(op)), ("pS", len(op) + 1)]
        return [self._q(q, op, f"{label}_{tag}", stype, cp, tag) for tag, cp in cps]

    def _wildcard_tail_forms(self, s: str, sym_val: str, label: str) -> List[PrefixQuery]:
        """PA_tail (RU-префикс G5/G7/G8/G9): "{wc} S *" × 5 cp и "{wc} S␣" × 2 cp."""
        op = sym_val[::-1]
        out = []
        q = f"{op} {s} *"
        for tag, cp in (("p0", 0), ("pOp", len(op)), ("pS", len(op) + 1),
                        ("pSe", len(op) + 1 + len(s)), ("pEnd", len(q))):
            out.append(self._q(q, op, f"{label}_star_{tag}", "PA_tail", cp, f"star_{tag}"))
        q = f"{op} {s} "
        for tag, cp in (("pS", len(op) + 1), ("pEnd", len(q))):
            out.append(self._q(q, op, f"{label}_trail_{tag}", "PA_tail", cp, f"trail_{tag}"))
        return out

    def _operator_forms(self, s: str, op: str, label: str, stype: str) -> List[PrefixQuery]:
        """
        Слово-оператор перед сидом — 7 форм, 23 запроса:
          plain   "OP S"       p0 / pOp / pS
          g1      "OP S *"     p0 / pOp / pS / pSe / pEnd      (RU G1)
          g2      "OP S␣"      pS / pEnd                       (RU G2)
          g3      "OP * S *"   после OP␣ / после * / после S   (RU G3)
          g4      "* OP S *"   после * / после OP␣ / после S   (RU G4)
          g4b     "* OP S"     p0 / после * / перед OP / после OP / pS     (зеркало "S OP *" суффикса)
          g6      "OP␣␣S *"    перед S / после S               (RU G6)
        """
        lo, ls = len(op), len(s)
        forms = [
            ("plain", f"{op} {s}",     [("p0", 0), ("pOp", lo), ("pS", lo + 1)]),
            ("g1",    f"{op} {s} *",   [("p0", 0), ("pOp", lo), ("pS", lo + 1), ("pSe", lo + 1 + ls),
                                        ("pEnd", lo + 1 + ls + 2)]),
            ("g2",    f"{op} {s} ",    [("pS", lo + 1), ("pEnd", lo + 1 + ls + 1)]),
            ("g3",    f"{op} * {s} *", [("pWc", lo + 1), ("pS", lo + 3), ("pSe", lo + 3 + ls)]),
            ("g4",    f"* {op} {s} *", [("pOpB", 2), ("pS", 2 + lo + 1), ("pSe", 2 + lo + 1 + ls)]),
            ("g4b",   f"* {op} {s}",   [("p0", 0), ("pWc", 1), ("pOpB", 2), ("pOp", 2 + lo), ("pS", 2 + lo + 1)]),
            ("g6",    f"{op}  {s} *",  [("pS", lo + 2), ("pSe", lo + 2 + ls)]),
        ]
        out = []
        for form, q, cps in forms:
            for tag, cp in cps:
                out.append(self._q(q, op, f"{label}_{form}_{tag}", stype, cp, f"{form}_{tag}"))
        return out

    # ── PE: буквенные структуры ──────────────────────────────────────────

    @staticmethod
    def _letter_structures(s: str, L: str, stype: str = "PE") -> List[PrefixQuery]:
        """
        26 структур для одной буквы.
          1–14  из русского префикса (хвост после сида, курсор как там); 3, 4, 12, 13, 14 в RU удалены,
                кода в git нет — восстановлены по именам и по аналогии с суффиксом.
          15–26 зеркала суффиксных структур; курсор стоит сразу после буквы («буква печатается»),
                если не сказано иное.
        """
        out = []

        def sq(query: str, cp: int, name: str):
            out.append(PrefixQuery(query=query, suffix_val=L, suffix_label=f"{L}_{name}", suffix_type=stype,
                                   priority=1, markers=["letter_sweep"], cp_override=cp, variant=name))

        ls = len(s)
        q = f"{L} {s}"
        sq(q, 1, "cp1")                              # a| seed
        sq(q, 0, "cp0")                              # |a seed
        sq(q, -1, "nocp")                            # a seed        (cp не отправляется)        [RU: удалено]
        q = f"{L} {s} "
        sq(q, len(q), "trail")                       # a seed␣|                                   [RU: удалено]
        q = f"{L} * {s}"
        sq(q, 4, "wcB_cpMid")                        # a * |seed
        q = f"{L} {s} *"
        sq(q, 2 + ls + 1, "Lwc_cpAL")                # a seed |*
        sq(q, 2, "Lwc_cpBL")                         # a |seed *
        q = f"{L} - {s} "
        sq(q, len(q), "hyp_B_trail")                 # a - seed␣|
        q = f"{L} - {s} *"
        sq(q, len(q), "hyp_Lwc")                     # a - seed *|
        q = f"{L} - * {s}"
        sq(q, len(q), "hyp_wcL")                     # a - * seed|
        q = f"{L} {s} -"
        sq(q, len(q), "L_hyp")                       # a seed -|
        q = f"{L} * {s} *"
        sq(q, len(q), "sandwich")                    # a * seed *|                                [RU: удалено]
        q = f"{L} {s} :"
        sq(q, len(q), "L_col")                       # a seed :|                                  [RU: удалено]
        q = f"{L} : {s} "
        sq(q, len(q), "col_B_trail")                 # a : seed␣|                                 [RU: удалено]
        # ── зеркала суффиксных структур ──
        sq(f"{L} * {s}", 1, "wcB_cpL")               # a| * seed            ← wcB_cpMid
        sq(f"{L} * {s}", 3, "wcB_cpStar")            # a *| seed            ← wcB_cpStar
        sq(f"* {L} {s}", 3, "wcL_cpL")               # * a| seed            ← Lwc_cpBL
        sq(f"* {L} {s}", 2, "wcL_cpBL")              # * |a seed            ← Lwc_cpAL
        sq(f"* {L} * {s}", 3, "wc_sandwich")         # * a| * seed          ← sandwich
        sq(f"{L} : {s}", 1, "col_L")                 # a| : seed            ← col_B
        sq(f"* {L} : {s}", 3, "col_wcL")             # * a| : seed          ← col_Lwc
        sq(f": {L} {s}", 3, "col_first")             # : a| seed            ← L_col
        sq(f"{L} - {s}", 1, "hyp_L")                 # a| - seed            ← hyp_B
        sq(f"* {L} - {s}", 3, "hyp_wc")              # * a| - seed          ← hyp_Lwc
        sq(f"- {L} {s}", 3, "hyp_first")             # - a| seed            ← L_hyp
        sq(f" {L} {s}", 2, "lead")                   # ␣a| seed             ← trail
        return out

    # ── PSD / PSDL: числовой блок ────────────────────────────────────────

    @staticmethod
    def _boundary_cps(pre: str, s: str, post: str) -> List[int]:
        """
        Позиции курсора для строки pre + S + post: без cp, начало, обе стороны каждого пробела / * / - / :
        вне сида, начало сида, конец сида, конец строки. Внутри сида курсор не ставится (это инфикс).
        """
        base = pre + s + post
        s0, s1 = len(pre), len(pre) + len(s)
        cps = [-1, 0]
        for i, ch in enumerate(base):
            if ch in _BOUNDARY_CHARS and not (s0 <= i < s1):
                cps.extend([i, i + 1])
        cps.extend([s0, s1, len(base)])
        seen: List[int] = []
        for c in cps:
            if c == -1 or not (s0 < c < s1):
                if c not in seen:
                    seen.append(c)
        return seen

    @staticmethod
    def _cp_label(q: str, cp: int, s0: int, s1: int) -> str:
        """v0.8: метка курсора для лейбла, не зависящая от длины сида.
        s0 / s1 — начало и конец сида в строке q. Слева от сида и на его начале — cpN (от начала строки),
        на конце сида и правее — cpEN (N символов до конца строки)."""
        if cp == -1:
            return "nocp"
        if cp <= s0:
            return f"cp{cp}"
        return f"cpE{len(q) - cp}"

    def _numeric(self, s: str) -> List[PrefixQuery]:
        """
        PSD  — 28 строк «цифра перед сидом» из RU PD (git cdc0313) × все границы × 10 цифр.
        PSDL — "D L S" (6 cp) и "D L S *" (5 cp) × 10 цифр × 26 букв, из RU PDL.
        """
        out: List[PrefixQuery] = []
        SPECS = [
            ("plain", "{D} ", ""), ("plain_nosp", "{D}", ""), ("plain_trail", "{D} ", " "),
            ("wcL", "* {D} ", ""), ("wcL_nosp1", "*{D} ", ""), ("wcL_nosp2", "* {D}", ""),
            ("wcR", "{D} ", " *"), ("wcR_nosp", "{D}", "*"), ("wcR_S2star", "{D} ", "*"), ("wcR_trail", "{D} ", " * "),
            ("wcM", "{D} * ", ""), ("wcM_nosp1", "{D}* ", ""), ("wcM_nosp2", "{D} *", ""), ("wcM_nosp3", "{D}*", ""),
            ("wcLR", "* {D} ", " *"), ("wcLM", "* {D} * ", ""), ("wcMR", "{D} * ", " *"), ("wcLMR", "* {D} * ", " *"),
            ("dwcL", "** {D} ", ""), ("dwcM", "{D} ** ", ""), ("dwcR", "{D} ", " **"),
            ("hyp", "{D} - ", ""), ("hyp_wc", "{D} - ", " *"), ("hyp_nosp", "{D}-", ""), ("hyp_nosp_wc", "{D}-", "*"),
            ("col", "{D}: ", ""), ("col_nosp", "{D}:", ""), ("col_wc", "{D}: ", " *"),
        ]
        for name, pre_t, post in SPECS:
            for D in DIGITS:
                pre = pre_t.replace("{D}", D)
                q = pre + s + post
                for cp in self._boundary_cps(pre, s, post):
                    # tag = "nocp" if cp == -1 else f"cp{cp}"
                    tag = self._cp_label(q, cp, len(pre), len(pre) + len(s))      # v0.8
                    out.append(PrefixQuery(query=q, suffix_val=D, suffix_label=f"{D}_{name}_{tag}", suffix_type="PSD",
                                           priority=1, markers=["numeric"], cp_override=cp, variant=name,
                                           is_new_research=True))
        for L in SDL_LETTERS_EN:
            for D in DIGITS:
                q = f"{D} {L} {s}"
                for cp in (-1, 0, 1, 3, 4, len(q)):
                    # tag = "nocp" if cp == -1 else f"cp{cp}"
                    tag = self._cp_label(q, cp, 4, len(q))                        # v0.8
                    out.append(PrefixQuery(query=q, suffix_val=f"{D}_{L}", suffix_label=f"{D}_{L}_pdl_plain_{tag}",
                                           suffix_type="PSDL", priority=1, markers=["numeric"], cp_override=cp,
                                           variant="pdl_plain", is_new_research=True))
                qw = f"{q} *"
                for cp in (-1, 3, 4, len(q) + 1, len(qw)):
                    # tag = "nocp" if cp == -1 else f"cp{cp}"
                    tag = self._cp_label(qw, cp, 4, len(q))                       # v0.8
                    out.append(PrefixQuery(query=qw, suffix_val=f"{D}_{L}", suffix_label=f"{D}_{L}_pdl_wcR_{tag}",
                                           suffix_type="PSDL", priority=1, markers=["numeric"], cp_override=cp,
                                           variant="pdl_wcR", is_new_research=True))
        return out

    # ── PTRG: зеркало символьных триггеров ───────────────────────────────

    @staticmethod
    def _triggers(s: str) -> List[PrefixQuery]:
        """
        Зеркало блока TRG суффиксной карты ("S␣␣{sym} L", cp на символе → "L {sym}␣␣S", cp сразу после символа).
        На префиксе не проверялось ни на одном языке.
        """
        SYMBOLS = ['"', '(', '/', '+', '#', '?', '!', '-', '.', ':', '_', '[']
        LOWER = list(LETTER_SWEEP_EN)
        out: List[PrefixQuery] = []

        def make(q, cp, sym, label, variant):
            out.append(PrefixQuery(query=q, suffix_val=sym, suffix_label=f"trg_{label}", suffix_type="PTRG",
                                   priority=1, markers=["trigger"], cp_override=cp, variant=variant))

        def sn(sym):
            return sym if sym.isalnum() else hex(ord(sym))[2:]

        for sym in SYMBOLS:
            right = f"{sym}  {s}"
            for L in LOWER:
                q = f"{L} {right}"
                make(q, 3, sym, f"{sn(sym)}_lo_{L}", "cp_sym")            # a (|␣␣seed
                make(q, 4, sym, f"{sn(sym)}_lo_{L}_dp1", "cp_sym_p1")     # a (␣|␣seed
            for L in LOWER:
                make(f"{L.upper()} {right}", 3, sym, f"{sn(sym)}_up_{L.upper()}", "cp_sym_upper")
        for D in DIGITS:                                                  # цифровой детонатор: a 7|␣␣seed
            for L in LOWER:
                make(f"{L} {D}  {s}", 3, D, f"dig_{D}_{L}", "digit_trigger")
        for L in LOWER:                                                   # точка без пробела: a␣␣.|seed
            make(f"{L}  .{s}", 4, ".", f"dot_nospace_{L}", "dot_prefix")
        for sym in (":", "(", "#"):                                       # неразрывный пробел: a (|␣\xa0seed
            for L in LOWER[:10]:
                make(f"{L} {sym} \xa0{s}", 3, sym, f"alt_{sn(sym)}_{L}", "alt_space")
        PAIRS = [("(", "for", "lparen_for"), ("+", "from", "plus_from"), (":", "at", "colon_at"),
                 ("(", "of", "lparen_of"), ("/", "without", "slash_without"), ("[", "after", "lbracket_after"),
                 ("+", "with", "plus_with"), ("(", "on", "lparen_on"), (":", "by", "colon_by"),
                 ("/", "in", "slash_in"), ("(", "before", "lparen_before"), ("+", "to", "plus_to")]
        done: Set[str] = set()
        for sym, prep, pl in PAIRS:
            if sym not in done:
                done.add(sym)
                make(f"{sym}  {s}", 1, sym, f"sp_{sn(sym)}_sym_only", "sym_only")          # (|␣␣seed
            make(f"{prep} {sym}  {s}", 1, sym, f"sp_{pl}_prep_only", "prep_only")          # f|or (␣␣seed
            for L in LOWER:
                make(f"{L} {prep} {sym}  {s}", 3, sym, f"sp_{pl}_{L}", "prep_letter")      # a f|or (␣␣seed
        return out

    # ── PMORPH ───────────────────────────────────────────────────────────

    @staticmethod
    def _morph_seed_variants(words: List[str]) -> List[Tuple[str, str, str]]:
        """1:1 с suffix_generator_en._morph_seed_variants: по очереди ломается каждое слово сида."""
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

            stem = w[:-1]
            for e in MORPH_ENDINGS_EN:
                if stem + e != w:
                    out.append(("brute", f"brute_{e}_w{n}", sub(stem + e)))
            sep_stem = w.rstrip(MORPH_VOWELS_EN) or w
            for e in MORPH_ENDINGS_EN:
                if sep_stem + e != w:
                    out.append(("sep", f"sep_{e}_w{n}", sub(sep_stem + e)))
            if len(w) > 4:
                out.append(("stem_cut", f"stem_cut_w{n}", sub(w[:-2])))
            out.append(("typo", f"typo_w{n}", sub(w[0] + w)))
            for i, ch in enumerate(w):
                if ch in LAT2CYR:
                    out.append(("lat2cyr", f"lat2cyr_w{n}", sub(w[:i] + LAT2CYR[ch] + w[i + 1:])))
                    break
        return out

    def _base_set(self, v: str, kind: str, tag: str, double_space: bool = False,
                  client_override: Optional[str] = None, extra_params: Optional[dict] = None,
                  agents: tuple = ("chrome", "firefox")) -> List[PrefixQuery]:
        """Базовый набор префикса для варианта сида v: буквы (PM_E), wildcard (PM_A), цифры (PM_num)."""
        qs: List[PrefixQuery] = []
        for L in LETTER_SWEEP_EN:
            qs.extend(self._letter_structures(v, L, stype="PM_E"))
        for sym in SYMBOLS_EN:
            if sym["label"] in WILDCARD_LABELS_EN:
                qs.extend(self._symbol_forms(v, sym["val"], sym["label"], "PM_A"))
        for d in DIGITS:
            q = f"{d} * {v}"
            for t, cp in (("p0", 0), ("pD", 1), ("pOp", 3), ("pS", 4)):
                qs.append(self._q(q, d, f"num_{d}_{t}", "PM_num", cp, f"num_{t}"))
            q = f"{d} {v}"
            qs.append(self._q(q, d, f"digit_{d}_cp1", "PM_num", 1, "digit_cp1"))
            qs.append(self._q(q, d, f"digit_{d}_nocp", "PM_num", -1, "digit_nocp"))
        if double_space:
            # вариант «двойной пробел после wildcard»: строка без "* " не меняется — это точная копия
            # запроса базовой карты, поэтому такие запросы не строятся
            qs = [q for q in qs if "* " in q.query]
        for q in qs:
            q.suffix_label = f"{tag}|{q.suffix_label}"
            q.seed_variant = tag
            q.morph_kind = kind
            q.markers = ["morph", kind]
            q.agents = agents
            q.client_override = client_override
            q.extra_params = dict(extra_params) if extra_params else None
            if double_space:
                # q.query = q.query.replace("* ", "*  ", 1)
                # v0.8: вставленный пробел сдвигает всё, что правее него. До v0.8 курсор не сдвигался:
                # у запросов с курсором правее звёздочки он оказывался на символ левее задуманного,
                # в том числе внутри сида (территория инфикса).
                k = q.query.find("* ")
                q.query = q.query.replace("* ", "*  ", 1)
                if q.cp_override is not None and q.cp_override >= k + 2:
                    q.cp_override += 1
        return qs

    def _sep_native(self, v: str, tag: str) -> List[PrefixQuery]:
        """
        Зеркало родного формата SEP ("{вариант}␣␣{буква} {слово}", cp сразу после варианта):
        "{слово} {буква}␣␣{вариант}", cp сразу перед вариантом. Слова — предлоги, вопросы, слова намерения.
        """
        words = [("", "plain")] + PREPS_EN + QUESTIONS_EN + INTENTS_EN
        out: List[PrefixQuery] = []
        for L in LETTER_SWEEP_EN:
            for w, wl in words:
                q = f"{w} {L}  {v}" if w else f"{L}  {v}"
                out.append(PrefixQuery(query=q, suffix_val=w, suffix_label=f"{tag}|sep_{wl}_{L}", suffix_type="PM_SEP",
                                       priority=1, markers=["morph", "sep"], cp_override=len(q) - len(v),
                                       variant=wl, seed_variant=tag, morph_kind="sep"))
        return out

    def _morph(self, s: str, words: List[str]) -> List[PrefixQuery]:
        out: List[PrefixQuery] = []
        # v0.2 (решение Andrew 06.12.2026 «PMORPH сократи»): поломки слова сида (brute / sep / stem_cut / typo /
        # lat2cyr) в префиксе отключены — на замерах сломанный сид с буквой перед ним вернул пустой ответ
        # (5 из 5). Остаётся только уровень запроса на исходном сиде. Код не удалён — для отката.
        # seen_v: Set[str] = set()
        # for kind, tag, v in self._morph_seed_variants(words):
        #     if v not in seen_v:
        #         seen_v.add(v)
        #         out.extend(self._base_set(v, kind, tag))
        #     if kind == "sep":
        #         out.extend(self._sep_native(v, tag))
        for kind, dbl, client, extra, agents in MORPH_REQUEST_LEVEL:
            out.extend(self._base_set(s, kind, kind, double_space=dbl, client_override=client,
                                      extra_params=extra, agents=agents))
        ded: List[PrefixQuery] = []
        seen: Set[tuple] = set()
        for q in out:
            key = (q.query, q.cp_override, q.agents, q.client_override,
                   tuple(sorted(q.extra_params.items())) if q.extra_params else ())
            if key not in seen:
                seen.add(key)
                ded.append(q)
        return ded

    # ── PX: перенос блока ЭКСПЕРИМЕНТ ────────────────────────────────────

    def _experiments(self, s: str) -> List[PrefixQuery]:
        out: List[PrefixQuery] = []
        for ch in LETTER_SWEEP_EN:
            out.append(self._q(f"{ch} {s}", ch, f"pq_{ch}", "PX_PQ", 1, "pq_letter", ["experiment", "pq"],
                               agents=("firefox",), extra_params={"pq": s}))
        out.append(self._q(f" {s}", " ", "pq_space", "PX_PQ", 0, "pq_space", ["experiment", "pq"],
                           agents=("firefox",), extra_params={"pq": s}))
        yh = str(datetime.date.today().year)[:3]
        q = f"{yh} {s}"
        out.append(self._q(q, yh, f"year_{yh}_cp", "PX_YEAR", len(yh), "year_prefix", ["experiment", "year"]))
        out.append(self._q(q, yh, f"year_{yh}_nocp", "PX_YEAR", -1, "year_prefix", ["experiment", "year"]))
        return out

    # ── PP (v0.1): предложения Claude — заменены блоком _accepted (v0.3). Код оставлен для отката. ──
    # # ── PP: предложения Claude (в рабочую карту не входят) ───────────────
    #
    # def _proposals(self, s: str, analysis: SeedAnalysis) -> List[PrefixQuery]:
    #     out: List[PrefixQuery] = []
    #     m = ["proposal"]
    #     # PP_ZERO — перед сидом ничего не напечатано
    #     out.append(self._q(s, "", "zero_bare_cp0", "PP_ZERO", 0, "bare_cp0", m))
    #     out.append(self._q(f" {s}", " ", "zero_sp1_cp0", "PP_ZERO", 0, "sp1_cp0", m))
    #     out.append(self._q(f" {s}", " ", "zero_sp1_cp1", "PP_ZERO", 1, "sp1_cp1", m))
    #     out.append(self._q(f"  {s}", "  ", "zero_sp2_cp0", "PP_ZERO", 0, "sp2_cp0", m))
    #     out.append(self._q(f"  {s}", "  ", "zero_sp2_cp2", "PP_ZERO", 2, "sp2_cp2", m))
    #     # PP_CONN — буква через связку: "L for S", курсор после буквы
    #     for prep, pl in PREPS_EN:
    #         if prep in analysis.p_words_found:
    #             continue
    #         for L in LETTER_SWEEP_EN:
    #             out.append(self._q(f"{L} {prep} {s}", prep, f"conn_{pl}_{L}", "PP_CONN", 1, pl, m))
    #     # PP_QL — вопрос + буква: "how L S", курсор после буквы
    #     seed_words = set(analysis.words)
    #     for qw, ql in QUESTIONS_EN:
    #         if any(w in seed_words for w in qw.split()):
    #             continue
    #         for L in LETTER_SWEEP_EN:
    #             out.append(self._q(f"{qw} {L} {s}", qw, f"ql_{ql}_{L}", "PP_QL", len(qw) + 2, ql, m))
    #     return out

    # ── v0.3: семь кандидатов, принятых Andrew 06.12.2026 (все подтверждены замером) ──

    def _accepted(self, s: str, analysis: SeedAnalysis, seed_words: Set[str], seed_stems: Set[str]) -> List[PrefixQuery]:
        """
          PZ     нулевой префикс: "S", "S *", "S␣", курсор в начале строки                      3
          PCONN  буква через связку (13 предлогов):
                   conn_L     "L OP S",   курсор после буквы                                    338
                   conn_L_wc  "L * OP S", курсор после буквы                                    338
                   conn_LL    "LL OP S",  курсор после биграммы                               8 788
          PQL    вопрос + буква: "OP L S", курсор после буквы (6 вопросов)                      156
          PGAP   пустой слот после оператора: "OP␣␣S", курсор после первого пробела (33 слова)   33
          PDD    двузначное число: "DD S", курсор после числа (00–99)                           100
          PBG    (v0.4) все биграммы: "LL S", курсор после биграммы, без условия                676
        Слово-оператор, которое уже есть в сиде, пропускается (то же правило, что в PB/PC/PD).
        Варианты нулевого префикса с пробелами перед сидом и с кавычками не строятся: на замере — дубли.
        """
        out: List[PrefixQuery] = []
        m = ["accepted_v03"]

        def ok(op: str) -> bool:
            return self._check_self_match(op, seed_words, seed_stems, analysis) is None

        # PZ
        out.append(self._q(s, "", "zero_bare", "PZ", 0, "zero_bare", m))
        out.append(self._q(f"{s} *", "", "zero_star", "PZ", 0, "zero_star", m))
        out.append(self._q(f"{s} ", "", "zero_trail", "PZ", 0, "zero_trail", m))

        # PCONN
        for prep, pl in PREPS_EN:
            if not ok(prep):
                continue
            for L in LETTER_SWEEP_EN:
                out.append(self._q(f"{L} {prep} {s}", prep, f"{pl}_L_{L}", "PCONN", 1, f"conn_L:{pl}", m))
                out.append(self._q(f"{L} * {prep} {s}", prep, f"{pl}_Lwc_{L}", "PCONN", 1, f"conn_L_wc:{pl}", m))
            for L1 in LETTER_SWEEP_EN:
                for L2 in SDL_LETTERS_EN:
                    out.append(self._q(f"{L1}{L2} {prep} {s}", prep, f"{pl}_LL_{L1}{L2}", "PCONN", 2,
                                       f"conn_LL:{pl}", m))

        # PQL  (v0.5: не строится, если в сиде уже есть вопросительное слово)
        for qw, ql in QUESTIONS_EN:
            if not ok(qw) or analysis.q_words_found:
                continue
            for L in LETTER_SWEEP_EN:
                out.append(self._q(f"{qw} {L} {s}", qw, f"{ql}_L_{L}", "PQL", len(qw) + 2, f"q_L:{ql}", m))

        # PGAP
        for ops in (PREPS_EN, QUESTIONS_EN, INTENTS_EN):
            for op, label in ops:
                if not ok(op):
                    continue
                if ops is QUESTIONS_EN and analysis.q_words_found:      # v0.5: то же правило для вопросов
                    continue
                out.append(self._q(f"{op}  {s}", op, f"{label}_gap", "PGAP", len(op) + 1, "gap", m))

        # PDD
        for n in range(100):
            dd = f"{n:02d}"
            out.append(self._q(f"{dd} {s}", dd, f"dd_{dd}", "PDD", 2, "dd", m))

        # PBG (v0.4, решение Andrew 06.12.2026 «гоним все»): все 676 биграмм "LL S", курсор после биграммы,
        # без условия «первая буква вернула полный лимит». Набор запросов одинаков для всех сидов.
        for L1 in LETTER_SWEEP_EN:
            for L2 in SDL_LETTERS_EN:
                out.append(self._q(f"{L1}{L2} {s}", f"{L1}{L2}", f"bg_{L1}{L2}", "PBG", 2, "bigram",
                                   ["accepted_v04"]))
        return out

    # ── Main ─────────────────────────────────────────────────────────────

    def generate(self, seed: str, include_letters: bool = True, include_triggers: bool = True,
                 include_morph: bool = True, include_base: bool = True, include_experiments: bool = True,
                 include_accepted: bool = True) -> Tuple[SeedAnalysis, List[PrefixQuery]]:
        analysis = self.analyze_seed(seed)
        s = analysis.seed
        # v0.6 (решение Andrew 06.12.2026): длинный сид получает полную карту, как в русском префиксе —
        # там урезания по длине сида нет. Правило L6+ пришло из суффикса; строка оставлена для отката.
        # is_l6 = analysis.l_level == "L6+"
        is_l6 = False
        seed_words = set(analysis.words)
        seed_stems = {_stem(w) for w in analysis.words}
        res: List[PrefixQuery] = []

        if is_l6:
            for sym in SYMBOLS_EN:                       # L6+: только символы, одна позиция курсора
                res.extend(self._symbol_forms(s, sym["val"], sym["label"], "PA", only_pop=True))
        else:
            for sym in SYMBOLS_EN:
                res.extend(self._symbol_forms(s, sym["val"], sym["label"], "PA"))
                if sym["label"] in WILDCARD_LABELS_EN:
                    res.extend(self._wildcard_tail_forms(s, sym["val"], sym["label"]))
            # PA_num ("7 * S" × 4 cp, зеркало A_num) на исходном сиде не строится: это те же запросы,
            # что строка wcM числового блока PSD ("D * S" со всеми границами). В базовом наборе MORPH остаётся.
            # for d in DIGITS:
            #     q = f"{d} * {s}"
            #     for t, cp in (("p0", 0), ("pD", 1), ("pOp", 3), ("pS", 4)):
            #         res.append(self._q(q, d, f"num_{d}_{t}", "PA_num", cp, f"num_{t}"))
            for stype, ops in (("PB", PREPS_EN), ("PC", QUESTIONS_EN), ("PD", INTENTS_EN)):
                for op, label in ops:
                    blocked = self._check_self_match(op, seed_words, seed_stems, analysis)
                    # v0.5 (правило Andrew 06.12.2026): в сиде уже есть вопросительное слово →
                    # другие вопросительные слова перед сидом не используются
                    if stype == "PC" and analysis.q_words_found and not blocked:
                        blocked = f"seed_has_question:{analysis.q_words_found[0]}"
                    if blocked:
                        res.append(PrefixQuery(query=f"{op} {s}", suffix_val=op, suffix_label=label,
                                               suffix_type=stype, priority=0, markers=[], blocked_by=blocked))
                        continue
                    res.extend(self._operator_forms(s, op, label, stype))
            if include_letters:
                for L in LETTER_SWEEP_EN:
                    res.extend(self._letter_structures(s, L))

        res.extend(self._numeric(s))                     # для всех уровней, включая L6+ (как SD/SDL в суффиксе)

        if include_triggers and not is_l6:
            res.extend(self._triggers(s))
        if not include_base:
            res = [r for r in res if r.priority == 0]
        if include_morph and not is_l6:
            res.extend(self._morph(s, analysis.words))
        if include_experiments and include_base and not is_l6:
            res.extend(self._experiments(s))
        # if include_proposals and include_base and not is_l6:
        #     res.extend(self._proposals(s, analysis))
        # v0.3: принятые кандидаты; как и остальные нечисловые блоки — не для L6+ (правило длинных сидов не решено)
        if include_accepted and include_base and not is_l6:
            res.extend(self._accepted(s, analysis, seed_words, seed_stems))

        # Один и тот же запрос (строка, cp, client, параметры, агенты) остаётся в карте один раз — первым по порядку.
        out: List[PrefixQuery] = []
        seen: Set[tuple] = set()
        for q in res:
            if q.priority > 0:
                key = (q.query, q.cp_override, q.agents, q.client_override,
                       tuple(sorted(q.extra_params.items())) if q.extra_params else ())
                if key in seen:
                    continue
                seen.add(key)
            out.append(q)
        return analysis, out

    def human_session_queries(self, seed: str) -> List[Tuple[str, int, str]]:
        """
        v0.8 — запросы блока «человеческая сессия» префикса: [(строка, cp, метка), …].
        Состав утверждён Andrew 06.12.2026, 21:50 (до 56 запросов):
          26  "L S"     курсор после буквы            letter_<L>
           1  "S"       курсор в начале               zero
          10  "D S"     курсор после цифры            digit_<D>
          13  "* OP S"  курсор после звёздочки        star_<предлог>
           6  "OP  S"   курсор между двумя пробелами  gap_<вопрос>
        Правила карты: предлог, который уже есть в сиде, не подставляется; при вопросительном слове
        в сиде шесть вопросных запросов не строятся.
        """
        analysis = self.analyze_seed(seed)
        s = analysis.seed
        seed_words = set(analysis.words)
        seed_stems = {_stem(w) for w in analysis.words}
        out: List[Tuple[str, int, str]] = []
        for L in LETTER_SWEEP_EN:
            out.append((f"{L} {s}", 1, f"letter_{L}"))
        out.append((s, 0, "zero"))
        for d in DIGITS:
            out.append((f"{d} {s}", 1, f"digit_{d}"))
        for prep, pl in PREPS_EN:
            if self._check_self_match(prep, seed_words, seed_stems, analysis) is None:
                out.append((f"* {prep} {s}", 1, f"star_{pl}"))
        if not analysis.q_words_found:
            for qw, ql in QUESTIONS_EN:
                if self._check_self_match(qw, seed_words, seed_stems, analysis) is None:
                    out.append((f"{qw}  {s}", len(qw) + 1, f"gap_{ql}"))
        return out

    def summary(self, analysis: SeedAnalysis, queries: List[PrefixQuery]) -> Dict:
        active = [q for q in queries if q.priority > 0]
        blocked = [q for q in queries if q.priority == 0]
        by_type: Dict[str, int] = {}
        for q in active:
            by_type[q.suffix_type] = by_type.get(q.suffix_type, 0) + 1
        return {
            "seed": analysis.seed, "build": GENERATOR_BUILD, "word_count": analysis.word_count,
            "l_level": analysis.l_level, "total_generated": len(queries), "active": len(active),
            "blocked": len(blocked), "by_type": by_type,
            "blocked_details": [{"suffix": q.suffix_val, "reason": q.blocked_by} for q in blocked],
        }
