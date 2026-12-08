"""
Infix Generator EN v0.6 — английская карта инфиксного парсера (вставка МЕЖДУ словами сида).

Основа (решение Andrew 07.12.2026, 20:43): английская суффиксная карта (suffix_en_0.4) и английская
префиксная карта (prefix_en_0.8), перенесённые на место вставки внутри сида. Русский infix_generator.py
основой не взят. Русские файлы и файлы суффикса / префикса не изменены. Самодостаточный файл.

Поля запроса и их имена — как у SuffixQuery / PrefixQuery (suffix_type / suffix_label / suffix_val / variant /
cp_override / seed_variant / morph_kind / client_override / extra_params / agents): один анализ читает сырьё
трёх парсеров. Добавлены поля места вставки: gap_index, gap_left, gap_right, gap_tags, cp_tag.

────────────────────────────────────────────────────────────────────────
РЕШЕНИЯ ANDREW 07.12.2026, по которым собран файл
  20:43  основа — EN-суффикс и EN-префикс; агент opera не берётся
  21:15  место вставки выбирает пробный запрос; правила служебных слов, предлогов и цифр — метка, не запрет
  21:17  внутри названий моделей (rtx│3060, samsung│s24) тоже решает проба
  21:19, 21:35, 21:44, 22:11  поломки слова сида — отдельный блок (после совета с ChatGPT и Gemini и замера),
         пять положений курсора, буквы a–z к сломанному слову не добавляются
  22:16  блоки карты не сокращаются (буква с обвязкой, символы, триггеры, ds / youtube, цифры — целиком)
  22:19  добавлены инфиксные триггеры, инфикс v2 и плотный контакт из русского morph_generator.py
  22:22  добавлены служебные слова и пары «предлог + определитель»; триграммы и «биграмма + связка» —
         только на пробном сиде (флаги include_trigrams / include_bigram_conn, по умолчанию выключены)
  22:25  «человеческая сессия» и мобильный блок — как в префиксе, но в месте вставки, на каждом живом месте

────────────────────────────────────────────────────────────────────────
ОБОЗНАЧЕНИЯ
  Lf — часть сида слева от места вставки, R — часть справа. Сид в запросе карты всегда целиком и по порядку:
  "Lf {вставка} R". Исключения — только блоки IBRK_* (поломка слова) и ITRG_IN / ITRG_V2 / ITRG_DN (буква в
  конце сида). L — буква a–z, D — цифра, OP — слово-оператор.
  Место вставки N — промежуток после N-го слова сида; мест столько, сколько промежутков между словами.
Курсор:  pL   сразу после левого слова (до пробела)
         pG   начало места вставки (после пробела)
         pX   сразу после вставки — «вставка напечатана», правая часть — контекст
         pR   перед правой частью
         nocp параметр cp не отправляется
  cp_tag — метка курсора относительно места вставки, не зависит от длины сида.

ПОРЯДОК РАБОТЫ С ПАРСЕРОМ
  1. probe_queries(seed)                  — три пробных запроса на каждое место, все агенты
  2. парсер считает места живыми, если хотя бы один агент вернул вставку
  3. generate(seed, live_gaps={…})        — карта только по живым местам + блок поломок по всему сиду
  4. human_session_queries / mobile_block_queries — отдельные блоки на своих адресах

КАРТА НА ОДНО МЕСТО ВСТАВКИ
  IZ       пустая вставка: курсор pL и pG; "Lf␣␣R", курсор между пробелами                      ← PZ, PGAP
  IA       38 символов: "Lf {sym} R" × pG / pX / pR                                            ← Type A / PA
  IB       13 предлогов     ┐ слово-оператор в месте вставки, 6 форм, 16 запросов:              ← Type B / PB
  IC       6 вопросов       │   "Lf OP R" ×3, "Lf OP * R" ×4, "Lf * OP R" ×4,                   ← Type C / PC
  ID       9 слов намерения │   "Lf * OP * R" ×3, "Lf OP␣␣R" ×1, "Lf␣␣OP R" ×1                  ← Type D / PD
  IS       44 служебных слова┘  (артикли, вспомогательные и модальные глаголы, притяжательные,
           союзы, квантификаторы, not)                                                         v0.5
  IE       18 буквенных структур × 26 букв                                                      ← Type E / PE
  IBG      все 676 биграмм: "Lf LL R", курсор после биграммы                                    ← X_BG / PBG
  ICONN    буква + связка: "Lf L OP R", "Lf L * OP R" (13 предлогов); слово + буква: "Lf OP L R"
           (все слова-операторы и служебные слова), курсор после буквы                          ← PCONN / PQL
  IPAIR    предлог + определитель: "Lf with no│ R", 13 × 20                                     v0.5
  ISD      цифра: 12 строк × границы внутри места вставки × 10 цифр                             ← SD / PSD
  ISDL     цифра + буква: "Lf D L R", "Lf DL R", "Lf L D R", "Lf D L * R" × 10 × 26             ← SDL / PSDL
  IDD      двузначное число: "Lf DD R", курсор после числа                                      ← PDD
  ITRG     символьные триггеры в месте вставки: "Lf␣␣{sym} L R", заглавная буква, цифра, точка,
           неразрывный пробел, символ + предлог                                                 ← TRG / PTRG
  ITRG_IN  символ в месте вставки, буква в конце сида: "Lf {sym} R L", курсор на символе        ← morph RU
  ITRG_V2  "Lf␣␣{sym}␣␣R L", "Lf␣␣{sym} {prep}␣␣R L", заглавная буква                           ← morph RU
  ITRG_DN  плотный контакт: "Lf{sym}␣␣R L", "Lf {sym}{prep}␣␣R L"                               ← morph RU
  IMORPH   уровень запроса на исходном сиде: double_space, ds_it, ds_sh, client_yt — каждый через
           базовый набор (буквы IM_E, wildcard IM_A, цифры IM_num)                              ← MORPH / PMORPH
  IX_PQ    "Lf L R" (курсор после буквы) и "Lf␣␣R" с параметром pq=сид, агент firefox           ← X_PQ / PX_PQ
  IX_YEAR  "Lf 202 R" — год без последней цифры                                                 ← X_YEAR / PX_YEAR
  ITG      все 17 576 триграмм "Lf LLL R"            ┐ только при include_trigrams /
  IBGC     биграмма + связка "Lf LL OP R", 676 × 13  ┘ include_bigram_conn (пробный сид)

БЛОК ПОЛОМОК СЛОВА — один раз на сид (не на место)
  По очереди ломается каждое слово и каждая граница между словами, одна поломка на запрос; каталог —
  word_breakages() / model_breakages() / BOUNDARY_KINDS_EN. Пять положений курсора:
  IBRK_G  в месте вставки рядом со сломанным словом (только живые места)
  IBRK_B  в месте поломки
  IBRK_SFX в конце строки; в конце строки после пробела
  IBRK_PFX в начале строки
  Подсказки блока — сырьё для трёх карт: давший эффект вариант Andrew переносит в карты суффикса и префикса.

ОТДЕЛЬНЫЕ БЛОКИ (исполняет парсер на своих адресах)
  human_session_queries()  на каждое живое место 26 букв, пустая вставка, 10 цифр, 13 предлогов со звёздочкой,
                           6 вопросов; затем пары «напечатал с пробелом → убрал» (второй запрос с gs_mss)
  mobile_block_queries()   на каждое живое место 26 букв и пустая вставка; шесть вариантов задаёт парсер

Отключённый код прежних версий (v0.1 — правила мест как запрет; v0.2 — тройки «человеческой сессии») оставлен в
файле для отката и не вызывается. v0.7 (08.12.2026): блоки поломок v0.2 — три поломки × 26 букв в каждом месте
вставки (_breakage) и буква через пробел на краях сида × 26 букв (_edge_breakage) — снова включены и идут вместе
с блоком поломок v0.3.
"""

import datetime
import re
from typing import List, Dict, Tuple, Set, Optional
from dataclasses import dataclass, field

try:
    from nltk.stem.snowball import SnowballStemmer
    _STEMMER = SnowballStemmer("english")
except Exception:
    _STEMMER = None

# GENERATOR_BUILD = "infix_en_0.6"
GENERATOR_BUILD = "infix_en_0.7"   # v0.7: блоки поломок v0.2 (× 26 букв в месте и на краях) снова включены

# ── наборы слов и символов: те же, что в suffix_generator_en.py / prefix_generator_en.py ──
SYMBOLS_EN = [
    ("*", "wildcard"), (" *", "double_space"), ("  *", "triple_space"), ("* *", "double_wildcard"),
    ("* * *", "triple_wildcard"), ("* * * *", "quad_space"), ("**", "double_asterisk"), ("***", "triple_asterisk"),
    ("-", "hyphen"), (".", "dot"), ("/", "slash"), (":", "colon"), ("_", "underscore"), (",", "comma"),
    ("?", "question_mark"), ("'", "apostrophe"), ("(", "lparen"), (")", "rparen"), ("+", "plus"), ("@", "at"),
    ("%", "percent"), ("$", "dollar"), ('"', "quote"), ("&", "ampersand"), ("!", "exclamation"), ("#", "hash"),
    ("=", "equal"), ("~", "tilde"), ("|", "pipe"), ("\\", "backslash"), (";", "semicolon"), ("[", "lbracket"),
    ("]", "rbracket"), ("{", "lbrace"), ("}", "rbrace"), ("<", "less"), (">", "greater"), ("^", "caret"),
]
WILDCARD_LABELS_EN = {"wildcard", "double_space", "triple_space", "double_wildcard",
                      "triple_wildcard", "quad_space", "double_asterisk", "triple_asterisk"}

PREPS_EN = [("in", "prep_in"), ("on", "prep_on"), ("for", "prep_for"), ("with", "prep_with"),
            ("from", "prep_from"), ("under", "prep_under"), ("without", "prep_without"),
            ("of", "prep_of"), ("to", "prep_to"), ("by", "prep_by"), ("at", "prep_at"),
            ("about", "prep_about"), ("near", "prep_near")]
QUESTIONS_EN = [("how", "q_how"), ("which", "q_which"), ("what", "q_what"), ("where", "q_where"),
                ("how much", "q_how_much"), ("why", "q_why")]
INTENTS_EN = [("buy", "fin_buy"), ("price", "fin_price"), ("cost", "fin_cost"), ("reviews", "fin_reviews"),
              ("alternatives", "fin_alternatives"), ("and", "fin_and"), ("vs", "fin_vs"),
              ("instead of", "fin_instead_of"), ("problems", "fin_problems")]      # состав префикса v0.7

# v0.5 — служебные слова закрытых классов (решение Andrew 07.12.2026, 22:22: «хорошо делай»).
# Замер 07.12: "Lf not│ R" дал 10–12 новых вставок, the / my / are — по 0–2; "Lf with no│ R", "Lf for a│ R" — 6 на трёх сидах.
SERVICE_CLASSES_EN = (
    ("art",   ("a", "an", "the")),
    ("aux",   ("is", "are", "was", "were", "be", "do", "does", "did", "have", "has", "had")),
    ("modal", ("can", "could", "will", "would", "should", "may", "might", "must")),
    ("poss",  ("my", "your", "his", "her", "its", "our", "their")),
    ("conj",  ("or", "but", "if", "so")),                      # and — уже в INTENTS_EN
    ("quant", ("all", "any", "some", "no", "more", "most", "many", "each", "every", "both")),
    ("neg",   ("not",)),
)
SERVICE_EN = [(w, f"svc_{cls}_{w}") for cls, ws in SERVICE_CLASSES_EN for w in ws]
# пары «предлог + определитель»: после предлога ставятся артикли, притяжательные и квантификаторы
PAIR_SECOND_EN = [(w, cls) for cls, ws in SERVICE_CLASSES_EN if cls in ("art", "poss", "quant") for w in ws]

Q_WORDS_EN = {"how", "what", "which", "where", "why", "when", "who", "whose", "whom"}
PREP_SET_EN = {"in", "on", "at", "for", "with", "from", "to", "of", "by",
               "near", "under", "over", "without", "about", "after", "before",
               "between", "through", "into", "during", "around", "via", "per"}

LETTER_SWEEP_EN = list("scpdbramtfiehgluwonvjkqyzx")
SDL_LETTERS_EN = list("abcdefghijklmnopqrstuvwxyz")
DIGITS = [str(i) for i in range(10)]

MORPH_REQUEST_LEVEL = [
    ("double_space", True,  None,      None,         ("chrome", "firefox")),
    ("ds_it",        False, None,      {"ds": "it"}, ("chrome", "firefox")),
    ("ds_sh",        False, None,      {"ds": "sh"}, ("chrome", "firefox")),
    ("client_yt",    False, "youtube", None,         ("chrome",)),
]


def _stem(word: str) -> str:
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
class Gap:
    index: int          # номер места вставки среди построенных, с 1
    word_pos: int       # после какого слова сида (с 1)
    left: str           # Lf
    right: str          # R
    tags: List[str] = field(default_factory=list)   # v0.2: метки места (digit_glue, digit_left, prep_glue, question_head) — в трейс


@dataclass
class SeedAnalysis:
    seed: str
    words: List[str]
    word_count: int
    p_words_found: List[str] = field(default_factory=list)
    q_words_found: List[str] = field(default_factory=list)
    gaps: List[Gap] = field(default_factory=list)
    skipped_gaps: List[Tuple[int, str]] = field(default_factory=list)   # (после какого слова, причина)


@dataclass
class InfixQueryEN:
    query: str
    suffix_val: str
    suffix_label: str
    suffix_type: str
    priority: int
    markers: List[str]
    blocked_by: Optional[str] = None
    cp_override: Optional[int] = None
    variant: Optional[str] = None
    is_new_research: bool = False
    agents: tuple = ("chrome", "firefox")
    seed_variant: str = ""
    morph_kind: str = ""
    client_override: Optional[str] = None
    extra_params: Optional[dict] = None
    gap_index: int = 0
    gap_left: str = ""
    gap_right: str = ""
    cp_tag: str = ""        # метка курсора относительно места вставки (не зависит от длины сида)
    gap_tags: List[str] = field(default_factory=list)   # v0.2: метки места вставки (правила — метка, не запрет)


# ── v0.1 (правила как запрет) — оставлено для отката ──
# ══════════════════════════════════════════════
# ПРАВИЛА МЕСТ ВСТАВКИ — ЧЕРНОВИК. Каждое правило отключается флагом, чтобы посчитать объём с ним и без него.
# ══════════════════════════════════════════════
#
# RULES_DEFAULT = {
#     "digit_glue": True,      # слово с цифрой не отрывается от слова перед ним: rtx│3060, galaxy│s21, epson│et-2850
#     "prep_glue": True,       # предлог не отрывается от слова после него: from│uk, near│me, to│replace
#     "question_head": True,   # после вопросительного слова место вставки не строится: how│much, what│is
# }
#
#
# def gaps_for_seed(words: List[str], rules: Optional[dict] = None) -> Tuple[List[Gap], List[Tuple[int, str]]]:
#     r = dict(RULES_DEFAULT)
#     if rules:
#         r.update(rules)
#     gaps: List[Gap] = []
#     skipped: List[Tuple[int, str]] = []
#     for k in range(1, len(words)):
#         a, b = words[k - 1], words[k]
#         reason = None
#         if r["digit_glue"] and re.search(r"\d", b):
#             reason = "digit_glue"
#         elif r["prep_glue"] and a in PREP_SET_EN:
#             reason = "prep_glue"
#         elif r["question_head"] and a in Q_WORDS_EN:
#             reason = "question_head"
#         if reason:
#             skipped.append((k, reason))
#             continue
#         gaps.append(Gap(index=len(gaps) + 1, word_pos=k, left=" ".join(words[:k]), right=" ".join(words[k:])))
#     return gaps, skipped
#
#


# ══════════════════════════════════════════════
# МЕСТА ВСТАВКИ — v0.2
# Решения Andrew 07.12.2026:
#   21:15 — место вставки выбирает пробный запрос; правила служебных слов и предлогов — метка в трейсе, не запрет.
#   21:17 — внутри названий моделей (rtx│3060, samsung│s24) тоже решает проба; метка в трейсе.
# Поэтому места строятся между ВСЕМИ соседними словами, номер места = номер слова слева (не зависит от пробы).
# Флаг правила = True возвращает старое поведение «запрет» (нужно только для подсчёта объёма по сценариям).
# ══════════════════════════════════════════════

RULES_DEFAULT = {
    "digit_glue": False,     # справа слово с цифрой: rtx│3060, galaxy│s21, epson│et-2850
    "prep_glue": False,      # слева предлог: from│uk, near│me, to│replace
    "question_head": False,  # слева вопросительное слово: how│much, what│is
}

PROBE_LETTERS_EN = ("a", "s")            # пробные запросы: пустая вставка + две буквы (замер 07.12: те же 36 живых мест)


def gap_tags(a: str, b: str) -> List[str]:
    tags: List[str] = []
    if re.search(r"\d", b):
        tags.append("digit_glue")
    if re.search(r"\d", a):
        tags.append("digit_left")
    if a in PREP_SET_EN:
        tags.append("prep_glue")
    if a in Q_WORDS_EN:
        tags.append("question_head")
    return tags


def gaps_for_seed(words: List[str], rules: Optional[dict] = None) -> Tuple[List[Gap], List[Tuple[int, str]]]:
    r = dict(RULES_DEFAULT)
    if rules:
        r.update(rules)
    gaps: List[Gap] = []
    skipped: List[Tuple[int, str]] = []
    for k in range(1, len(words)):
        a, b = words[k - 1], words[k]
        tags = gap_tags(a, b)
        banned = [t for t in tags if r.get(t)]
        if banned:
            skipped.append((k, banned[0]))
            continue
        gaps.append(Gap(index=k, word_pos=k, left=" ".join(words[:k]), right=" ".join(words[k:]), tags=tags))
    return gaps, skipped


# Поломки слова сида (решение Andrew 07.12.2026, 21:19 и 21:35 — «тестировать, блок не убирать»)
BREAK_KINDS_EN = ("cut1", "cut1_sp", "typo")     # срез последней буквы · срезанная буква через пробел · удвоение первой
EDGE_BREAK_KINDS_EN = ("cut1_sp",)                # на краях сида (хвост и начало): только то, чего не было в картах суффикса и префикса


# ══════════════════════════════════════════════
# КАТАЛОГ ПОЛОМОК v0.3 — решение Andrew 07.12.2026, 22:11 («да» на состав после совета с ChatGPT и Gemini)
# Одна поломка на запрос. Буквы a–z к сломанному слову НЕ добавляются (замеры: пусто в 17 запросах из 18).
# Каждая функция: слово → [(kind, сломанное слово, смещение места поломки от начала слова)].
# ══════════════════════════════════════════════

QWERTY_ROWS = ("qwertyuiop", "asdfghjkl", "zxcvbnm")
VOWELS_EN = "aeiou"
DIACRITIC_EN = {"a": "á", "e": "é", "i": "í", "o": "ó", "u": "ú"}
LAT2CYR_EN = {"a": "а", "e": "е", "o": "о", "p": "р", "c": "с", "y": "у", "x": "х"}     # как в suffix_generator_en.LAT2CYR
LEET_EN = (("o", "0"), ("i", "1"), ("e", "3"), ("a", "4"), ("s", "5"))
PHONETIC_PAIRS_EN = (("tion", "shun"), ("ph", "f"), ("ck", "k"), ("gh", "g"), ("wh", "w"),
                     ("ee", "ea"), ("ea", "ee"), ("ou", "u"), ("oo", "u"))
PHONETIC_SINGLE_EN = (("c", "k"), ("k", "c"))
BOUNDARY_KINDS_EN = (("merge", ""), ("hyphen", "-"), ("plus", "+"), ("underscore", "_"))


def _key_neighbor(ch: str) -> str:
    for row in QWERTY_ROWS:
        i = row.find(ch)
        if i >= 0:
            return row[i + 1] if i + 1 < len(row) else row[i - 1]
    return ch


def _mid(w: str) -> int:
    return (len(w) + 1) // 2


def _mid_vowel(w: str) -> int:
    """Индекс гласной, ближайшей к середине слова (-1, если гласных нет)."""
    m = (len(w) - 1) / 2
    idx = [i for i, ch in enumerate(w) if ch in VOWELS_EN]
    return min(idx, key=lambda i: (abs(i - m), i)) if idx else -1


def word_breakages(w: str) -> List[Tuple[str, str, str, int]]:
    """→ [(группа, kind, сломанное слово, смещение места поломки)] для латинского слова от 3 букв."""
    n, h = len(w), _mid(w)
    out: List[Tuple[str, str, str, int]] = []

    def add(group: str, kind: str, nw: str, off: int):
        if nw and nw != w:
            out.append((group, kind, nw, off))

    # 1. границы слова
    add("bound", "sp_first", f"{w[0]} {w[1:]}", 1)                 # i│ phone
    add("bound", "sp_mid", f"{w[:h]} {w[h:]}", h)                  # iph│ one
    add("bound", "sp_last", f"{w[:-1]} {w[-1]}", n - 1)            # iphon│ e
    add("bound", "hy_mid", f"{w[:h]}-{w[h:]}", h)                  # iph│-one
    add("bound", "poss", w + ("'" if w.endswith("s") else "'s"), n)    # iphone│'s
    # 2. обрыв слова
    add("trunc", "cut1", w[:-1], n - 1)
    if n > 4:
        add("trunc", "cut2", w[:-2], n - 2)
    c75, c50 = -(-3 * n // 4), h
    add("trunc", "cut75", w[:c75], c75)
    add("trunc", "cut50", w[:c50], c50)
    # 3. опечатки: начало, середина, конец слова
    for pos, i in (("first", 0), ("mid", h - 1), ("pen", n - 2)):
        add("typo", f"del_{pos}", w[:i] + w[i + 1:], i)                             # пропуск буквы
    for pos, i in (("first", 0), ("mid", h - 1), ("last", n - 2)):
        if w[i] != w[i + 1]:
            add("typo", f"tp_{pos}", w[:i] + w[i + 1] + w[i] + w[i + 2:], i + 1)    # перестановка соседних
    for pos, i in (("first", 0), ("mid", h - 1), ("last", n - 1)):
        add("typo", f"key_{pos}", w[:i] + _key_neighbor(w[i]) + w[i + 1:], i + 1)   # соседняя клавиша
        add("typo", f"dbl_{pos}", w[:i + 1] + w[i] + w[i + 1:], i + 1)              # удвоение
    for i in range(n - 1):
        if w[i] == w[i + 1]:
            add("typo", "undbl", w[:i] + w[i + 1:], i + 1)                          # снятие удвоения
            break
    v = _mid_vowel(w)
    if v >= 0:
        nv = VOWELS_EN[(VOWELS_EN.index(w[v]) + 1) % len(VOWELS_EN)]
        add("typo", "vowel", w[:v] + nv + w[v + 1:], v + 1)                         # замена гласной
    for a, b in PHONETIC_PAIRS_EN:
        i = w.find(a)
        if i >= 0:
            add("typo", f"phon_{a}_{b}", w[:i] + b + w[i + len(a):], i + len(b))
            break
    for a, b in PHONETIC_SINGLE_EN:
        i = w.find(a)
        if i >= 0:
            add("typo", f"phon_{a}_{b}", w[:i] + b + w[i + 1:], i + 1)
            break
    # 4. формы слова
    e = w.endswith("e")
    if w.endswith("s"):
        if n > 3:
            add("form", "un_s", w[:-1], n - 1)
    else:
        add("form", "add_s", w + "s", n + 1)
    add("form", "add_es", w + "es", n + 2)
    add("form", "add_ing", (w[:-1] if e else w) + "ing", len((w[:-1] if e else w) + "ing"))
    add("form", "add_ed", w + ("d" if e else "ed"), len(w + ("d" if e else "ed")))
    add("form", "add_er", w + ("r" if e else "er"), len(w + ("r" if e else "er")))
    # 5. символы
    add("symbol", "upper", w.upper(), n)
    if v >= 0:
        add("symbol", "diac", w[:v] + DIACRITIC_EN[w[v]] + w[v + 1:], v + 1)
    for i, ch in enumerate(w):
        if ch in LAT2CYR_EN:
            add("symbol", "lat2cyr", w[:i] + LAT2CYR_EN[ch] + w[i + 1:], i + 1)
            break
    add("symbol", "zw_mid", f"{w[:h]}​{w[h:]}", h)
    for a, b in LEET_EN:
        i = w.find(a)
        if i >= 0:
            add("symbol", f"leet_{a}{b}", w[:i] + b + w[i + 1:], i + 1)
            break
    return out


def model_breakages(w: str) -> List[Tuple[str, str, str, int]]:
    """Слово с цифрой (s24, et-2850): пробел и дефис на стыке буквы и цифры; снятие и замена своего дефиса."""
    out: List[Tuple[str, str, str, int]] = []
    for i in range(1, len(w)):
        a, b = w[i - 1], w[i]
        if (a.isalpha() and b.isdigit()) or (a.isdigit() and b.isalpha()):
            out.append(("model", "ld_space", f"{w[:i]} {w[i:]}", i))          # s│ 24
            out.append(("model", "ld_hyphen", f"{w[:i]}-{w[i:]}", i))         # s│-24
            break
    i = w.find("-")
    if 0 < i < len(w) - 1:
        out.append(("model", "hy_drop", w[:i] + w[i + 1:], i))                # et│2850
        out.append(("model", "hy_space", f"{w[:i]} {w[i + 1:]}", i))          # et│ 2850
    return out



def _breakable(w: str) -> bool:
    """Как в suffix_generator_en._morph_seed_variants: латинское слово от 3 букв, не предлог и не вопросительное."""
    return w.isascii() and w.isalpha() and len(w) > 2 and w not in PREP_SET_EN and w not in Q_WORDS_EN


def _break_word(w: str, kind: str) -> Tuple[str, int]:
    """→ (сломанное слово, смещение места поломки от начала слова)."""
    if kind == "cut1":
        return w[:-1], len(w) - 1                 # iphone → iphon│
    if kind == "cut1_sp":
        return f"{w[:-1]} {w[-1]}", len(w) - 1    # iphone → iphon│ e
    if kind == "typo":
        return w[0] + w, 1                        # iphone → i│iphone
    raise ValueError(kind)


class InfixGeneratorEN:

    def __init__(self, lang: str = "en", rules: Optional[dict] = None):
        self.lang = lang
        self.rules = rules

    def analyze_seed(self, seed: str) -> SeedAnalysis:
        s = " ".join(seed.lower().split())
        words = s.split()
        a = SeedAnalysis(seed=s, words=words, word_count=len(words))
        a.p_words_found = [w for w in words if w in PREP_SET_EN]
        a.q_words_found = [w for w in words if w in Q_WORDS_EN]
        a.gaps, a.skipped_gaps = gaps_for_seed(words, self.rules)
        return a

    @staticmethod
    def _check_self_match(op: str, seed_words: Set[str], seed_stems: Set[str], analysis: SeedAnalysis) -> Optional[str]:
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

    # ── сборка одного запроса ────────────────────────────────────────────

    @staticmethod
    def _mk(gap: Gap, mid: str, cp_rel: Optional[int], val: str, label: str, stype: str, variant: str,
            cp_name: str, markers=None, glue_left: bool = False, glue_right: bool = False, **kw) -> InfixQueryEN:
        """
        Запрос "Lf{sepL}{mid}{sepR}R". cp_rel — позиция курсора ВНУТРИ mid (0 = pG, len(mid) = конец вставки),
        -1 = pL (сразу после левого слова), len(mid)+1 = pR; None = cp не отправляется.
        glue_left / glue_right — вставка слитно с левым / правым словом (без пробела).
        """
        sep_l = "" if glue_left else " "
        sep_r = "" if glue_right else " "
        q = f"{gap.left}{sep_l}{mid}{sep_r}{gap.right}"
        g0 = len(gap.left) + len(sep_l)                 # начало вставки в строке
        if cp_rel is None:
            cp, tag = -1, "nocp"
        else:
            cp = g0 + cp_rel
            tag = f"g{cp_rel:+d}" if cp_rel != 0 else "g0"
        return InfixQueryEN(query=q, suffix_val=val, suffix_label=f"g{gap.index}|{label}", suffix_type=stype,
                            priority=1, markers=list(markers or []), cp_override=cp, variant=variant,
                            gap_index=gap.index, gap_left=gap.left, gap_right=gap.right,
                            cp_tag=f"{cp_name}@{tag}", **kw)

    # ── IZ ───────────────────────────────────────────────────────────────

    def _zero(self, gap: Gap) -> List[InfixQueryEN]:
        out = []
        # сид без изменений: вставка пустая, слова разделяет один пробел
        out.append(self._zero_plain(gap, -1, "zero_pL", "pL"))
        out.append(self._zero_plain(gap, 0, "zero_pG", "pG"))
        # двойной пробел, курсор между пробелами
        q = f"{gap.left}  {gap.right}"
        out.append(InfixQueryEN(query=q, suffix_val=" ", suffix_label=f"g{gap.index}|zero_slot", suffix_type="IZ",
                                priority=1, markers=["zero"], cp_override=len(gap.left) + 1, variant="zero_slot",
                                gap_index=gap.index, gap_left=gap.left, gap_right=gap.right, cp_tag="pSlot@g0"))
        return out

    @staticmethod
    def _zero_plain(gap: Gap, rel: int, label: str, cp_name: str) -> InfixQueryEN:
        q = f"{gap.left} {gap.right}"
        cp = len(gap.left) + 1 + rel            # rel=-1 → pL, rel=0 → pG
        return InfixQueryEN(query=q, suffix_val="", suffix_label=f"g{gap.index}|{label}", suffix_type="IZ",
                            priority=1, markers=["zero"], cp_override=cp, variant=label,
                            gap_index=gap.index, gap_left=gap.left, gap_right=gap.right,
                            cp_tag=f"{cp_name}@g{rel:+d}" if rel else f"{cp_name}@g0")

    # ── IA ───────────────────────────────────────────────────────────────

    def _symbols(self, gap: Gap, stype: str = "IA", only_wildcards: bool = False) -> List[InfixQueryEN]:
        out = []
        for val, label in SYMBOLS_EN:
            if only_wildcards and label not in WILDCARD_LABELS_EN:
                continue
            n = len(val)
            for name, rel in (("pG", 0), ("pX", n), ("pR", n + 1)):
                out.append(self._mk(gap, val, rel, val, f"{label}_{name}", stype, name, name, ["symbol"]))
        return out

    # ── IB / IC / ID ─────────────────────────────────────────────────────

    def _operator_forms(self, gap: Gap, op: str, label: str, stype: str) -> List[InfixQueryEN]:
        lo = len(op)
        forms = [
            ("plain", op,            [("pG", 0), ("pX", lo), ("pR", lo + 1)]),
            ("wcA",   f"{op} *",     [("pX", lo), ("pWc", lo + 1), ("pWcE", lo + 2), ("pR", lo + 3)]),
            ("wcB",   f"* {op}",     [("pWcE", 1), ("pOpB", 2), ("pX", 2 + lo), ("pR", 3 + lo)]),
            ("wcAB",  f"* {op} *",   [("pWcE", 1), ("pX", 2 + lo), ("pWc2E", 4 + lo)]),
            ("slotA", f"{op} ",      [("pSlot", lo + 1)]),          # "Lf OP␣␣R": курсор после первого пробела
            ("slotB", f" {op}",      [("pSlot", 0)]),               # "Lf␣␣OP R": курсор между двумя пробелами
        ]
        out = []
        for form, mid, cps in forms:
            for name, rel in cps:
                out.append(self._mk(gap, mid, rel, op, f"{label}_{form}_{name}", stype, f"{form}_{name}", name,
                                    ["operator"]))
        return out

    # ── IE ───────────────────────────────────────────────────────────────

    def _letter_structures(self, gap: Gap, L: str, stype: str = "IE") -> List[InfixQueryEN]:
        out = []

        def sq(mid: str, rel: Optional[int], name: str, cp_name: str, **kw):
            out.append(self._mk(gap, mid, rel, L, f"{L}_{name}", stype, name, cp_name, ["letter_sweep"], **kw))

        sq(L, 1, "plain_pX", "pX")                     # Lf a| R        ← главная
        sq(L, 0, "plain_pG", "pG")                     # Lf |a R
        sq(L, 2, "plain_pR", "pR")                     # Lf a |R
        sq(L, None, "plain_nocp", "nocp")              # Lf a R
        sq(f"{L}*", 2, "Lstar_pX", "pX")               # Lf a*| R
        sq(f"{L} *", 1, "Lwc_pX", "pX")                # Lf a| * R
        sq(f"{L} *", 2, "Lwc_pWc", "pWc")              # Lf a |* R
        sq(f"{L} *", 4, "Lwc_pR", "pR")                # Lf a * |R
        sq(f"* {L}", 3, "wcL_pX", "pX")                # Lf * a| R
        sq(f"* {L}", 1, "wcL_pWcE", "pWcE")            # Lf *| a R
        sq(f"* {L} *", 3, "sandwich_pX", "pX")         # Lf * a| * R
        sq(f"- {L}", 3, "hyp_L_pX", "pX")              # Lf - a| R
        sq(f"{L} -", 1, "L_hyp_pX", "pX")              # Lf a| - R
        sq(f"-{L}", 2, "hypd_pX", "pX", glue_left=True)   # Lf-a| R
        sq(f": {L}", 3, "col_L_pX", "pX")              # Lf : a| R
        sq(f"{L} :", 1, "L_col_pX", "pX")              # Lf a| : R
        sq(f" {L}", 2, "lead_pX", "pX")                # Lf␣␣a| R
        sq(f"{L} ", 1, "trail_pX", "pX")               # Lf a|␣␣R
        return out

    # ── IBG / ICONN / IDD ────────────────────────────────────────────────

    def _accepted(self, gap: Gap, analysis: SeedAnalysis, seed_words: Set[str], seed_stems: Set[str]) -> List[InfixQueryEN]:
        out: List[InfixQueryEN] = []

        def ok(op: str) -> bool:
            return self._check_self_match(op, seed_words, seed_stems, analysis) is None

        for L1 in LETTER_SWEEP_EN:
            for L2 in SDL_LETTERS_EN:
                out.append(self._mk(gap, f"{L1}{L2}", 2, f"{L1}{L2}", f"bg_{L1}{L2}", "IBG", "bigram", "pX", ["bigram"]))
        for prep, pl in PREPS_EN:
            if not ok(prep):
                continue
            for L in LETTER_SWEEP_EN:
                out.append(self._mk(gap, f"{L} {prep}", 1, prep, f"{pl}_L_{L}", "ICONN", f"conn_L:{pl}", "pX", ["conn"]))
                out.append(self._mk(gap, f"{L} * {prep}", 1, prep, f"{pl}_Lwc_{L}", "ICONN", f"conn_L_wc:{pl}", "pX", ["conn"]))
        for ops in (PREPS_EN, QUESTIONS_EN, INTENTS_EN, SERVICE_EN):
            for op, label in ops:
                if not ok(op):
                    continue
                if ops is QUESTIONS_EN and analysis.q_words_found:
                    continue
                for L in LETTER_SWEEP_EN:
                    out.append(self._mk(gap, f"{op} {L}", len(op) + 2, op, f"{label}_opL_{L}", "ICONN",
                                        f"op_L:{label}", "pX", ["conn"]))
        for n in range(100):
            dd = f"{n:02d}"
            out.append(self._mk(gap, dd, 2, dd, f"dd_{dd}", "IDD", "dd", "pX", ["numeric"]))
        return out

    # ── ISD / ISDL ───────────────────────────────────────────────────────

    def _numeric(self, gap: Gap) -> List[InfixQueryEN]:
        out: List[InfixQueryEN] = []
        # (имя, вставка, слитно слева, слитно справа)
        SPECS = [
            ("plain", "{D}", False, False), ("nospL", "{D}", True, False), ("nospR", "{D}", False, True),
            ("wcA", "{D} *", False, False), ("wcB", "* {D}", False, False), ("Dstar", "{D}*", False, False),
            ("starD", "*{D}", False, False), ("wcAB", "* {D} *", False, False), ("dwc", "** {D}", False, False),
            ("hyp", "- {D}", False, False), ("hypd", "-{D}", True, False), ("col", ": {D}", True, False),
        ]
        for name, tmpl, gl, gr in SPECS:
            for D in DIGITS:
                mid = tmpl.replace("{D}", D)
                rels: List[Optional[int]] = [None, 0]
                for i, ch in enumerate(mid):
                    if ch in " *-:":
                        rels.extend([i, i + 1])
                rels.append(len(mid))
                if not gr:
                    rels.append(len(mid) + 1)
                if not gl:
                    rels.append(-1)
                seen: List[Optional[int]] = []
                for rel in rels:
                    if rel not in seen:
                        seen.append(rel)
                for rel in seen:
                    tag = "nocp" if rel is None else ("m1" if rel == -1 else str(rel))
                    out.append(self._mk(gap, mid, rel, D, f"{D}_{name}_c{tag}", "ISD", name, "c", ["numeric"],
                                        glue_left=gl, glue_right=gr, is_new_research=True))
        for L in SDL_LETTERS_EN:
            for D in DIGITS:
                v = f"{D}_{L}"
                out.append(self._mk(gap, f"{D} {L}", 3, v, f"{D}_{L}_dl_pX", "ISDL", "dl", "pX", ["numeric"], is_new_research=True))
                out.append(self._mk(gap, f"{D} {L}", 1, v, f"{D}_{L}_dl_pD", "ISDL", "dl", "pD", ["numeric"], is_new_research=True))
                out.append(self._mk(gap, f"{D} {L}", None, v, f"{D}_{L}_dl_nocp", "ISDL", "dl", "nocp", ["numeric"], is_new_research=True))
                out.append(self._mk(gap, f"{D}{L}", 2, v, f"{D}_{L}_dlj_pX", "ISDL", "dl_joined", "pX", ["numeric"], is_new_research=True))
                out.append(self._mk(gap, f"{L} {D}", 3, v, f"{D}_{L}_ld_pX", "ISDL", "ld", "pX", ["numeric"], is_new_research=True))
                out.append(self._mk(gap, f"{D} {L} *", 3, v, f"{D}_{L}_dlwc_pX", "ISDL", "dl_wc", "pX", ["numeric"], is_new_research=True))
        return out

    # ── ITRG ─────────────────────────────────────────────────────────────

    def _triggers(self, gap: Gap) -> List[InfixQueryEN]:
        """Зеркало TRG суффикса ("S␣␣{sym} L", курсор на символе) в месте вставки: "Lf␣␣{sym} L R"."""
        SYMBOLS = ['"', '(', '/', '+', '#', '?', '!', '-', '.', ':', '_', '[']
        out: List[InfixQueryEN] = []

        def sn(sym):
            return sym if sym.isalnum() else hex(ord(sym))[2:]

        def mk(mid, rel, sym, label, variant):
            out.append(self._mk(gap, mid, rel, sym, f"trg_{label}", "ITRG", variant, "t", ["trigger"]))

        for sym in SYMBOLS:
            for L in LETTER_SWEEP_EN:
                mid = f" {sym} {L}"
                mk(mid, 1, sym, f"{sn(sym)}_lo_{L}", "cp_sym")             # Lf␣␣|( a R — на символе
                mk(mid, 0, sym, f"{sn(sym)}_lo_{L}_dm1", "cp_sym_m1")      # на пробеле перед символом
            for L in LETTER_SWEEP_EN:
                mk(f" {sym} {L.upper()}", 1, sym, f"{sn(sym)}_up_{L.upper()}", "cp_sym_upper")
        for D in DIGITS:
            for L in LETTER_SWEEP_EN:
                mk(f" {D} {L}", 1, D, f"dig_{D}_{L}", "digit_trigger")
        for L in LETTER_SWEEP_EN:
            out.append(self._mk(gap, f".  {L}", 0, ".", f"trg_dot_nospace_{L}", "ITRG", "dot_prefix", "t",
                                ["trigger"], glue_left=True))
        for sym in (":", "(", "#"):
            for L in LETTER_SWEEP_EN[:10]:
                mk(f"\xa0{sym} {L}", 1, sym, f"alt_{sn(sym)}_{L}", "alt_space")
        PAIRS = [("(", "for", "lparen_for"), ("+", "from", "plus_from"), (":", "at", "colon_at"),
                 ("(", "of", "lparen_of"), ("/", "without", "slash_without"), ("[", "after", "lbracket_after"),
                 ("+", "with", "plus_with"), ("(", "on", "lparen_on"), (":", "by", "colon_by"),
                 ("/", "in", "slash_in"), ("(", "before", "lparen_before"), ("+", "to", "plus_to")]
        done: Set[str] = set()
        for sym, prep, pl in PAIRS:
            if sym not in done:
                done.add(sym)
                mk(f" {sym}", 1, sym, f"sp_{sn(sym)}_sym_only", "sym_only")
            mid = f" {sym} {prep}"
            mk(mid, len(mid) - 1, sym, f"sp_{pl}_prep_only", "prep_only")
            for L in LETTER_SWEEP_EN:
                mk(f"{mid} {L}", len(mid) - 1, sym, f"sp_{pl}_{L}", "prep_letter")
        return out

    # ── ITRG_IN / ITRG_V2 / ITRG_DN (v0.4): инфиксные триггеры из morph_generator.py ──

    def _infix_triggers(self, gap: Gap) -> List[InfixQueryEN]:
        """
        Решение Andrew 07.12.2026, 22:19 («добавляй»). Перенос трёх блоков morph_generator._build_trigger_queries,
        которые при переносе суффикса были отложены как «территория инфикса»: символ стоит в месте вставки,
        буква — в КОНЦЕ сида, курсор — в месте вставки (на символе или на предлоге).
          ITRG_IN  "Lf {sym} R" и "Lf {sym} R L"                  cp на символе              7 × 27  = 189
          ITRG_V2  T1 "Lf␣␣{sym}␣␣R L"                            cp на символе              10 × 26
                   T2 "Lf␣␣{sym} {prep}␣␣R L"                     cp на последней букве предлога  10 × 26
                   T3 "Lf␣␣{sym}␣␣R L" с заглавной буквой, 3 символа × 10 букв               = 550
          ITRG_DN  T1 "Lf{sym}␣␣R L"                              cp на стыке, перед символом  4 × 26
                   T2 "Lf {sym}{prep}␣␣R L"                       cp на последней букве предлога  4 × 5 × 26 = 624
        Отличия от русского файла: № → #; предлоги — английские пары из TRG суффикса (для=for, от=from, при=at,
        из=of, без=without, за=after, со=with, на=on, по=by, до=before, к=to, с=with); V2 и DN идут на каждом
        месте вставки, а не только на первом. Имена variant и лейблы — как в русском файле (без номера позиции:
        место задаёт префикс g{N}).
        """
        out: List[InfixQueryEN] = []
        L0 = len(gap.left)

        def sn(sym: str) -> str:
            return sym if sym.isalnum() else hex(ord(sym))[2:]

        def add(q: str, cp: int, sym: str, label: str, stype: str, variant: str):
            out.append(InfixQueryEN(query=q, suffix_val=sym, suffix_label=f"g{gap.index}|trg_{label}", suffix_type=stype,
                                    priority=1, markers=["trigger", "infix_trigger"], cp_override=cp, variant=variant,
                                    gap_index=gap.index, gap_left=gap.left, gap_right=gap.right,
                                    cp_tag=f"t@{variant}"))

        # Infix triggers
        for sym in ['"', '(', '/', '+', '#', ':', ',']:
            base = f"{gap.left} {sym} {gap.right}"
            add(base, L0 + 1, sym, f"infix_{sn(sym)}_only", "ITRG_IN", "infix_only")
            for L in LETTER_SWEEP_EN:
                add(f"{base} {L}", L0 + 1, sym, f"infix_{sn(sym)}_{L}", "ITRG_IN", "infix_letter")

        # Infix v2
        V2_SYMBOLS = ['(', ':', '+', '#', '/', ',', '.', '[', '!', '?']
        V2_PREPS = ['for', 'from', 'at', 'of', 'without', 'after', 'with', 'on', 'by', 'before']
        for i, sym in enumerate(V2_SYMBOLS):
            for L in LETTER_SWEEP_EN:
                add(f"{gap.left}  {sym}  {gap.right} {L}", L0 + 2, sym, f"iv2_t1_{sn(sym)}_{L}", "ITRG_V2", "iv2_sym")
            prep = V2_PREPS[i]
            left_prep = f"{gap.left}  {sym} {prep}"
            for L in LETTER_SWEEP_EN:
                add(f"{left_prep}  {gap.right} {L}", len(left_prep) - 1, sym, f"iv2_t2_{sn(sym)}_{prep}_{L}",
                    "ITRG_V2", "iv2_prep")
            if sym in ('(', ':', '#'):
                for L in LETTER_SWEEP_EN[:10]:
                    U = L.upper()
                    add(f"{gap.left}  {sym}  {gap.right} {U}", L0 + 2, sym, f"iv2_t3_{sn(sym)}_{U}", "ITRG_V2", "iv2_upper")

        # Dense contact
        for sym in ['(', ':', '+', '#']:
            for L in LETTER_SWEEP_EN:
                add(f"{gap.left}{sym}  {gap.right} {L}", L0, sym, f"dense_t1_{sn(sym)}_{L}", "ITRG_DN", "dense_sym")
            for prep in ['for', 'from', 'at', 'to', 'with']:
                left_prep = f"{gap.left} {sym}{prep}"
                for L in LETTER_SWEEP_EN:
                    add(f"{left_prep}  {gap.right} {L}", len(left_prep) - 1, sym, f"dense_t2_{sn(sym)}_{prep}_{L}",
                        "ITRG_DN", "dense_prep")
        return out

    # ── IMORPH (уровень запроса) ─────────────────────────────────────────

    def _base_set(self, gap: Gap, kind: str, double_space: bool, client_override, extra_params, agents) -> List[InfixQueryEN]:
        qs: List[InfixQueryEN] = []
        for L in LETTER_SWEEP_EN:
            qs.extend(self._letter_structures(gap, L, stype="IM_E"))
        qs.extend(self._symbols(gap, stype="IM_A", only_wildcards=True))
        for d in DIGITS:
            qs.append(self._mk(gap, f"{d} *", 1, d, f"num_{d}_pX", "IM_num", "num_pX", "pX"))
            qs.append(self._mk(gap, f"* {d}", 3, d, f"numB_{d}_pX", "IM_num", "numB_pX", "pX"))
            qs.append(self._mk(gap, d, 1, d, f"digit_{d}_pX", "IM_num", "digit_pX", "pX"))
            qs.append(self._mk(gap, d, None, d, f"digit_{d}_nocp", "IM_num", "digit_nocp", "nocp"))
        if double_space:
            # «двойной пробел после звёздочки»: строка без "* " не меняется — копия базовой карты, не строится
            qs = [q for q in qs if "* " in q.query]
        for q in qs:
            gp, rest = q.suffix_label.split("|", 1)
            q.suffix_label = f"{gp}|{kind}|{rest}"
            q.seed_variant = kind
            q.morph_kind = kind
            q.markers = ["morph", kind]
            q.agents = agents
            q.client_override = client_override
            q.extra_params = dict(extra_params) if extra_params else None
            if double_space:
                k = q.query.find("* ")
                q.query = q.query.replace("* ", "*  ", 1)
                # вставленный пробел сдвигает всё, что правее него (урок префикса v0.8)
                if q.cp_override is not None and q.cp_override >= k + 2:
                    q.cp_override += 1
        return qs

    def _morph(self, gap: Gap) -> List[InfixQueryEN]:
        out: List[InfixQueryEN] = []
        for kind, dbl, client, extra, agents in MORPH_REQUEST_LEVEL:
            out.extend(self._base_set(gap, kind, dbl, client, extra, agents))
        return out

    # ── IX ───────────────────────────────────────────────────────────────

    def _experiments(self, gap: Gap, seed: str) -> List[InfixQueryEN]:
        out: List[InfixQueryEN] = []
        for ch in LETTER_SWEEP_EN:
            out.append(self._mk(gap, ch, 1, ch, f"pq_{ch}", "IX_PQ", "pq_letter", "pX", ["experiment", "pq"],
                                agents=("firefox",), extra_params={"pq": seed}))
        q = f"{gap.left}  {gap.right}"
        out.append(InfixQueryEN(query=q, suffix_val=" ", suffix_label=f"g{gap.index}|pq_slot", suffix_type="IX_PQ",
                                priority=1, markers=["experiment", "pq"], cp_override=len(gap.left) + 1,
                                variant="pq_slot", agents=("firefox",), extra_params={"pq": seed},
                                gap_index=gap.index, gap_left=gap.left, gap_right=gap.right, cp_tag="pSlot@g0"))
        yh = str(datetime.date.today().year)[:3]
        out.append(self._mk(gap, yh, len(yh), yh, f"year_{yh}_cp", "IX_YEAR", "year", "pX", ["experiment", "year"]))
        out.append(self._mk(gap, yh, None, yh, f"year_{yh}_nocp", "IX_YEAR", "year", "nocp", ["experiment", "year"]))
        return out

    # ── IPAIR (v0.5): предлог + определитель ─────────────────────────────

    def _service_pairs(self, gap: Gap, analysis: SeedAnalysis, seed_words: Set[str], seed_stems: Set[str]) -> List[InfixQueryEN]:
        """"Lf {предлог} {определитель}│ R" — 13 предлогов × 20 определителей, один запрос на пару.
        Пара не строится, если предлог или определитель уже есть в сиде."""
        out: List[InfixQueryEN] = []
        for prep, pl in PREPS_EN:
            if self._check_self_match(prep, seed_words, seed_stems, analysis):
                continue
            for w, cls in PAIR_SECOND_EN:
                if self._check_self_match(w, seed_words, seed_stems, analysis):
                    continue
                mid = f"{prep} {w}"
                out.append(self._mk(gap, mid, len(mid), mid, f"pair_{pl}_{w}", "IPAIR", f"pair:{cls}", "pX",
                                    ["pair", cls]))
        return out

    # ── ITG / IBGC (v0.5): триграммы и «биграмма + связка» — только для пробного сида ──

    def _trigrams(self, gap: Gap) -> List[InfixQueryEN]:
        """"Lf xyz│ R" — все 17 576 триграмм. Включается флагом include_trigrams (решение Andrew 22:22:
        только на первом сиде iphone repair; про остальные 16 решает он сам по сырью)."""
        out: List[InfixQueryEN] = []
        for a in LETTER_SWEEP_EN:
            for b in SDL_LETTERS_EN:
                for c in SDL_LETTERS_EN:
                    t = f"{a}{b}{c}"
                    out.append(self._mk(gap, t, 3, t, f"tg_{t}", "ITG", "trigram", "pX", ["trigram"]))
        return out

    def _bigram_conn(self, gap: Gap, analysis: SeedAnalysis, seed_words: Set[str], seed_stems: Set[str]) -> List[InfixQueryEN]:
        """"Lf xy│ {предлог} R" — 676 биграмм × 13 предлогов. Включается флагом include_bigram_conn (как триграммы)."""
        out: List[InfixQueryEN] = []
        for prep, pl in PREPS_EN:
            if self._check_self_match(prep, seed_words, seed_stems, analysis):
                continue
            for a in LETTER_SWEEP_EN:
                for b in SDL_LETTERS_EN:
                    out.append(self._mk(gap, f"{a}{b} {prep}", 2, prep, f"bgc_{pl}_{a}{b}", "IBGC",
                                        f"bg_conn:{pl}", "pX", ["bigram", "conn"]))
        return out

    # ── IPROBE (v0.2) ────────────────────────────────────────────────────

    def probe_queries(self, seed: str) -> List[InfixQueryEN]:
        """
        Пробные запросы: по три на каждое место между словами — "Lf │R", "Lf a│ R", "Lf s│ R".
        Отправляются всеми агентами ДО карты; место закрывается, только если вставок нет ни у одного агента.
        Решение, какие места живые, принимает парсер; сюда он возвращает номера живых мест (generate(live_gaps=…)).
        """
        analysis = self.analyze_seed(seed)
        out: List[InfixQueryEN] = []
        for gap in analysis.gaps:
            q0 = self._zero_plain(gap, 0, "probe_zero_pG", "pG")
            q0.suffix_type = "IPROBE"
            q0.markers = ["probe"]
            qs = [q0]
            for L in PROBE_LETTERS_EN:
                qs.append(self._mk(gap, L, 1, L, f"probe_{L}_pX", "IPROBE", "probe_letter", "pX", ["probe"]))
            for q in qs:
                q.gap_tags = list(gap.tags)
            out.extend(qs)
        return out

    # ── IBRK (v0.2): поломки слова сида рядом с местом вставки ───────────

    def _breakage(self, gap: Gap, words: List[str]) -> List[InfixQueryEN]:
        """
        Ломаются два слова — слева и справа от места. Три поломки (BREAK_KINDS_EN), на каждую 28 запросов:
          1   "Lf' │R'"    вставка пустая, курсор в месте вставки
          1   тот же текст, курсор в месте поломки (ЕДИНСТВЕННЫЕ запросы карты, где курсор вне места вставки)
          26  "Lf' a│ R'"  буква в месте вставки, курсор после буквы
        seed_variant = "{поломка}_w{номер слова}", morph_kind = поломка. gap_left / gap_right — исходные, не сломанные.
        """
        out: List[InfixQueryEN] = []
        k = gap.word_pos                                   # слева слово k (с 1), справа слово k+1
        for side, idx in (("L", k - 1), ("R", k)):
            w = words[idx]
            if not _breakable(w):
                continue
            w_start = len(" ".join(words[:idx])) + (1 if idx else 0)      # начало слова в сиде
            for kind in BREAK_KINDS_EN:
                nw, off = _break_word(w, kind)
                ws = list(words)
                ws[idx] = nw
                left = " ".join(ws[:k])
                right = " ".join(ws[k:])
                # слева от слова idx строка не менялась; сломанное левое слово сдвигает только то, что правее него
                brk_cp = w_start + off
                g2 = Gap(index=gap.index, word_pos=gap.word_pos, left=left, right=right, tags=gap.tags)
                tag = f"{kind}_w{idx + 1}"
                qs: List[InfixQueryEN] = []
                text = f"{left} {right}"
                qs.append(InfixQueryEN(query=text, suffix_val="", suffix_label=f"g{gap.index}|brk|{tag}|zero_pG",
                                       suffix_type="IBRK", priority=1, markers=[], cp_override=len(left) + 1,
                                       variant="brk_zero_pG", cp_tag="pG@g0"))
                qs.append(InfixQueryEN(query=text, suffix_val="", suffix_label=f"g{gap.index}|brk|{tag}|pBrk",
                                       suffix_type="IBRK", priority=1, markers=[], cp_override=brk_cp,
                                       variant="brk_pBrk", cp_tag=f"pBrk@{side}:{kind}"))
                for L in SDL_LETTERS_EN:
                    qs.append(self._mk(g2, L, 1, L, f"brk|{tag}|{L}_pX", "IBRK", "brk_letter_pX", "pX"))
                for q in qs:
                    q.gap_index = gap.index
                    q.gap_left, q.gap_right = gap.left, gap.right
                    q.seed_variant = tag
                    q.morph_kind = kind
                    q.markers = ["breakage", kind, f"side_{side}"]
                    q.is_new_research = True
                out.extend(qs)
        return out

    # ── IBRK_SFX / IBRK_PFX / IBRK_EDGE (v0.2): та же поломка на краях сида ──

    def _edge_breakage(self, words: List[str]) -> List[InfixQueryEN]:
        """
        Решение Andrew 07.12.2026, 21:35: «срезанной буквы через пробел» не было в картах суффикса и префикса —
        проверяется здесь, файлы суффикса и префикса не меняются. По очереди ломается каждое слово сида, 56 запросов:
          IBRK_SFX  28: "S'│" · "S' │" · 26 × "S' a│"       (хвост после сида)
          IBRK_PFX  27: "│S'" · 26 × "a│ S'"                (слово перед сидом)
          IBRK_EDGE  1: "S'" с курсором в месте поломки
        gap_index = 0 — это не место вставки. Подсказки этих запросов — хвосты и приставки, а не вставки.
        """
        out: List[InfixQueryEN] = []
        seed = " ".join(words)
        for idx, w in enumerate(words):
            if not _breakable(w):
                continue
            w_start = len(" ".join(words[:idx])) + (1 if idx else 0)
            for kind in EDGE_BREAK_KINDS_EN:
                nw, off = _break_word(w, kind)
                ws = list(words)
                ws[idx] = nw
                sv = " ".join(ws)
                n = len(sv)
                tag = f"{kind}_w{idx + 1}"
                qs: List[InfixQueryEN] = []

                def add(q: str, cp: int, val: str, label: str, stype: str, variant: str, cp_tag: str):
                    qs.append(InfixQueryEN(query=q, suffix_val=val, suffix_label=f"{label}|{tag}", suffix_type=stype,
                                           priority=1, markers=["breakage", kind, "edge"], cp_override=cp,
                                           variant=variant, seed_variant=tag, morph_kind=kind, is_new_research=True,
                                           gap_index=0, gap_left=seed, gap_right="", cp_tag=cp_tag))

                add(sv, n, "", "sfx|zero", "IBRK_SFX", "sfx_zero", "pEnd@e0")
                add(f"{sv} ", n + 1, " ", "sfx|space", "IBRK_SFX", "sfx_space", "pEnd@e+1")
                for L in SDL_LETTERS_EN:
                    add(f"{sv} {L}", n + 2, L, f"sfx|{L}", "IBRK_SFX", "sfx_letter", "pX@e+2")
                add(sv, 0, "", "pfx|zero", "IBRK_PFX", "pfx_zero", "pStart@s0")
                for L in SDL_LETTERS_EN:
                    add(f"{L} {sv}", 1, L, f"pfx|{L}", "IBRK_PFX", "pfx_letter", "pX@s+1")
                add(sv, w_start + off, "", "edge|pBrk", "IBRK_EDGE", "edge_pBrk", f"pBrk@w:{kind}")
                out.extend(qs)
        return out

    # ── IBRK_* v0.3: отдельный блок поломок слова (каталог выше) ─────────

    def _breakage_block(self, analysis: SeedAnalysis, live_gaps: Optional[Set[int]] = None) -> List[InfixQueryEN]:
        """
        По очереди ломается каждое слово сида и каждая граница между словами — одна поломка на запрос.
        Пять положений курсора на поломку:
          IBRK_G    в месте вставки рядом со сломанным словом (только живые места)
          IBRK_B    в месте поломки — курсор вне места вставки
          IBRK_SFX  в конце строки; в конце строки после пробела
          IBRK_PFX  в начале строки
        seed_variant = "{kind}_w{номер слова}" или "{kind}_b{номер границы}"; morph_kind = kind.
        Одинаковые (строка, курсор) внутри блока не повторяются. Подсказки блока — сырьё для трёх карт:
        если вариант даст эффект, Andrew перенесёт его в карты суффикса, префикса и инфикса.
        """
        words = analysis.words
        seed = analysis.seed
        gaps = {g.index: g for g in analysis.gaps}
        out: List[InfixQueryEN] = []
        seen: Set[Tuple[str, int]] = set()

        def emit(q: str, cp: int, stype: str, pos: str, tag: str, group: str, kind: str, cp_tag: str,
                 gap: Optional[Gap] = None):
            if (q, cp) in seen:
                return
            seen.add((q, cp))
            out.append(InfixQueryEN(
                query=q, suffix_val="", suffix_label=f"brk|{tag}|{pos}", suffix_type=stype, priority=1,
                markers=["breakage", group, kind], cp_override=cp, variant=f"brk_{pos if gap is None else 'gap'}",
                is_new_research=True, seed_variant=tag, morph_kind=kind,
                gap_index=gap.index if gap else 0, gap_left=gap.left if gap else seed,
                gap_right=gap.right if gap else "", cp_tag=cp_tag,
                gap_tags=list(gap.tags) if gap else []))

        def edges(sv: str, tag: str, group: str, kind: str):
            emit(sv, len(sv), "IBRK_SFX", "end", tag, group, kind, "pEnd@e0")
            emit(f"{sv} ", len(sv) + 1, "IBRK_SFX", "end_sp", tag, group, kind, "pEnd@e+1")
            emit(sv, 0, "IBRK_PFX", "start", tag, group, kind, "pStart@s0")

        def live(k: int) -> bool:
            return k in gaps and (live_gaps is None or k in live_gaps)

        # слова
        for idx, w in enumerate(words):
            if _breakable(w):
                variants = word_breakages(w)
            elif re.search(r"\d", w):
                variants = model_breakages(w)
            else:
                continue
            w_start = len(" ".join(words[:idx])) + (1 if idx else 0)
            for group, kind, nw, off in variants:
                ws = list(words)
                ws[idx] = nw
                sv = " ".join(ws)
                tag = f"{kind}_w{idx + 1}"
                if live(idx):                                        # место перед словом
                    emit(sv, w_start, "IBRK_G", f"g{idx}", tag, group, kind, "pG@g0", gaps[idx])
                if live(idx + 1):                                    # место после слова
                    emit(sv, w_start + len(nw) + 1, "IBRK_G", f"g{idx + 1}", tag, group, kind, "pG@g0", gaps[idx + 1])
                emit(sv, w_start + off, "IBRK_B", "pBrk", tag, group, kind, f"pBrk@{kind}")
                edges(sv, tag, group, kind)

        # границы между словами: слитно, дефис, плюс, подчёркивание
        for k in range(1, len(words)):
            left, right = " ".join(words[:k]), " ".join(words[k:])
            for kind, sep in BOUNDARY_KINDS_EN:
                sv = f"{left}{sep}{right}"
                tag = f"{kind}_b{k}"
                if live(k):
                    emit(sv, len(left) + len(sep), "IBRK_G", f"g{k}", tag, "bound", kind, "pG@g0", gaps[k])
                emit(sv, len(left), "IBRK_B", "pBrk", tag, "bound", kind, f"pBrk@{kind}")
                edges(sv, tag, "bound", kind)
        return out

    # ── «Человеческая сессия»: напечатал с пробелом, потом убрал ─────────

    # ── v0.2 (тройки без gs_mss и без точки склейки) — оставлено для отката ──
    # def human_session_queries(self, seed: str, live_gaps: Optional[Set[int]] = None) -> List[Tuple[str, int, str]]:
    #     """
    #     [(строка, cp, метка), …] — пары запросов подряд с одного адреса (решение Andrew 07.12.2026, 21:35):
    #       pair1  сид, где у слова срезанная буква стоит через пробел, курсор в конце строки ("iphon e repair│")
    #       pair2  сразу после него — исходный сид с курсором в одной из точек:
    #                g{N}  место вставки рядом с этим словом ("iphone │repair")
    #                sfx   конец сида с пробелом ("iphone repair │")
    #                pfx   начало сида ("│iphone repair")
    #     Пара неразрывна: парсер не ставит шумовой запрос между pair1 и pair2.
    #     Остальной состав «человеческой сессии» инфикса Andrew ещё не утверждал — здесь только эти пары.
    #     """
    #     analysis = self.analyze_seed(seed)
    #     words = analysis.words
    #     s = analysis.seed
    #     have = {g.word_pos for g in analysis.gaps}
    #     out: List[Tuple[str, int, str]] = []
    #     for idx, w in enumerate(words):
    #         if not _breakable(w):
    #             continue
    #         nw, _off = _break_word(w, "cut1_sp")
    #         ws = list(words)
    #         ws[idx] = nw
    #         first = " ".join(ws)
    #         targets: List[Tuple[str, str, int]] = []
    #         for k in (idx, idx + 1):                       # место перед словом и место после слова
    #             if k in have and (live_gaps is None or k in live_gaps):
    #                 targets.append((f"g{k}", s, len(" ".join(words[:k])) + 1))
    #         targets.append(("sfx", f"{s} ", len(s) + 1))
    #         targets.append(("pfx", s, 0))
    #         for name, q2, cp2 in targets:
    #             out.append((first, len(first), f"pair1_{name}_w{idx + 1}"))
    #             out.append((q2, cp2, f"pair2_{name}_w{idx + 1}"))
    #     return out

    def human_session_queries(self, seed: str,
                              live_gaps: Optional[Set[int]] = None) -> List[Tuple[str, int, str, Optional[dict]]]:
        """
        [(строка, cp, метка, доп. параметры), …] — запросы блока «человеческая сессия» инфикса: один адрес,
        по одному, с паузами. Решения Andrew 07.12.2026: 22:25 — состав как в префиксе, но в месте вставки;
        21:35 и 22:11 — пары «напечатал с пробелом → убрал» так, как их шлёт браузер.

        А. На каждое живое место N (зеркало prefix_generator_en.human_session_queries, до 56 запросов):
             26  "Lf L│ R"      курсор после буквы            g{N}_letter_<L>
              1  "Lf │R"        курсор в месте вставки        g{N}_zero
             10  "Lf D│ R"      курсор после цифры            g{N}_digit_<D>
             13  "Lf *│ OP R"   курсор после звёздочки        g{N}_star_<предлог>
              6  "Lf OP␣│␣R"    курсор между двумя пробелами  g{N}_gap_<вопрос>
           Правила карты: предлог, который уже есть в сиде, не подставляется; при вопросительном слове
           в сиде шесть вопросных запросов не строятся.
        Б. Пары запросов подряд (пара неразрывна: парсер не ставит шумовой запрос между pair1 и pair2):
             pair1  сид, где у слова последняя буква стоит через пробел, курсор в конце ("iphon e repair│")
             pair2  сразу после него — исходный сид; строка до правки уходит в gs_mss (так делает строка
                    поиска google.com, замер 07.12.2026); курсор в одной из точек:
                      join  место склейки внутри слова ("iphon│e repair") — именно это шлёт браузер
                      g{N}  место вставки рядом с этим словом ("iphone │repair")
                      sfx   конец сида с пробелом ("iphone repair │")
                      pfx   начало сида ("│iphone repair")
        """
        analysis = self.analyze_seed(seed)
        words = analysis.words
        s = analysis.seed
        seed_words = set(words)
        seed_stems = {_stem(w) for w in words}
        have = {g.word_pos for g in analysis.gaps}
        out: List[Tuple[str, int, str, Optional[dict]]] = []

        # А. базовые запросы на каждое живое место
        for gap in analysis.gaps:
            if live_gaps is not None and gap.index not in live_gaps:
                continue
            n, L0 = gap.index, len(gap.left)
            for L in LETTER_SWEEP_EN:
                out.append((f"{gap.left} {L} {gap.right}", L0 + 2, f"g{n}_letter_{L}", None))
            out.append((f"{gap.left} {gap.right}", L0 + 1, f"g{n}_zero", None))
            for d in DIGITS:
                out.append((f"{gap.left} {d} {gap.right}", L0 + 2, f"g{n}_digit_{d}", None))
            for prep, pl in PREPS_EN:
                if self._check_self_match(prep, seed_words, seed_stems, analysis) is None:
                    out.append((f"{gap.left} * {prep} {gap.right}", L0 + 2, f"g{n}_star_{pl}", None))
            if not analysis.q_words_found:
                for qw, ql in QUESTIONS_EN:
                    if self._check_self_match(qw, seed_words, seed_stems, analysis) is None:
                        out.append((f"{gap.left} {qw}  {gap.right}", L0 + 1 + len(qw) + 1, f"g{n}_gap_{ql}", None))

        # Б. пары «напечатал с пробелом → убрал»
        for idx, w in enumerate(words):
            if not _breakable(w):
                continue
            ws = list(words)
            ws[idx] = f"{w[:-1]} {w[-1]}"
            first = " ".join(ws)
            w_start = len(" ".join(words[:idx])) + (1 if idx else 0)
            targets: List[Tuple[str, str, int]] = [("join", s, w_start + len(w) - 1)]
            for k in (idx, idx + 1):                       # место перед словом и место после слова
                if k in have and (live_gaps is None or k in live_gaps):
                    targets.append((f"g{k}", s, len(" ".join(words[:k])) + 1))
            targets.append(("sfx", f"{s} ", len(s) + 1))
            targets.append(("pfx", s, 0))
            for name, q2, cp2 in targets:
                out.append((first, len(first), f"pair1_{name}_w{idx + 1}", None))
                out.append((q2, cp2, f"pair2_{name}_w{idx + 1}", {"gs_mss": first}))
        return out

    def mobile_block_queries(self, seed: str, live_gaps: Optional[Set[int]] = None) -> List[Tuple[str, int, str]]:
        """
        [(строка, cp, метка), …] — запросы «мобильного блока» инфикса (решение Andrew 07.12.2026, 22:25):
        на каждое живое место "Lf a│ R"…"Lf z│ R" с курсором после буквы и "Lf │R" с курсором в месте вставки.
        Шесть вариантов (control_desktop, phone, phone_xgeo_dublin, phone_xgeo_cork, phone_search_chain_cork,
        mobile_web) задаёт парсер — как в prefix_parser_en._run_mobile_block.
        """
        analysis = self.analyze_seed(seed)
        out: List[Tuple[str, int, str]] = []
        for gap in analysis.gaps:
            if live_gaps is not None and gap.index not in live_gaps:
                continue
            n, L0 = gap.index, len(gap.left)
            for L in LETTER_SWEEP_EN:
                out.append((f"{gap.left} {L} {gap.right}", L0 + 2, f"g{n}_letter_{L}"))
            out.append((f"{gap.left} {gap.right}", L0 + 1, f"g{n}_zero"))
        return out

    # ── Main ─────────────────────────────────────────────────────────────

    def generate(self, seed: str, include_letters: bool = True, include_triggers: bool = True,
                 include_morph: bool = True, include_base: bool = True, include_experiments: bool = True,
                 include_accepted: bool = True, include_breakage: bool = True, include_edges: bool = True,
                 live_gaps: Optional[Set[int]] = None,
                 include_trigrams: bool = False, include_bigram_conn: bool = False) -> Tuple[SeedAnalysis, List[InfixQueryEN]]:
        """live_gaps — номера мест, которые проба признала живыми (None = все места между словами)."""
        analysis = self.analyze_seed(seed)
        seed_words = set(analysis.words)
        seed_stems = {_stem(w) for w in analysis.words}
        res: List[InfixQueryEN] = []
        for gap in analysis.gaps:
            if live_gaps is not None and gap.index not in live_gaps:
                continue
            g: List[InfixQueryEN] = []
            g.extend(self._zero(gap))
            g.extend(self._symbols(gap))
            svc: List[InfixQueryEN] = []      # v0.5: служебные слова идут ПОСЛЕ букв, чтобы "Lf a│ R" остался за блоком IE
            for stype, ops in (("IB", PREPS_EN), ("IC", QUESTIONS_EN), ("ID", INTENTS_EN), ("IS", SERVICE_EN)):
                dst = svc if stype == "IS" else g
                for op, label in ops:
                    blocked = self._check_self_match(op, seed_words, seed_stems, analysis)
                    if stype == "IC" and analysis.q_words_found and not blocked:
                        blocked = f"seed_has_question:{analysis.q_words_found[0]}"
                    if blocked:
                        dst.append(InfixQueryEN(query=f"{gap.left} {op} {gap.right}", suffix_val=op,
                                              suffix_label=f"g{gap.index}|{label}", suffix_type=stype, priority=0,
                                              markers=[], blocked_by=blocked, gap_index=gap.index,
                                              gap_left=gap.left, gap_right=gap.right))
                        continue
                    dst.extend(self._operator_forms(gap, op, label, stype))
            if include_letters:
                for L in LETTER_SWEEP_EN:
                    g.extend(self._letter_structures(gap, L))
            g.extend(svc)
            g.extend(self._numeric(gap))
            if include_triggers:
                g.extend(self._triggers(gap))
                g.extend(self._infix_triggers(gap))
            if not include_base:
                g = [r for r in g if r.priority == 0]
            if include_morph:
                g.extend(self._morph(gap))
            if include_experiments and include_base:
                g.extend(self._experiments(gap, analysis.seed))
            if include_accepted and include_base:
                g.extend(self._accepted(gap, analysis, seed_words, seed_stems))
                g.extend(self._service_pairs(gap, analysis, seed_words, seed_stems))
            if include_trigrams and include_base:
                g.extend(self._trigrams(gap))
            if include_bigram_conn and include_base:
                g.extend(self._bigram_conn(gap, analysis, seed_words, seed_stems))
            # v0.2 (три поломки × 26 букв на место) — в v0.3 было закомментировано; v0.7: снова включено
            # (решение Andrew 08.12.2026, 21:58 «всё раскомментировать полностью»), идёт вместе с блоком v0.3
            if include_breakage and include_base:
                g.extend(self._breakage(gap, analysis.words))
            for q in g:
                q.gap_tags = list(gap.tags)
            res.extend(g)
        # v0.2 (буква через пробел на краях сида × 26 букв) — в v0.3 было закомментировано; v0.7: снова включено
        # (решение Andrew 08.12.2026, 21:58), идёт вместе с блоком v0.3
        if include_edges and include_base:
            res.extend(self._edge_breakage(analysis.words))
        if include_breakage and include_base:
            res.extend(self._breakage_block(analysis, live_gaps))

        out: List[InfixQueryEN] = []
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

    def summary(self, analysis: SeedAnalysis, queries: List[InfixQueryEN]) -> Dict:
        active = [q for q in queries if q.priority > 0]
        by_type: Dict[str, int] = {}
        by_gap: Dict[int, int] = {}
        for q in active:
            by_type[q.suffix_type] = by_type.get(q.suffix_type, 0) + 1
            by_gap[q.gap_index] = by_gap.get(q.gap_index, 0) + 1
        return {"seed": analysis.seed, "build": GENERATOR_BUILD, "word_count": analysis.word_count,
                "gaps": [(g.index, g.left, g.right) for g in analysis.gaps], "skipped_gaps": analysis.skipped_gaps,
                "active": len(active), "blocked": len(queries) - len(active), "by_type": by_type, "by_gap": by_gap}
