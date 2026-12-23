"""
l0_filter_en.py — английский L0: раскладывает ключи на VALID / TRASH / GREY.

Принцип тот же, что у русского L0 (filters/l0_filter.py):
    1) находим в ключе сид; всё остальное — хвост;
    2) про каждое слово хвоста выясняем, что это такое (сигналы);
    3) по сигналам решаем: VALID — хвост понятен; TRASH — есть жёсткий минус; GREY — остальное
       (решают следующие фильтры).

Версия l0_en_0.6 (20.12.2026). L0 решает сам: вердикт пре-фильтра «живой / спорный» в решении не участвует
(пре-фильтр — предпроверка, L0 — окончательная проверка). Правила выверены по разметке Andrew (260 ключей).

Что сделано иначе, чем в русском L0, и почему:
  • Сид найден, если в ключе есть его ядро: слова сида без служебных (what is a …), без марки перед моделью
    (samsung galaxy s21 → достаточно s21). Слова-уточнители сида (price, cost, reviews …) с версии 0.6 обязательны,
    как остальные (до 0.5 были необязательными). Список уточнителей
    фильтр не хранит — его даёт вызывающий код из меток парсера (fin_*). Формы слова — одно слово
    (fitting — fitters, replace — replacement, tyre — tire). Место из сида обязательно (solicitors london).
  • Сид найден → слова хвоста принимаются: обычное слово, название, место (любая страна), число, модель.
    Опора нужна только одиночной букве: пара «буква + сосед» в нескольких ключах сида (iphone x, vitamin c).
  • Сид не найден → GREY (синоним это или другая тема, решают следующие фильтры); другая модель → TRASH.
  # • Точка между словами («can you.take ibuprofen») — разделитель, не мусор. Сам ключ не меняется.   (l0_en_0.2)
  # • Точка между буквами внутри слова («can you.take ibuprofen», «for.women», «apple.com») — TRASH (с l0_en_0.3,
  #   Andrew 20.12.2026: такие ключи убирать). Числа (6.5), сокращения из букв (u.k) и точка после слова
  #   с пробелом («st. paul») под правило не попадают.                                                   (l0_en_0.3)
  • Слова склеены точкой («can you.take ibuprofen», «for.women», «near.me») — TRASH (Andrew 20.12.2026: такие
    ключи убирать). Адрес сайта («apple.com», «iphonerepair.pk», «amazon.co.uk») — не склейка, его не режем
    (Andrew 20.12.2026: домены резать нельзя; с l0_en_0.4). Адрес сайта — слово, которое кончается общим доменом
    (com, org, net, edu, gov, mil, int) или доменом страны (ie, uk, pk …); если перед доменом страны стоит
    служебное слово («from.uk», «near.me», «is.it») — это склейка. Числа (6.5), сокращения из букв (u.k) и точка
    после слова с пробелом («st. paul», «near me. charlotte») под правило не попадают.
  • Списков брендов и магазинов нет.
  • Падежных детекторов нет (в английском нет падежей). Служебные слова — закрытый грамматический
    класс (FUNCTION_WORDS): предлоги, артикли, местоимения, союзы, вспомогательные глаголы,
    вопросительные слова. Это грамматика языка, а не слова какой-то ниши.

Жёсткие минусы (TRASH): ссылка (http, www) или почта в ключе; слова склеены точкой или плюсами; два и более слов другого языка; другая модель;
направление, обратное сиду (сид «… from uk», ключ «… from japan to uk»); склейка с нашей буквой
(отдельную букву набрали мы, и без неё ключ — это сам сид; берётся из записи парсера о своих запросах);
обрыв (ключ кончается артиклем, союзом, притяжательным словом).
Мягкие (GREY): одно слово другого языка; обрыв на предлоге; одиночная буква без опоры.

Вход и выход — как у apply_l0_filter русской версии:
    result["keywords"]       → VALID
    result["keywords_grey"]  → GREY
    result["anchors"]       += TRASH с пометкой [L0]
    result["_l0_trace"]      → запись на каждый ключ: keyword, tail, label, reason, signals

Версия l0_en_0.7 (23.12.2026, решение Andrew). Решения L0 не менялись, добавлена пометка «двойной ключ» — метод double_link.
    Двойной ключ — наш предмет стоит вместе с другим: «iphone and laptop repair», «can you donate blood after taking ibuprofen».
    Судья L2.5 на таких ключах видит второй предмет и ставит «нет», хотя наш в ключе тоже есть. Пометку читает L2.5 (0.10):
    «нет» судьи отправляет двойной ключ не в мусор, а в спорные, к L3. Признак считает код: сид найден, есть связка
    (and, or, &, than, vs, with, after, before, between, while, during, if), и она соединяет слова сида с чужим словом. Связки — служебные
    слова языка, списков под тему нет. Отрицание и замена (can't, not, without, instead of, other than) пометку снимают:
    там наш предмет не вместе с другим, а вместо него.

Модуль ничего не знает о географии сам: названия мест даёт вызывающий код (geo — объект с методом
population(name) → число жителей или None). Модуль не обращается к сети и не меняет ключи.
"""
import collections
import importlib.util
import os
import re
import sys
import time
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

# L0_EN_BUILD = "l0_en_0.1"   # первая версия (15.12.2026): принимала слова хвоста по вердикту пре-фильтра «живой ключ»
# L0_EN_BUILD = "l0_en_0.2"   # 20.12.2026: L0 решает сам, без вердикта пре-фильтра; точка между словами считалась разделителем
# L0_EN_BUILD = "l0_en_0.3"   # 20.12.2026: точка между буквами внутри слова — TRASH (резало и адреса сайтов: apple.com)
# L0_EN_BUILD = "l0_en_0.4"   # 20.12.2026: адрес сайта (apple.com) — не склейка; слова, склеенные плюсом, проходили в GREY
# L0_EN_BUILD = "l0_en_0.5"   # 20.12.2026: уточнитель сида (price, cost) был необязательным — принимались «rtx 3060 12gb» при сиде «rtx 3060 price»
# L0_EN_BUILD = "l0_en_0.6"   # 20–23.12.2026: уточнитель сида обязателен, «how much» заменяет price / cost
L0_EN_BUILD = "l0_en_0.7"     # 23.12.2026: пометка «двойной ключ» (double_link); решения L0 не изменились

# ── общий код с пре-фильтром (формы слов сида, язык слова) ──────────────────────────────────────────
try:                                                     # обычный импорт внутри пакета filters
    from .pre_filter_en import PreFilterEN, plain, token_lang, zf   # type: ignore
except Exception:                                        # запуск по пути к файлу (пакет filters тянет русские фильтры)
    _here = os.path.dirname(os.path.abspath(__file__))
    _m = sys.modules.get('pre_filter_en')
    if _m is None:
        _spec = importlib.util.spec_from_file_location('pre_filter_en', os.path.join(_here, 'pre_filter_en.py'))
        _m = importlib.util.module_from_spec(_spec)
        sys.modules['pre_filter_en'] = _m
        _spec.loader.exec_module(_m)
    PreFilterEN, plain, token_lang, zf = _m.PreFilterEN, _m.plain, _m.token_lang, _m.zf


# ── служебные слова английского: закрытый грамматический класс ──────────────────────────────────────
# Это не список слов какой-то темы: артикли, предлоги, местоимения, союзы, вспомогательные и модальные
# глаголы, вопросительные слова, отрицания, слова количества и степени. Аналог POS-меток PREP/CONJ/PRCL/NPRO,
# которые русский L0 берёт из pymorphy.
_ARTICLES = "a an the"
_DEMONSTR = "this that these those such"
_PRONOUNS = ("i me my mine myself you your yours yourself we us our ours ourselves he him his himself she her hers "
             "herself it its itself they them their theirs themselves one ones someone anyone everyone something "
             "anything everything nothing somebody anybody everybody nobody each other another")
_PREPOSITIONS = ("of in on at to for from by with without about into onto over under between among through during "
                 "before after above below near within around against across behind beside besides beyond inside "
                 "outside upon off up down out per via than as like unlike until till since toward towards along "
                 "except despite versus vs")
_CONJUNCTIONS = "and or but nor so yet if unless because although though while whereas whether either neither both"
_AUX = ("am is are was were be been being do does did doing done have has had having will would shall should can "
        "could may might must need ought")
_WH = "what which who whom whose when where why how"
_NEGATION = "no not never none n't cannot"
_QUANT = "all any some every many much more most few fewer less least several enough only just also too very even"
_ADV = "there here then now again ever still already yet"
_CONTRACT = ("don't doesn't didn't isn't aren't wasn't weren't can't couldn't won't wouldn't shouldn't haven't hasn't "
             "hadn't i'm i've i'd i'll you're you've you'd you'll it's that's what's who's where's how's there's "
             "let's we're we've they're they've he's she's dont doesnt didnt isnt arent cant wont im ive youre thats "
             "whats")
FUNCTION_WORDS = frozenset(' '.join([_ARTICLES, _DEMONSTR, _PRONOUNS, _PREPOSITIONS, _CONJUNCTIONS, _AUX, _WH,
                                     _NEGATION, _QUANT, _ADV, _CONTRACT]).split())
NEGATIONS = frozenset("no not never none without cannot n't non".split())       # меняют смысл сида — обязательны
# слова, на которых законченный запрос не кончается: артикли, притяжательные, сочинительные союзы
_DANGLING_END = frozenset((_ARTICLES + " my your our their his her its and or but nor if because unless whether "
                           "than every each no").split())
# предлоги, которые не бывают наречием или частью составного глагола: в конце не-вопроса это обрыв
_STRAND_PREP = frozenset("of for with from into onto upon via per than among between toward towards during "
                         "against despite except".split())
_WH_START = frozenset((_WH + " " + _AUX).split())
_DIR_OPPOSITE = {'from': ('to', 'into'), 'to': ('from',), 'into': ('from',)}      # предлоги направления
# 0.6: вопрос «how much …» — вопрос о цене. Он заменяет уточнитель сида price / cost: «how much is rtx 3060» при сиде
# «rtx 3060 price», «how much to replace a boiler» при сиде «how much does it cost to replace a boiler». Это оборот
# языка (как отрицания no / without), а не слова ниши. Синонимы уточнителя по словарю (cost — price) узнаёт L2.
PRICE_QUALIFIERS = frozenset({'price', 'prices', 'pricing', 'cost', 'costs'})
_CONTR_TAILS = frozenset("re ve ll d m".split())                    # you re · i ve · we ll · i d · i m
_CONTR_HEADS = frozenset("i you we they he she it that there what who".split())
_CONTR_JOINED = frozenset("shouldnt wouldnt couldnt doesnt didnt dont isnt arent wasnt werent hasnt havent hadnt "
                          "wont cant".split())
_PREP_CONJ = frozenset((_PREPOSITIONS + " " + _CONJUNCTIONS).split())

# ── виды слов по форме ───────────────────────────────────────────────────────────────────────────────
_RX_NUM = re.compile(r"\d+(?:[.,:/\-]\d+)*")                       # 14 · 8.1 · 24/7 · 5-10
_RX_YEAR = re.compile(r"(?:19|20)\d\d")
_RX_UNIT = re.compile(r"[$€£₹]?\d+(?:[.,]\d+)*[a-z%$€£₹+]{1,5}|[$€£₹]\d+(?:[.,]\d+)*")   # 400mg · 12gb · 2nd · €100 · s21+
_RX_CODE = re.compile(r"(?=[a-z0-9\-]*\d)(?=[a-z0-9\-]*[a-z])[a-z0-9]+(?:-[a-z0-9]+)*\+?")   # s21 · a21s · et-2850 · 5800h
_RX_WORD = re.compile(r"[a-z][a-z'’\-]*[a-z]|[a-z]{2,}")
_RX_SYMBOL = re.compile(r"[^a-z0-9]+")
_RX_URL = re.compile(r"^(?:https?|www)\b|//|\bwww\.|@[a-z0-9\-]+\.[a-z]{2,}")
_RX_PLUS_GLUE = re.compile(r"[^\W_]\+[^\W_]+\+[^\W_]")            # l0_en_0.5: слово+слово+слово — закодированная ссылка: iphone+12+mini+screen
_RX_DOT_GLUE = re.compile(r"[^\W\d_]\.[^\W\d_]")                 # буква, точка, буква: for.women · you.take · apple.com
_RX_DOT_ABBR = re.compile(r"(?:[^\W\d_]\.)+[^\W\d_]?\.?")         # одни буквы через точку: u.k · u.s.a · e.g.
# Адрес сайта узнаём по окончанию. Это технический стандарт, а не слова ниши:
_TLD_GENERIC = frozenset("com org net edu gov mil int".split())    # первые общие домены (RFC 1591)
_TLD_COUNTRY = frozenset((                                         # домены стран: коды ISO 3166 (GeoNames countryInfo, поле tld) и eu
    "ad ae af ag ai al am an ao aq ar as at au aw ax az ba bb bd be bf bg bh bi bj bm bn bo bq br bs bt bv bw by bz "
    "ca cc cd cf cg ch ci ck cl cm cn co cr cs cu cv cw cx cy cz de dj dk dm do dz ec ee eg eh er es et eu fi fj fk fm "
    "fo fr ga gd ge gf gg gh gi gl gm gn gp gq gr gs gt gu gw gy hk hm hn hr ht hu id ie il im in io iq ir is it je "
    "jm jo jp ke kg kh ki km kn kp kr kw ky kz la lb lc li lk lr ls lt lu lv ly ma mc md me mg mh mk ml mm mn mo mp "
    "mq mr ms mt mu mv mw mx my mz na nc ne nf ng ni nl no np nr nu nz om pa pe pf pg ph pk pl pm pn pr ps pt pw py "
    "qa re ro rs ru rw sa sb sc sd se sg sh si sj sk sl sm sn so sr ss st sv sx sy sz tc td tf tg th tj tk tl tm tn "
    "to tr tt tv tw tz ua ug uk um us uy uz va vc ve vg vi vn vu wf ws ye yt za zm zw").split())


_VOWELS = 'aeiou'


def _base_of(w: str) -> Optional[str]:
    """Начальная форма слова сида: снимаем только окончания словоизменения (-s, -es, -ed, -ing).
    Суффикс -er не снимаем: driver → drive, solicitor → solicit — это уже другие слова."""
    c: List[str] = []
    if w.endswith('ing') and len(w) >= 6:
        st = w[:-3]
        c += [st, st + 'e']
        if len(st) >= 3 and st[-1] == st[-2]:
            c.append(st[:-1])                              # fitting → fit, running → run
    if w.endswith('ed') and len(w) >= 5:
        st = w[:-2]
        c += [st, w[:-1]]
        if len(st) >= 3 and st[-1] == st[-2]:
            c.append(st[:-1])
    if w.endswith('ies') and len(w) >= 5:
        c.append(w[:-3] + 'y')
    if w.endswith('es') and len(w) >= 5:
        c.append(w[:-2])
    if w.endswith('s') and not w.endswith('ss') and len(w) >= 4:
        c.append(w[:-1])
    c = [x for x in c if len(x) >= 3 and x.isalpha() and zf(x, 'en') >= 3.5 and x not in FUNCTION_WORDS]
    return max(c, key=lambda x: zf(x, 'en')) if c else None


def _inflect(b: str) -> Set[str]:
    """Формы слова: множественное число, времена, -er («тот, кто делает»), -ment («действие»).
    Берём только те, что есть в английском словаре, — выдуманных слов не добавляем."""
    if not b.isalpha() or len(b) < 3:
        return {b}
    out = {b + 's', b + 'es', b + 'ed', b + 'ing', b + 'er', b + 'ment'}
    if b.endswith('e'):
        out |= {b + 'd', b[:-1] + 'ing', b + 'r'}
    if b.endswith('y') and b[-2] not in _VOWELS:
        out |= {b[:-1] + 'ies', b[:-1] + 'ied'}
    if b[-1] not in _VOWELS + 'wxy' and b[-2] in _VOWELS and (len(b) < 4 or b[-3] not in _VOWELS):
        d = b + b[-1]                                      # fit → fitted, fitting, fitter
        out |= {d + 'ed', d + 'ing', d + 'er'}
    ok = {x for x in out if zf(x, 'en') >= 2.5 and x not in FUNCTION_WORDS}
    # множественное число принятой формы (fitter → fitters, replacement → replacements): достаточно, что слово есть в словаре
    ok |= {x + 's' for x in ok if x.endswith(('er', 'ment', 'ing', 'r')) and zf(x + 's', 'en') > 0}
    return {b} | ok


def _strip_pos(w: str) -> str:
    """women's → women, runners' → runners (для сравнения со словами сида и словарём)."""
    return re.sub(r"['’]s$|['’]$", '', w)


def lone_letter_share(queries: Iterable[Any], seed_tokens: Iterable[str]) -> float:
    """Доля источников ключа, где в нашем запросе была набрана отдельная буква (не слово сида).
    Источник — то, что набрали мы: строка или пара (строка, место курсора). Буква считается любая:
    Google правит соседние клавиши (набрали «r mobile …», вернулось «t mobile …»)."""
    st = {t for t in seed_tokens if len(t) == 1}
    n = hit = 0
    for q in queries:
        text = q[0] if isinstance(q, (tuple, list)) else str(q)
        n += 1
        for t in re.split(r"[^a-z0-9']+", text.lower()):
            if len(t) == 1 and t.isalpha() and t not in st:
                hit += 1
                break
    return hit / n if n else 0.0


def _dot_token(t: str) -> str:
    """Слово с точкой между буквами. 'glue' — слова склеены точкой (for.women, you.take, near.me, from.uk);
    'site' — адрес сайта (apple.com, iphonerepair.pk, amazon.co.uk); '' — точки между буквами нет (6.5, u.k, st.).
    Адрес сайта: слово кончается общим доменом или доменом страны. Домены стран совпадают со служебными словами
    (me, to, it, my, is, us …), поэтому «служебное слово + домен страны» (near.me, from.uk, is.it) — склейка.
    В сомнительном случае (possible.to, paypal.me) считаем адресом сайта: домены резать нельзя (Andrew 20.12.2026)."""
    if not _RX_DOT_GLUE.search(t) or _RX_DOT_ABBR.fullmatch(t):
        return ''
    parts = [x for x in re.sub(r"['’]s$", '', t.lower()).split('.') if x]
    if len(parts) >= 2:
        last, prev = parts[-1], parts[-2]
        if last in _TLD_GENERIC:
            return 'site'
        if last in _TLD_COUNTRY and not (len(prev) >= 2 and prev in FUNCTION_WORDS):
            return 'site'
    return 'glue'


class GeoNames:
    """Простейший источник мест для L0: словарь «название в нижнем регистре → число жителей».
    Вызывающий код собирает его из общей гео-базы проекта (на сервере) или из другого справочника."""

    def __init__(self, names: Dict[str, int], codes: Iterable[str] = ()):
        self.names = names
        self.codes = frozenset(codes)          # короткие коды стран и штатов (nz, ie, tx): только рядом с местом или предлогом
        self.maxn = max((k.count(' ') + 1 for k in names), default=1)

    def population(self, name: str) -> Optional[int]:
        return self.names.get(name)


class L0FilterEN:
    """Английский L0 для одного сида. Порядок работы: prepare(ключи, сведения) → classify(ключ)."""

    SUPPORT_MIN = 3            # слово понятно, если стоит в хвосте стольких живых ключей с найденным сидом
    PAIR_MIN = 3               # то же для пары «буква/число + сосед»
    LONE_MIN = 0.98            # буква «наша», если отдельную букву мы набрали в такой доле источников
    GEO_MAXN = 4
    TAIL_BUILT = ('B', 'C', 'D', 'F')   # классы подсказки Google, где хвост достроен по концу запроса: спорным из них не верим
    MODEL_PREFIX_MAX = 3       # «et 2850», «rtx 3060»: слово до стольких букв перед числом — часть модели
    GEO_SEED_POP = 1000000     # слово сида считаем местом, только если это страна или очень крупный город
    # одно слово = место, только если оно редкое как обычное слово либо город достаточно крупный
    GEO_SINGLE = ((3.0, 0), (4.3, 15000), (5.0, 400000), (9.9, 2000000))   # (частота слова ниже, жителей не меньше)

    def __init__(self, seed: str, forms: Optional[Dict[str, Set[str]]] = None, geo: Optional[GeoNames] = None,
                 keys_for_forms: Optional[Iterable[str]] = None, qualifiers: Optional[Iterable[str]] = None):
        self.seed = ' '.join((seed or '').lower().split())
        self.SW: List[str] = self.seed.split()
        self.geo = geo
        self._given_forms = forms
        self._keys_for_forms = keys_for_forms
        # слова-уточнители (price, cost, reviews …): список даёт вызывающий код из меток парсера (fin_*), своего списка в фильтре нет
        self.QUALIFIERS: Set[str] = {q.strip().lower() for q in (qualifiers or ()) if q and ' ' not in q.strip()}
        self.word_support: collections.Counter = collections.Counter()
        self.pair_support: collections.Counter = collections.Counter()
        self.end_support: collections.Counter = collections.Counter()
        self._parsed: Dict[str, dict] = {}
        self.ev: Dict[str, dict] = {}
        self.stats: Dict[str, Any] = {}
        self._build_seed()

    # ── сид: роли слов и формы ───────────────────────────────────────────────────────────────────────
    def _build_seed(self):
        forms = self._given_forms
        if forms is None:                                  # формы строит пре-фильтр — чтобы оба фильтра считали одинаково
            pf = PreFilterEN(self.seed, [], mode='v1')
            pf._build_forms_v1(list(self._keys_for_forms or []))
            forms = pf.FORMS
        SW = self.SW
        P = [_strip_pos(plain(w)) for w in SW]
        geo_idx = self._geo_spans(SW, seed_mode=True)
        R: List[str] = []
        for i, w in enumerate(SW):
            p = P[i]
            if _RX_NUM.fullmatch(p):
                r = 'num'
            elif _RX_CODE.fullmatch(p) or _RX_UNIT.fullmatch(p):
                r = 'model'
            elif p in NEGATIONS:
                r = 'neg'
            elif w in FUNCTION_WORDS or p in FUNCTION_WORDS or (len(p) == 1 and p.isalpha()):
                r = 'func'
            elif i in geo_idx:
                r = 'geo'
            elif p in self.QUALIFIERS and len(SW) >= 2:
                r = 'qual'                                 # уточнитель (метки парсера): до 0.5 в ключе мог отсутствовать, с 0.6 обязателен
            else:
                r = 'core'
            R.append(r)
        # Модель. «Буквы + цифры» (s21) — модель сама по себе. Число (2850, 3060) с коротким словом слева
        # (et 2850, rtx 3060) — одна модель из двух слов: в ключах она пишется и слитно, и через дефис.
        # Слова левее модели — марка и линейка (samsung galaxy s21, epson et 2850): при найденной модели
        # они не обязательны, как в русском L0 («ремонт s21 ultra» без samsung — тот же телефон).
        self.MODEL_RX: Dict[int, Any] = {}                 # номер слова сида (модель) → как искать её в ключе
        self.MODEL_NUM: Dict[int, str] = {}                # … → её цифры (для проверки «другая модель»)
        for i, r in enumerate(R):
            if r == 'model':
                self.MODEL_RX[i] = re.compile(r"(?<![a-z0-9])" + re.escape(P[i]) + r"(?![0-9])")
                left = i - 1
            elif r == 'num':
                if i > 0 and R[i - 1] == 'core' and P[i - 1].isalpha() and len(P[i - 1]) <= self.MODEL_PREFIX_MAX:
                    R[i - 1] = 'mprefix'
                    self.MODEL_RX[i] = re.compile(r"(?<![a-z0-9])" + re.escape(P[i - 1]) + r"[\s\-]?" + re.escape(P[i]) + r"(?![0-9])")
                    left = i - 2
                else:
                    self.MODEL_RX[i] = re.compile(r"(?<![0-9])" + re.escape(P[i]) + r"(?![0-9])")
                    left = i - 2                           # слово прямо перед числом — название линейки (iphone 14): обязательно
            else:
                continue
            self.MODEL_NUM[i] = ''.join(re.findall(r"\d+", P[i]))
            while left >= 0 and R[left] == 'core':
                R[left] = 'brand'
                left -= 1
        self.ROLE_AT = R
        self.role = {w: R[i] for i, w in enumerate(SW)}
        # self.CORE_IDX = [i for i, r in enumerate(R) if r in ('core', 'num', 'model', 'neg')]   # 0.1: место из сида было необязательным
        # 0.2 (разметка Andrew 20.12.2026): место из сида обязательно — «roe solicitors dublin» при «solicitors london» это мусор.
        # self.CORE_IDX = [i for i, r in enumerate(R) if r in ('core', 'num', 'model', 'neg', 'geo')]   # 0.2–0.5: уточнитель сида (price, cost) был необязательным
        # if not [i for i in self.CORE_IDX if R[i] not in ('neg', 'geo')]:   # сид из уточнителей и места (reviews london): обязательны и уточнители
        #     self.CORE_IDX = [i for i, r in enumerate(R) if r in ('core', 'num', 'model', 'neg', 'geo', 'qual')]
        # 0.6 (Andrew 20.12.2026): уточнитель сида обязателен, как остальные его слова. При сиде «rtx 3060 price» ключи
        # без цены («rtx 3060 12gb», «is rtx 3060 worth it», «rtx 3060 ram size») — мусор, а в 0.5 они принимались.
        # Ключ без уточнителя теперь «сид не найден» (GREY). Вопрос о цене «how much …» заменяет price / cost здесь же
        # (PRICE_QUALIFIERS, см. parse); синоним уточнителя по словарю («rtx 3060 cost») узнаёт L2.
        # Откат к 0.5: вернуть три строки выше.
        self.CORE_IDX = [i for i, r in enumerate(R) if r in ('core', 'num', 'model', 'neg', 'geo', 'qual')]
        self.PRICE_IDX = [i for i, r in enumerate(R) if r == 'qual' and P[i] in PRICE_QUALIFIERS]   # 0.6: их заменяет вопрос «how much»
        # направление: «from uk» в сиде — в ключе это место не должно стоять с обратным предлогом («to uk»)
        self.DIRECTION: Dict[int, str] = {}
        for i, r in enumerate(R):
            if r == 'geo':
                j = i - 1
                while j >= 0 and P[j] in ('the',):
                    j -= 1
                if j >= 0 and P[j] in _DIR_OPPOSITE:
                    self.DIRECTION[i] = P[j]
        if not [i for i in self.CORE_IDX if R[i] != 'neg']:              # сид из одних служебных слов и мест — обязательны все
            self.CORE_IDX = list(range(len(SW)))
        self.CORE = [SW[i] for i in self.CORE_IDX]
        self.MODELS = [SW[i] for i in self.MODEL_RX]
        # формы: слово сида → его написания; обратная карта «слово ключа → номера слов сида»
        self.FORMS: Dict[int, Set[str]] = {}
        for i, w in enumerate(SW):
            base = {w, plain(w), P[i]}
            if R[i] in ('core', 'brand', 'geo', 'qual'):
                f = (set(forms.get(w, ())) | base)
                if R[i] != 'geo' and P[i].isalpha():
                    f |= _inflect(P[i])
                    b0 = _base_of(P[i])
                    if b0:
                        f |= _inflect(b0)
                    f = {x for x in f if not self._alien_er(P[i], x) and not (b0 and self._alien_er(b0, x))}
            else:
                f = base
            self.FORMS[i] = {x for x in f if x}
        self.tok2seed: Dict[str, Set[int]] = collections.defaultdict(set)
        for i, f in self.FORMS.items():
            for x in f:
                self.tok2seed[x].add(i)

    @staticmethod
    def _alien_er(seed_word: str, form: str) -> bool:
        """«carer» — не форма слова car: это care + r. Окончание, приставленное прямо к слову, не считается
        формой, если «слово сида + e» — самостоятельное английское слово (car → care, plan → plane)."""
        s = _strip_pos(plain(seed_word))
        if form in (s + 'er', s + 'ers', s + 'ed', s + 'es', s + 'ing', s + 'ings') and not s.endswith('e'):
            return zf(s + 'e', 'en') >= 3.0                # cared, cares, caring — формы слова care, не car
        return False

    # ── места ────────────────────────────────────────────────────────────────────────────────────────
    def _single_place(self, tok: str, seed_mode: bool = False) -> bool:
        pop = self.geo.population(tok) if self.geo else None
        if pop is None:
            return False
        if seed_mode:                                      # tyre — город в Ливане, но в сиде это шина
            return pop >= self.GEO_SEED_POP
        z = zf(tok, 'en')
        return any(z < zmax and pop >= pmin for zmax, pmin in self.GEO_SINGLE)

    def _geo_spans(self, toks: List[str], seed_mode: bool = False) -> Dict[int, str]:
        """→ {номер слова: название места} для слов, входящих в название места."""
        out: Dict[int, str] = {}
        if not self.geo:
            return out
        P = [_strip_pos(plain(t)) for t in toks]
        n = len(P)
        i = 0
        while i < n:
            hit = 0
            for L in range(min(self.GEO_MAXN, self.geo.maxn, n - i), 1, -1):
                seg = P[i:i + L]
                if seg[0] in FUNCTION_WORDS or seg[-1] in _PREP_CONJ:      # «city of», «isle of» — обрезок названия
                    continue
                if self.geo.population(' '.join(seg)) is not None and any(zf(t, 'en') < 5.5 for t in seg):
                    hit = L
                    break
            if not hit and P[i] not in FUNCTION_WORDS and self._single_place(P[i], seed_mode):
                hit = 1
            if hit:
                name = ' '.join(P[i:i + hit])
                for j in range(i, i + hit):
                    out[j] = name
                i += hit
            else:
                i += 1
        if self.geo.codes and not seed_mode:               # короткий код (tx, nz) — только сразу после места или предлога места
            for j in range(n):
                if j in out or P[j] not in self.geo.codes:
                    continue
                if P[j] in FUNCTION_WORDS:                 # portland or · lafayette in · portland me
                    if j == n - 1 and (j - 1) in out:
                        out[j] = P[j]
                    continue
                if (j - 1) in out or (j > 0 and P[j - 1] in ('in', 'to', 'from', 'near')) or (
                        j == n - 1 and len(P[j]) >= 2 and zf(P[j], 'en') < 4.0):
                    out[j] = P[j]
        return out

    # ── разбор ключа ─────────────────────────────────────────────────────────────────────────────────
    @staticmethod
    def _split_dots(key: str) -> List[str]:
        """Слова ключа. Точка между словами — разделитель («can you.take ibuprofen», «mobile.tyre fitter»):
        по разметке Andrew 20.12.2026 такие ключи не мусор. Числа (6.5) и сокращения из одной буквы (u.k) не трогаем.
        С l0_en_0.3 ключ со склейкой режется раньше (classify, шаг 1а); разбор оставлен для отката.
        С l0_en_0.4 адрес сайта остаётся одним словом.
        Сам ключ не меняется — делим только для разбора."""
        out: List[str] = []
        for t in key.split():
            if _dot_token(t) == 'site':                    # l0_en_0.4: адрес сайта (apple.com, iphone-repair.my) — одно слово, не делим:
                out.append(t)                              # иначе «… iphone-repair.my» кончался бы на «my» и резался как обрыв
                continue
            parts = [x for x in t.split('.') if x]
            if len(parts) >= 2 and all(re.fullmatch(r"[a-z][a-z'’\-]+", x) for x in parts):
                out.extend(parts)
            else:
                out.append(t)
        return out

    def parse(self, key: str) -> dict:
        # T = key.split()                                  # 0.1
        T = self._split_dots(key)
        P = [plain(t) for t in T]
        seed_of: List[Set[int]] = []
        for t, p in zip(T, P):
            s = self.tok2seed.get(t) or self.tok2seed.get(p) or self.tok2seed.get(_strip_pos(p)) or set()
            seed_of.append(set(s))
        covered: Set[int] = set().union(*seed_of) if seed_of else set()
        joined = ' '.join(P)
        starts, pos_ = [], 0
        for p in P:
            starts.append(pos_)
            pos_ += len(p) + 1
        for mi, rx in self.MODEL_RX.items():               # модель внутри слова или из двух слов: et2850, et-2850, s21fe
            for m in rx.finditer(joined):
                covered.add(mi)
                if self.ROLE_AT[mi - 1] == 'mprefix' if mi > 0 else False:
                    covered.add(mi - 1)
                for j, st in enumerate(starts):            # слова ключа, в которые попала модель, — слова сида
                    if st < m.end() and st + len(P[j]) > m.start():
                        seed_of[j].add(mi)
        if self.PRICE_IDX and not all(i in covered for i in self.PRICE_IDX):   # 0.6: «how much …» — вопрос о цене
            Q = [_strip_pos(p) for p in P]
            if any(Q[j] == 'how' and Q[j + 1] == 'much' for j in range(len(Q) - 1)):
                covered.update(self.PRICE_IDX)
        missing = [self.SW[i] for i in self.CORE_IDX if i not in covered]
        tail_idx = [i for i in range(len(T)) if not seed_of[i]]
        return {'T': T, 'P': P, 'seed_of': seed_of, 'covered': covered, 'missing': missing, 'tail_idx': tail_idx,
                'found': not missing}

    def _kinds(self, a: dict) -> Dict[int, str]:
        """Вид каждого слова хвоста: место, служебное, число, «число + единица» и т.д."""
        T, P = a['T'], a['P']
        kd = {i: ('geo' if i in a['geo'] else self._kind(T[i], P[i])) for i in a['tail_idx']}
        for i in a['tail_idx']:                            # потерянный апостроф: shouldn t · won t · you re · what s
            q = _strip_pos(P[i])
            prev = _strip_pos(P[i - 1]) if i > 0 else ''
            if not prev.isalpha():
                continue
            if (q == 't' and (prev.endswith('n') or prev in ('can', 'won'))) or (q == 's' and len(prev) >= 2) \
                    or (q in _CONTR_TAILS and prev in _CONTR_HEADS):
                kd[i] = 'func'
                if (i - 1) in kd and kd[i - 1] == 'word' and (prev + q in _CONTR_JOINED or prev + "'" + q in FUNCTION_WORDS
                                                              or prev + "n't" in FUNCTION_WORDS or prev + q in FUNCTION_WORDS):
                    kd[i - 1] = 'func'
        for i in a['tail_idx']:                            # «6 gb», «400 mg», «12 v»: число и короткая единица — одна характеристика
            j = i + 1
            if kd.get(i) == 'num' and j in kd and kd[j] in ('word', 'letter', 'geo') and \
                    re.fullmatch(r"[a-z]{1,3}", _strip_pos(P[j])) and (kd[j] != 'geo' or a['geo'].get(j) == _strip_pos(P[j])) \
                    and zf(_strip_pos(P[j]), 'en') < 4.5:
                kd[i] = kd[j] = 'spec'
        return kd

    def _kind(self, tok: str, p: str) -> str:
        """Вид слова хвоста по форме."""
        q = _strip_pos(p)
        if not re.search(r"[a-z0-9]", q):
            return 'symbol'
        if _RX_YEAR.fullmatch(q):
            return 'year'
        if _RX_NUM.fullmatch(q):
            return 'num'
        if _RX_UNIT.fullmatch(q) or (_RX_CODE.fullmatch(q) and re.search(r"\d", q)):
            return 'spec'
        if q in FUNCTION_WORDS or tok in FUNCTION_WORDS or p in FUNCTION_WORDS:
            return 'func'
        if len(re.sub(r"[^a-z]", '', q)) == 1 and not re.search(r"\d", q):
            return 'letter'
        return 'word'

    @staticmethod
    def _foreign(w: str) -> bool:
        """Слово другого языка: его нет в английском, но оно частое в другом языке (или написано не латиницей)."""
        kind = token_lang(w)[0]
        return kind == 'script' or (kind == 'pure' and len(w) >= 4)

    # ── подготовка: поддержка слов и пар самим прогоном ──────────────────────────────────────────────
    def prepare(self, keys: Iterable[str], evidence: Optional[Dict[str, dict]] = None):
        """Один проход по всем ключам сида. evidence[ключ] = {'band': 'живой'|'спорный', 'lone': доля, …};
        без сведений все ключи считаются живыми."""
        self.ev = evidence or {}
        self._parsed: Dict[str, dict] = {}
        ws: collections.Counter = collections.Counter()
        ps: collections.Counter = collections.Counter()
        self.end_support: collections.Counter = collections.Counter()   # последние два слова живых ключей
        for k in keys:
            a = self.parse(k)
            a['geo'] = self._geo_spans(a['T'])
            a['kind'] = self._kinds(a)
            self._parsed[k] = a
            # 0.1: опору давали только ключи, «живые» по пре-фильтру. 0.2: пре-фильтр — предпроверка, L0 решает сам;
            # всё, что дошло до L0, считается одинаково.
            # if self.ev.get(k, {}).get('band', 'живой') == 'живой' and len(a['P']) >= 2:
            #     self.end_support[(_strip_pos(a['P'][-2]), _strip_pos(a['P'][-1]))] += 1
            # if not a['found'] or self.ev.get(k, {}).get('band', 'живой') != 'живой':
            #     continue
            if len(a['P']) >= 2:
                self.end_support[(_strip_pos(a['P'][-2]), _strip_pos(a['P'][-1]))] += 1
            if not a['found']:
                continue
            seen = set()
            for i in a['tail_idx']:
                kd = a['kind'][i]
                if kd == 'word':
                    w = _strip_pos(a['P'][i])
                    if w not in seen:
                        seen.add(w)
                        ws[w] += 1
                # elif kd in ('letter', 'num'):            # 0.1
                elif kd in ('letter', 'num') or (kd == 'func' and len(_strip_pos(a['P'][i])) == 1):   # 0.2: «a» и «i» тоже
                    for pr in self._pairs(a, i):
                        if pr not in seen:
                            seen.add(pr)
                            ps[pr] += 1
        self.word_support, self.pair_support = ws, ps
        self.stats['keys'] = len(self._parsed)

    @staticmethod
    def _pairs(a: dict, i: int) -> List[Tuple[str, str, str]]:
        """Пары «буква/число + сосед» для слова i: ('L', сосед слева, само) и ('R', само, сосед справа)."""
        P = a['P']
        out = []
        me = _strip_pos(P[i])
        if i > 0 and re.search(r"[a-z0-9]", P[i - 1]):
            out.append(('L', _strip_pos(P[i - 1]), me))
        if i + 1 < len(P) and re.search(r"[a-z0-9]", P[i + 1]):
            out.append(('R', me, _strip_pos(P[i + 1])))
        return out

    # ── 0.7: пометка «двойной ключ» — наш предмет вместе с другим. На решение L0 не влияет ───────────────────
    LINK_AND = frozenset(('and', 'or', '&', 'than', 'vs', 'versus'))             # перечисление и сравнение: чужое слово — сосед слова сида
    LINK_WITH = frozenset(('with', 'after', 'before', 'between', 'while', 'during'))
    LINK_IF = frozenset(('if',))                                                 # только «… if you take ibuprofen»: сразу после if — слова сида
    LINK_ADV = frozenset(('together',))                                          # наречие после слов сида — не чужое название
    NUM_WORDS = frozenset("two three four five six seven eight nine ten".split())
    RX_INSTEAD = re.compile(r"\binstead\b|\b(?:other|rather) than\b|\bin place of\b|\bbesides\b|\bexcept\b")

    def double_link(self, key: str) -> Optional[str]:
        """Связка двойного ключа («and», «after» …) или None.

        Ключ двойной, если сид найден и связка соединяет наш предмет с чужим словом:
          • and / or / than / vs — по обе стороны ближайшие содержательные слова: одно — слово сида, другое — чужое;
          • with / after / before … — сразу после связки слова сида («after taking ibuprofen»), а чужое слово есть в ключе;
            либо чужое стоит после связки, а сид целиком — по другую сторону («ibuprofen a few hours after taking naproxen»);
          • if — сразу после него слова сида («get a tattoo if you take ibuprofen»).
        Слова сида, за которыми сразу идёт чужое слово, — часть чужого названия («ibuprofen allergy», «repair kit»), это не наш предмет.
        Отрицание и замена (can't, without, instead of, other than) — не двойной ключ: наш предмет там исключён."""
        a = self._parsed.get(key)
        if a is None:
            a = self.parse(key)
            a['geo'] = self._geo_spans(a['T'])
            a['kind'] = self._kinds(a)
        if not a['found']:
            return None
        W = [_strip_pos(p) for p in a['P']]
        n = len(W)
        if self.RX_INSTEAD.search(' '.join(W)):
            return None
        body = lambda j: self.ROLE_AT[j] not in ('func', 'neg')
        kind: List[str] = []                               # own — содержательное слово сида, other — чужое, '' — служебное, число, место
        for i, w in enumerate(W):
            prev, mine = W[i - 1] if i else '', a['seed_of'][i]
            if not mine and (w in NEGATIONS or w.endswith("n't") or (w in FUNCTION_WORDS and w.endswith('nt'))
                             or (w == 't' and (prev.endswith('n') or prev == 'can'))):
                return None                                # отрицание: «if you can't take ibuprofen»
            if any(body(j) for j in mine) or (not mine and w.endswith('en') and any(body(j) for j in self.tok2seed.get(w[:-1], ()))):
                kind.append('own')                         # taken, given — форма слова сида
            elif not mine and a['kind'].get(i) in ('word', 'spec') and w not in self.NUM_WORDS:
                kind.append('other')
            else:
                kind.append('')
        need = {j for j in self.CORE_IDX if body(j)}
        full = lambda lo, hi: need <= set().union(set(), *a['seed_of'][lo:hi])         # на этом отрезке сид целиком
        near = lambda i, step: next((j for j in range(i + step, n if step > 0 else -1, step) if kind[j]), None)

        def ours(j: int) -> bool:                          # цепочка слов сида с места j не продолжается чужим словом
            while j < n and (kind[j] == 'own' or W[j].isdigit() or W[j] in self.NUM_WORDS):
                j += 1
            return j >= n or kind[j] != 'other' or W[j] in self.LINK_ADV

        for i, w in enumerate(W):
            left, right = near(i, -1), near(i, 1)
            if right is None:
                continue
            if w in self.LINK_AND:
                if left is not None and {kind[left], kind[right]} == {'own', 'other'} and (kind[right] == 'other' or ours(right)):
                    return 'and' if w == '&' else w
            elif w in self.LINK_WITH or w in self.LINK_IF:
                if kind[right] == 'own' and ours(right):
                    if 'other' in kind:
                        return w
                elif w in self.LINK_WITH:
                    o = next((j for j in range(i + 1, n) if kind[j] == 'other'), None)
                    if o is not None and (full(0, i) or full(o + 1, n)):
                        return w
        return None

    # ── решение по ключу ─────────────────────────────────────────────────────────────────────────────
    def classify(self, key: str) -> dict:
        """Решение l0_en_0.2 + правило точки (l0_en_0.3, уточнено в l0_en_0.4). L0 решает сам, вердикт пре-фильтра («живой» или «спорный») не используется.
        Из сведений берётся только одно: набирали ли мы сами отдельную букву (запись парсера о своих запросах)."""
        a = self._parsed.get(key)
        if a is None:
            a = self.parse(key)
            a['geo'] = self._geo_spans(a['T'])
            a['kind'] = self._kinds(a)
        ev = self.ev.get(key, {})
        T, P = a['T'], a['P']
        tail = ' '.join(T[i] for i in a['tail_idx'])
        pos: List[str] = []
        neg: List[str] = []
        soft: List[str] = []
        why: List[str] = []

        def out(label: str, reason: str, conf: float) -> dict:
            return {'keyword': key, 'tail': tail if a['found'] else None, 'label': label, 'decided_by': 'l0_en',
                    'reason': reason, 'signals': pos + ['-' + s for s in neg + soft], 'confidence': conf}

        # 1. жёсткие минусы, не зависящие от сида
        if any(_RX_URL.search(t) for t in key.split()):
            neg.append('tech_garbage')
            return out('TRASH', 'адрес сайта или почты в ключе', 0.95)
        # 1а. (l0_en_0.3) Точка между буквами внутри слова: слова склеены точкой («for.women», «can you.take ibuprofen»,
        #     «near.me») или это адрес сайта («apple.com»). Andrew 20.12.2026: такие ключи убирать; в разметке 260 ключей
        #     они были помечены «ок» по ошибке. В русском L0 домен в хвосте — тоже технический мусор.
        #     Не трогаем: числа (6.5, 2.0tdi), сокращения из букв (u.k, u.s.a), точку после слова с пробелом («st. paul»).
        #     Откат к l0_en_0.2: закомментировать этот блок — точка снова будет разделителем (см. _split_dots).
        #     l0_en_0.4 (Andrew 20.12.2026: «домены резать нельзя»): адрес сайта — не склейка, см. _dot_token.
        # dotted = [t for t in key.split() if _RX_DOT_GLUE.search(t) and not _RX_DOT_ABBR.fullmatch(t)]   # l0_en_0.3
        # if dotted:
        #     neg.append('dot_glue')
        #     return out('TRASH', f"точка внутри слова: «{dotted[0]}»", 0.9)
        dotted = [t for t in key.split() if _dot_token(t) == 'glue']
        if dotted:
            neg.append('dot_glue')
            return out('TRASH', f"слова склеены точкой: «{dotted[0]}»", 0.9)
        # 1б. (l0_en_0.5, Andrew 20.12.2026: «мусор проходит — это плохо») Слова склеены плюсами: кусок закодированной
        #     ссылки («iphone+12+mini+screen 3a+lcd 2foled+ 2b+digitizer+repair+part 2c+kit»). Такие ключи шли в GREY как
        #     «сид не найден». Признак — в одном слове два плюса и больше, каждый между буквами или цифрами.
        #     Не трогаем: плюс в конце слова (s21+, applecare+), отдельный плюс («wirecutter + best …»), один плюс
        #     внутри слова (m+s, wifi+cellular), «a +++». Откат к l0_en_0.4: закомментировать этот блок.
        plussed = [t for t in key.split() if _RX_PLUS_GLUE.search(t)]
        if plussed:
            neg.append('plus_glue')
            return out('TRASH', f"слова склеены плюсом: «{plussed[0]}»", 0.9)
        foreign = [T[i] for i in a['tail_idx'] if a['kind'][i] == 'word' and self._foreign(_strip_pos(P[i]))]
        if len(set(foreign)) >= 2:
            neg.append('wrong_language')
            return out('TRASH', f"слова другого языка: {', '.join(sorted(set(foreign))[:3])}", 0.9)

        # 2. сид не найден
        if not a['found']:
            if self.MODEL_RX and not any(mi in a['covered'] for mi in self.MODEL_RX):
                runs = set(re.findall(r"\d+", ' '.join(P)))
                same = {self.MODEL_NUM[mi] for mi in self.MODEL_RX if self.ROLE_AT[mi] == 'num'}   # число сида (2850) в ключе — та же модель;
                if runs and not (runs & same):                           # «буквы + цифры» (s21) сверяем целиком: a21s — другая модель
                    other = [t for t in P if re.search(r"\d", t)]
                    neg.append('wrong_model')
                    return out('TRASH', f"нет модели сида ({', '.join(self.MODELS)}), в ключе другая: {', '.join(other[:3])}", 0.9)
            return out('GREY', f"сид не найден: нет «{' '.join(a['missing'])}»", 0.4)

        # 3. место из сида стоит с обратным предлогом: сид «… from uk», ключ «… from ireland to uk»
        for gi, prep in self.DIRECTION.items():
            idx = [i for i, so in enumerate(a['seed_of']) if gi in so]
            before = []
            for i in idx:
                j = i - 1
                while j >= 0 and _strip_pos(P[j]) == 'the':
                    j -= 1
                before.append(_strip_pos(P[j]) if j >= 0 else '')
            if idx and prep not in before and any(b in _DIR_OPPOSITE[prep] for b in before):
                neg.append('geo_direction')
                return out('TRASH', f"направление обратное сиду: в сиде «{prep} {self.SW[gi]}», в ключе «{[b for b in before if b in _DIR_OPPOSITE[prep]][0]} {self.SW[gi]}»", 0.85)

        # 4. ключ = сид
        if not a['tail_idx']:
            pos.append('exact_seed')
            return out('VALID', 'запрос = сид', 0.99)

        # 5. склейка: отдельную букву набрали мы, и без неё ключ — это сам сид
        letters = [i for i in a['tail_idx'] if len(P[i]) == 1 and P[i].isalpha()]
        if letters and ev.get('lone', 0.0) >= self.LONE_MIN:
            rest = [T[i] for i in range(len(T)) if i not in letters]       # знак, добавленный Google («r & b …»), — уже не наш запрос
            if rest == self.SW:
                neg.append('glue')
                return out('TRASH', f"буква «{T[letters[0]]}» наша, Google к запросу ничего не добавил", 0.9)

        # 6. что такое каждое слово хвоста. Сид найден — слово хвоста принимается; опора нужна только одиночной букве.
        unexplained: List[str] = []
        for i in a['tail_idx']:
            kd = a['kind'][i]
            w = _strip_pos(P[i])
            if kd == 'symbol':
                continue
            pair = max((self.pair_support.get(pr, 0) for pr in self._pairs(a, i)), default=0)
            if kd == 'func':
                if w in ('a', 'i') and ev.get('lone', 0.0) >= self.LONE_MIN and pair < self.PAIR_MIN:
                    unexplained.append(T[i])               # «i heat pump»: «i» здесь не местоимение, а наша буква
                    why.append(f"«{T[i]}»: буква без опоры")
                else:
                    pos.append('func')
            elif kd == 'geo':
                pos.append('geo')
            elif kd in ('spec', 'year'):
                pos.append('spec')
            elif kd == 'num':
                pos.append('pair' if pair >= self.PAIR_MIN else 'num')
            elif kd == 'letter':
                if pair >= self.PAIR_MIN:
                    pos.append('pair')
                else:
                    unexplained.append(T[i])
                    why.append(f"«{T[i]}»: буква без опоры")
            else:
                if self._foreign(w):
                    soft.append('foreign_word')
                    why.append(f"«{T[i]}»: слово другого языка")
                elif self.word_support.get(w, 0) >= self.SUPPORT_MIN:
                    pos.append('support')
                else:
                    pos.append('word' if zf(w, 'en') > 0 else 'name')
        pos = list(dict.fromkeys(pos))

        # 7. обрыв в конце: ключ кончается артиклем, союзом, притяжательным — и так не кончаются другие ключи сида
        last = _strip_pos(P[-1])
        li = len(T) - 1
        if li in a['tail_idx'] and a['kind'].get(li) != 'geo':
            ends = self.end_support.get((_strip_pos(P[-2]), last), 0) if len(P) >= 2 else 0
            if last in _DANGLING_END and ends < self.PAIR_MIN:
                neg.append('fragment')
                return out('TRASH', f"обрыв: ключ кончается на «{T[-1]}»", 0.8)
            if last in _STRAND_PREP and _strip_pos(P[0]) not in _WH_START and ends < self.PAIR_MIN:
                soft.append('dangling')
                why.append(f"кончается предлогом «{T[-1]}»")

        # 8. решение
        if soft or unexplained:
            return out('GREY', '; '.join(why[:3]), 0.4)
        return out('VALID', 'сид найден, хвост понятен: ' + ', '.join(pos), min(0.85 + 0.03 * len(pos), 0.99))


    def classify_v01(self, key: str) -> dict:
        """Решение версии l0_en_0.1 — оставлено для отката, в работе не используется."""
        a = self._parsed.get(key)
        if a is None:
            a = self.parse(key)
            a['geo'] = self._geo_spans(a['T'])
            a['kind'] = self._kinds(a)
        ev = self.ev.get(key, {})
        T, P = a['T'], a['P']
        tail = ' '.join(T[i] for i in a['tail_idx'])
        pos: List[str] = []
        neg: List[str] = []
        soft: List[str] = []
        why: List[str] = []

        def out(label: str, reason: str, conf: float) -> dict:
            return {'keyword': key, 'tail': tail if a['found'] else None, 'label': label, 'decided_by': 'l0_en',
                    'reason': reason, 'signals': pos + ['-' + s for s in neg + soft], 'confidence': conf}

        # 1. жёсткие минусы, не зависящие от сида
        if any(_RX_URL.search(t) for t in T):
            neg.append('tech_garbage')
            return out('TRASH', 'адрес сайта или почты в ключе', 0.95)
        for i in a['tail_idx']:
            # parts = [x for x in re.split(r"[.,;:_/\\|]+", P[i]) if x]   # до проверки 15.12: косая черта — законная запись («hiking/running shoes»)
            parts = [x for x in P[i].split('.') if x]
            if len(parts) >= 2 and any(any(self.ROLE_AT[j] != 'func' for j in self.tok2seed.get(x, ())) for x in parts) \
                    and sum(1 for x in parts if len(re.sub(r"[^a-z]", '', x)) >= 2) >= 2:
                neg.append('glued')
                return out('TRASH', f"слово сида склеено знаком: «{T[i]}»", 0.9)
            if len(parts) >= 2 and '.' in P[i] and all(x.isalpha() and len(x) >= 2 and zf(x, 'en') >= 3.0 for x in parts) \
                    and len(parts[-1]) >= 4:               # последний кусок короче — похоже на адрес сайта (name.com, name.ie)
                neg.append('glued')
                return out('TRASH', f"слова склеены точкой: «{T[i]}»", 0.85)
        # 1б. (l0_en_0.5, Andrew 20.12.2026: «мусор проходит — это плохо») Слова склеены плюсами: кусок закодированной
        #     ссылки («iphone+12+mini+screen 3a+lcd 2foled+ 2b+digitizer+repair+part 2c+kit»). Такие ключи шли в GREY как
        #     «сид не найден». Признак — в одном слове два плюса и больше, каждый между буквами или цифрами.
        #     Не трогаем: плюс в конце слова (s21+, applecare+), отдельный плюс («wirecutter + best …»), один плюс
        #     внутри слова (m+s, wifi+cellular), «a +++». Откат к l0_en_0.4: закомментировать этот блок.
        plussed = [t for t in key.split() if _RX_PLUS_GLUE.search(t)]
        if plussed:
            neg.append('plus_glue')
            return out('TRASH', f"слова склеены плюсом: «{plussed[0]}»", 0.9)
        foreign = [T[i] for i in a['tail_idx'] if a['kind'][i] == 'word' and self._foreign(_strip_pos(P[i]))]
        if len(set(foreign)) >= 2:
            neg.append('wrong_language')
            return out('TRASH', f"слова другого языка: {', '.join(sorted(set(foreign))[:3])}", 0.9)

        # 2. сид не найден
        if not a['found']:
            if self.MODEL_RX and not any(mi in a['covered'] for mi in self.MODEL_RX):
                runs = set(re.findall(r"\d+", ' '.join(P)))
                same = {self.MODEL_NUM[mi] for mi in self.MODEL_RX if self.ROLE_AT[mi] == 'num'}   # число сида (2850) в ключе — та же модель;
                if runs and not (runs & same):                           # «буквы + цифры» (s21) сверяем целиком: a21s — другая модель
                    other = [t for t in P if re.search(r"\d", t)]
                    neg.append('wrong_model')
                    return out('TRASH', f"нет модели сида ({', '.join(self.MODELS)}), в ключе другая: {', '.join(other[:3])}", 0.9)
            return out('GREY', f"сид не найден: нет «{' '.join(a['missing'])}»", 0.4)

        # 3. ключ = сид
        if not a['tail_idx']:
            pos.append('exact_seed')
            return out('VALID', 'запрос = сид', 0.99)

        # 4. склейка: одиночная буква наша, Google ничего не добавил
        letters = [i for i in a['tail_idx'] if len(P[i]) == 1 and P[i].isalpha()]
        if letters and ev.get('lone', 0.0) >= self.LONE_MIN:
            rest = [T[i] for i in range(len(T)) if i not in letters and re.search(r"[a-z0-9]", P[i])]
            if rest == self.SW:                            # те же слова в том же порядке: Google вернул наш запрос с буквой
                neg.append('glue')
                return out('TRASH', f"буква «{T[letters[0]]}» наша, Google к запросу ничего не добавил", 0.9)

        # 5. эхо сида («what is a heat pump or heat pump») — ОТКЛЮЧЕНО после проверки 15.12 на 13 сидах:
        # из 14 срезанных ключей 11 были настоящими («why is a heat pump called a heat pump»,
        # «heat pump vs no heat pump», название фирмы с сидом дважды). Повтор слова сида подряд режет пре-фильтр (R15).
        # core_words = [i for i in self.CORE_IDX if self.ROLE_AT[i] != 'neg']
        # if len(core_words) >= 2 and all(sum(1 for so in a['seed_of'] if i in so) >= 2 for i in core_words):
        #     neg.append('seed_echo')
        #     return out('TRASH', 'сид повторён в ключе дважды', 0.85)

        # 6. что такое каждое слово хвоста.
        # Живой ключ (по пре-фильтру): обычное слово или название Google принёс сам — этого достаточно.
        # Спорный ключ: слово должно иметь опору — стоять в хвосте нескольких живых ключей этого сида.
        live = ev.get('band', 'живой') == 'живой'
        unexplained: List[str] = []
        for i in a['tail_idx']:
            kd = a['kind'][i]
            w = _strip_pos(P[i])
            if kd == 'symbol':
                continue
            if kd == 'func':
                # «a» и «i» — слова, но в спорном ключе, где отдельную букву набрали мы, это может быть наша буква («i heat pump»)
                if len(w) == 1 and not live and ev.get('lone', 0.0) >= self.LONE_MIN and \
                        max((self.pair_support.get(pr, 0) for pr in self._pairs(a, i)), default=0) < self.PAIR_MIN:
                    unexplained.append(T[i])
                    why.append(f"«{T[i]}»: буква без опоры")
                else:
                    pos.append('func')
            elif kd == 'geo':
                pos.append('geo')
            elif kd in ('spec', 'year'):
                pos.append('spec')
            elif kd in ('letter', 'num'):
                sup = max((self.pair_support.get(pr, 0) for pr in self._pairs(a, i)), default=0)
                if sup >= self.PAIR_MIN:
                    pos.append('pair')
                elif kd == 'num' and live:
                    pos.append('num')
                else:
                    unexplained.append(T[i])
                    why.append(f"«{T[i]}»: {'буква' if kd == 'letter' else 'число'} без опоры")
            else:
                if self._foreign(w):
                    soft.append('foreign_word')
                    why.append(f"«{T[i]}»: слово другого языка")
                elif self.word_support.get(w, 0) >= self.SUPPORT_MIN:
                    pos.append('support')
                elif live:
                    pos.append('word' if zf(w, 'en') > 0 else 'name')
                else:
                    unexplained.append(T[i])
                    why.append(f"«{T[i]}»: {'незнакомое слово' if zf(w, 'en') == 0 else 'слово'} без опоры в живых ключах")
        pos = list(dict.fromkeys(pos))

        # 7. обрыв в конце: ключ кончается артиклем, союзом, притяжательным — и так не кончаются другие живые ключи
        last = _strip_pos(P[-1])
        li = len(T) - 1
        if li in a['tail_idx'] and a['kind'].get(li) != 'geo':
            ends = self.end_support.get((_strip_pos(P[-2]), last), 0) if len(P) >= 2 else 0
            if last in _DANGLING_END and ends < self.PAIR_MIN:          # «find my» — название, им кончается много ключей
                neg.append('fragment')
                return out('TRASH', f"обрыв: ключ кончается на «{T[-1]}»", 0.8)
            if last in _STRAND_PREP and _strip_pos(P[0]) not in _WH_START and ends < self.PAIR_MIN:
                soft.append('dangling')
                why.append(f"кончается предлогом «{T[-1]}»")

        # 8. решение
        if soft or unexplained:
            return out('GREY', '; '.join(why[:3]), 0.4)
        if not live and ev.get('mech') in self.TAIL_BUILT:
            soft.append('tail_built')
            return out('GREY', 'хвост понятен, но Google достроил его сам по концу запроса (спорный ключ)', 0.5)
        return out('VALID', 'хвост понятен: ' + ', '.join(pos), min(0.85 + 0.03 * len(pos), 0.99))


def apply_l0_filter_en(result: Dict[str, Any], seed: str, evidence: Optional[Dict[str, dict]] = None,
                       forms: Optional[Dict[str, Set[str]]] = None, geo: Optional[GeoNames] = None,
                       qualifiers: Optional[Iterable[str]] = None) -> Dict[str, Any]:
    """Английский L0 для списка ключей одного сида. Интерфейс — как у русского apply_l0_filter.

    result["keywords"] — список строк или словарей с полем "query"; evidence — сведения по ключу: нужна только
    доля источников с нашей отдельной буквой ({'lone': …}); forms — формы слов сида (PreFilterEN.FORMS); geo — источник
    мест; qualifiers — слова-уточнители из меток парсера.
    """
    t0 = time.perf_counter()
    items = result.get("keywords", []) or []
    keys = []
    for it in items:
        kw = (it if isinstance(it, str) else it.get("query", "")).strip().lower()
        keys.append(' '.join(kw.split()))
    flt = L0FilterEN(seed, forms=forms, geo=geo, keys_for_forms=keys, qualifiers=qualifiers)
    flt.prepare([k for k in keys if k], evidence)
    valid, grey, trash, trace = [], [], [], []
    for it, k in zip(items, keys):
        if not k:
            continue
        r = flt.classify(k)
        r['double'] = flt.double_link(k) if r['label'] != 'TRASH' else None                       # 0.7: пометка для L2.5
        trace.append(r)
        if r['label'] == 'VALID':
            valid.append(it)
        elif r['label'] == 'TRASH':
            trash.append(it)
        else:
            grey.append(it)
    result["keywords"] = valid
    result["keywords_grey"] = list(result.get("keywords_grey", [])) + grey
    anchors = list(result.get("anchors", []))
    for it in trash:
        kw = it if isinstance(it, str) else it.get("query", "")
        anchors.append(f"[L0] {kw}")
    result["anchors"] = anchors
    result["_l0_trace"] = trace
    result.setdefault("_filter_timings", {})["l0"] = {"total": round(time.perf_counter() - t0, 3), "build": L0_EN_BUILD}
    return result
