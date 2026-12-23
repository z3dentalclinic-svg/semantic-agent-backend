"""
pre_filter_en.py — английский пре-фильтр: правила R1–R13 (брак и эхо парсинга) + оценка синтетики f.

Независимый модуль EN-цепочки (решение Andrew 13.12.2026: фильтры под английский — отдельные, по тому же принципу,
что в русской версии; проверка «синтетика / живой запрос» стоит здесь же, в пре-фильтре). Русские фильтры не
импортируются и не меняются. Модули парсеров тоже не импортируются: всё, что нужно знать о наших запросах,
приходит во входных данных.

Основа — исследование на сиде iphone repair (документ «Фильтр синтетики: формула f и правила R1–R13», 13.12.2026,
код synthetic_filter_code.zip). Здесь тот же расчёт собран в один модуль и обобщён на любой сид.

ВХОД
  seed            сид
  records         {ключ: Rec}; Rec — словарь:
                    "runs"      set прогонов, вернувших ключ (имя прогона или парсера)
                    "parsers"   set парсеров (suffix / prefix / infix / missed)
                    "types"     set типов подсказки Google (QUERY, TAIL, ENTITY, NAVIGATION)
                    "subtypes"  set подтипов (int)
                    "queries"   список (запрос, cp) — наши запросы, на которые пришёл ключ, в порядке источников
  breakage_tokens слова сломанных вариантов сида, которые набирает наш генератор
                  (MissedGeneratorEN.broken_variants + морф-варианты суффикса) — их даёт адаптер входа
                  parser/prefilter_input_en.py; он же даёт breakage_map: слово поломки → слова сида за ним.

ВЫХОД (в тех же записях)
  "action"  '' (в работе) | 'брак' | 'дубль' | 'место' / 'хвост' (0.4–0.5: отложен, R16, R17)      "rule"  R1 … R18      "twin"  двойник для дубля
  "mech"    класс механизма Google A / A2 / B / C / D / E / F
  "f"       оценка 0…1      "band"  'живой' | 'спорный' | 'синтетика'

РЕЖИМЫ
  mode="baseline"  поведение исследования 13.12 без изменений — для сверки с документом и для отката;
  mode="v1"        правки 13–14.12 (см. PREFILTER_EN_CHANGES ниже).
"""

import collections
import math
import re
import unicodedata
from typing import Dict, Iterable, List, Optional, Sequence, Set, Tuple

from wordfreq import zipf_frequency as zf

# PREFILTER_EN_BUILD = "pre_en_0.1"   # ← до 14.12.2026 19:18: без свёртки «ключ + наша буква» и без пометки
# PREFILTER_EN_BUILD = "pre_en_0.2"   # ← до 14.12.2026 19:56: без правил R14 и R15 (эхо слов сида)
# PREFILTER_EN_BUILD = "pre_en_0.3"   # ← до 23.12.2026: без правила R16 (место подставил Google)
# PREFILTER_EN_BUILD = "pre_en_0.4"   # ← 23.12.2026, 00:50: без правила R17 (хвост подставил Google)
# PREFILTER_EN_BUILD = "pre_en_0.5"   # ← 23.12.2026, 02:40: без правила R18 (осколок слова сида)
# PREFILTER_EN_BUILD = "pre_en_0.6"   # ← 23.12.2026, 08:30: оценка f снимала и настоящие запросы (importing car from uk)
# PREFILTER_EN_BUILD = "pre_en_0.7"   # ← 23.12.2026, 08:55: R11 снимал запросы людей с цифрой (…ibuprofen 4 hours after tylenol)
# PREFILTER_EN_BUILD = "pre_en_0.8"   # ← 23.12.2026, 09:10: R12 и R1–R3 снимали запросы людей (how many ibuprofens…, …with vitamin d)
# PREFILTER_EN_BUILD = "pre_en_0.9"   # ← 23.12.2026, 10:05: одно «иностранное» слово снимало запрос людей (…a vaillant combi boiler)
PREFILTER_EN_BUILD = "pre_en_0.10"

# Правки режима v1 против исследования 13.12 (план согласован с Andrew 13.12.2026; откат — mode="baseline"):
PREFILTER_EN_CHANGES = """
 1. «Число парсеров» — число разных парсеров, а не прогонов (на iphone repair инфикс шёл двумя прогонами и считался дважды).
 2. Одиночная буква (R1, R2, R3) и цифра (R11). Условия правил прежние, но добавлена проверка по ВСЕМ запросам,
    вернувшим ключ. Символ — след нашего перебора, только если всё сразу:
      а) мы набрали его не меньше чем в 98% источников ключа;
      б) это не буква самого сида (t shirt, vitamin d, usb c) и не сочетание, которое Google пишет и сам, без
         нашего ввода (iphone x, vitamin c, dublin 2) — такие сочетания собираются по самим данным прогона;
      в) Google ничего не добавил к нашему запросу (хотя бы в одном источнике), либо символ стоит там же, где мы
         его набрали (в 90% источников), либо в этом месте рядом с этим словом мы перебрали 4+ разных буквы
         (для цифр последний признак не применяется: размеры и номера меняются и в настоящих запросах).
    Буква, которую поставил Google (vitamin d, plan b, gas x, can u take, адреса, «3 mobile»), остаётся.
    Исключения, вписанные руками («iphone x», буквы a / i), заменены расчётом.
 3. Поломка сида (R12) проверяется по всем источникам, а не по одному запросу-примеру. Курсор внутри слова и знаки
    делят слово так, как его видит Google (i|phone, iph-one). Если слово сида хотя бы в одном источнике стояло
    целым, а Google всё равно вернул ключ без него — замена его собственная, ключ остаётся. Формы слова сида
    (единственное / множественное число, -ing / -ed) и региональные написания (colour / color, tyre / tire —
    справочник VarCon) поломкой не бывают; слово самого сида не бывает поломкой другого слова сида (what ≠ heat).
    Порог опечатки зависит от длины слова: до 5 букв — 1 правка, длиннее — 2.
    Слово сида с приклеенным знаком (iphone. / fitting_near) — наш знак в любом случае.
 4. Эхо запроса (R13): ключ равен нашему запросу во всех источниках (раньше — в запросе-примере при одном парсере).
    Запрос с опечаткой в одну букву, которую Google поправил (uy → buy), — тот же запрос; достроенное слово
    (us → usa, p → price) — уже подсказка Google.
 5. Другой язык (R4): если в ключе есть все значимые слова сида, слово латиницей его не снимает — это имя,
    название или место (buket yilmaz london solicitors). Без полного сида ключ снимают два и больше чужих слова,
    если их больше, чем английских. Слово не латиницей снимает ключ всегда.
 6. Нет слов сида (R10): слово сида узнаётся и в другом региональном написании (tyre → tire, tires).
 7. Ключ класса C, возвращённый в цепь, получает стартовую оценку 0,5 (а не долю живых класса C ≈ 0):
    иначе возвращённые ключи (iphone repair 15 pro max screen) остаются спорными.
 8. (pre_en_0.2, решение Andrew 14.12.2026 19:18) Наша буква в конце ключа, для которой эхо не доказано:
      а) если Google заменил слово сида другим словом (в ключе нет какого-то значимого слова сида) и в работе
         есть такой же ключ без буквы — ключ сворачивается в него как дубль (правило R1):
         «iphone battery replacement m» → «iphone battery replacement»;
      б) остальные такие ключи не режутся, но «живыми» не называются: полоса «спорный» и пометка note
         («iphone repair gili t», «…with mucinex d», «can you take advil e» — по данным прогона их не различить).
    «Наша буква» — набрана нами не меньше чем в 98% источников ключа, не буква самого сида и не сочетание,
    которое Google пишет сам. Новых запросов к Google правка не делает.
 9. (pre_en_0.3, решение Andrew 14.12.2026 19:56) Два правила из русского пре-фильтра, по смыслу — эхо слов сида:
      R14 — хвост только из слов сида: сид стоит в ключе целиком, а всё остальное — слова самого сида
            («iphone repair iphone», «rtx 3060 price price», «what is a heat pump heat pump»);
      R15 — слово сида два раза подряд («iphone repair repair nyc», «what is a heat heat pump»).
    Повтор другого слова не трогается: это бывают названия («iphone repair woy woy», «mumbai mumbai maharashtra»).
    Русские правила «сид целиком два раза» и «слово из спецсимволов» не перенесены: на 12 сидах первое резало
    настоящее название («iphone repair 4 less visalia formerly the iphone repair guy visalia»), второе — знаки
    & и $ в настоящих названиях («mills & reeve solicitors london», «$50 iphone repair»).
10. (pre_en_0.4, решение Andrew 23.12.2026 00:23: «они искажают информацию… отделить от сырья и отставить в сторону,
    чтобы не жечь на них деньги при прогоне через платные фильтра») Правило R16 — место подставил Google.
    Подсказка с подтипом 402 собрана так: Google взял наш запрос и сам дописал к нему город, в котором стоит
    компьютер, откуда ушёл запрос («mobile tractor tyre fitting hauptwache», «car hire no deposit verona nj»).
    Проверка на пяти сидах: пометка стоит у 350 из 350 ключей с городами наших прокси и ни у одного из 290 британских
    «near rhyl». Такие ключи получают действие «место», в работу не идут и складываются отдельно. Если та же
    подсказка пришла и как настоящий запрос людей (тип QUERY: «mobile tyre fitting cambridge»), ключ остаётся.
    Правило стоит последним, после расчёта оценок: у остальных ключей ничего не меняется.
11. (pre_en_0.5, 23.12.2026) Правило R17 — хвост подставил Google (подтип 671). Тот же ход, что в R16, только вместо
    города прокси Google дописывает к нашему тексту хвост популярного в Ирландии запроса на те же первые буквы:
    «mobile tyre fitting near me» + jack / units / fitter cork / ad (хвосты запросов «mobile tyre jack», «mobile tyre units»),
    «solicitors london» + yvonne bambury / kildare street / instead of dublin, «car hire no deposit» + sit finance dublin.
    Людям такие запросы не принадлежат, часть из них приклеена к нашим сломанным вариантам сида («mobile yre fitting
    near me tyres bray»). Проверка: на шести сидах просмотрены все 294 таких ключа — настоящих запросов среди них нет.
    Действие — «хвост», ключ откладывается так же, как в R16, и только если не пришёл как настоящий запрос (тип QUERY).
12. (pre_en_0.6, 23.12.2026; решение Andrew 00:23: опечатки и поломки от наших проб — точно мусор) Правило R18 —
    осколок слова сида. Проба ломает слово сида пополам («can you take i|buprofen»), Google чинит слово, а оторванную
    букву оставляет: «can you take i ibuprofen with sudafed». Второй вид — от слова сида осталась одна первая буква на
    его месте: «c you take ibuprofen on empty stomach». Прежние правила такой ключ пропускали: буква стоит в середине
    и похожа на слово. Условия (все сразу):
      • буква рядом со словом сида, которое с неё начинается, либо стоит на месте пропавшего слова сида;
      • букву набрали мы — не меньше чем в 98% источников ключа, и ни разу ключ не пришёл на запрос, где слова сида
        целы, а этой буквы нет;
      • для первого вида — пара «буква + слово» доказана всей выдачей: хотя бы у половины ключей с этой парой среди
        источников есть само разломанное слово, и ни один ключ с этой парой не подтверждён целым запросом.
    Поэтому остаются «can i import cars from china to uk» (пару «i import» Google пишет сам), «big w women's running
    shoes», «m and s solicitors london». Проверка на 13 сидах: снято 82 ключа ibuprofen и 5 чужих мусорных, годных — 0.
13. (pre_en_0.7, 23.12.2026; Andrew 08:19: «собрать из всех источников… это очень важно») Ключ, на котором Google не
    оставил ни одного признака достройки, синтетикой не бывает. Оценка f — среднее по соседям, и настоящий запрос тонул
    среди своих же склеенных продолжений: «importing car from uk» (тип QUERY, 281 источник) получал f 0,03 из-за сотен
    «importing car from uk to …», «mobile tyre fittings near me» — 0,002, а «car hire 0 deposit», «how much to ship a car
    from uk to ireland» — 0, потому что их нашёл только один парсер. Такой ключ не ниже полосы «спорный»: дальше его судят
    фильтры цепочки. Условие: класс A (запрос людей по меткам Google) либо класс A2, E, F без типа TAIL и без подтипов
    10, 21, 160, 402, 579, 671. Проверка на пяти сидах: вернулось 17, 22, 24, 28 и 15 ключей, склеек среди них нет.
14. (pre_en_0.8, 23.12.2026) Цифра в запросе человека (R11). Мы набираем «can you take ibuprofen 4», Google достраивает
    настоящий запрос «can you take ibuprofen 4 hours after tylenol». Правило видело, что цифра набрана нами и стоит на том
    же месте, и считало ключ эхом; на полном наборе прогонов так пропадала вся семья «… 4 / 5 hours after …». Эхо цифры —
    это ключ, к которому Google ничего не добавил. Если же Google дописал к цифре свои слова и сам пометил ключ как запрос
    людей (класс A), цифра настоящая. Буквы не трогаются: там перебор a…z даёт и помеченные «запросы» («e heat pump»).
15. (pre_en_0.9, 23.12.2026) Просмотрены все запросы людей (класс A), снятые правилами на полных наборах: ibuprofen — 224,
    ещё пять сидов — 1 380. Четыре случая, где правило било по настоящему запросу; все правки — только для класса A:
      а) R12, форма слова сида. Формой считалось слово, которое есть в частотном словаре; у названий лекарств и марок
         формы там нет, поэтому «how many ibuprofens can you take in 24 hours» (97 ключей) шли как наша поломка. Теперь
         формой считается и «слово сида + обычное окончание», если оно стоит в 3+ запросах людей;
      б) R12, разрыв слова. «take d mannose» принималось за разорванное «taked». Если первая часть сама — целое слово
         сида, разрыва нет;
      в) R1–R3. Решение принимается по той букве, на которую указало правило, а не по любой другой одиночной букве
         ключа: «can u take ibuprofen with z pack», «can u take ibuprofen after c section»;
      г) R1. Последняя буква после значимого слова, которое написал сам Google, — часть названия, а не наш перебор:
         «can you take ibuprofen with vitamin d», «…after taking vitamin c». После служебных слов и слов сида — как раньше
         («can you take ibuprofen with f» снимается). Сюда же — буквы через &, которого мы не набирали («f&p heat pump»).
16. (pre_en_0.10, 23.12.2026) То же по остальным сидам (списки снятых запросов людей просмотрены у всех 13):
      а) R4. Одно слово, которое словарь считает иностранным, — это марка или место: «how much does it cost to install a
         vaillant combi boiler» (670 источников), «rent car no deposit otopeni». Запрос людей (класс A) не снимается, если
         своих, английских слов не меньше трёх и больше двух на каждое чужое;
      б) R12. Слитное написание слов сида («rtx3060 price in india», «what is a heatpump») и притяжательная форма
         («solicitor's office london») — написание людей, а не наша поломка. Ключ сворачивается в обычный, если тот есть
         в сырье; если его нет — остаётся;
      в) буквы через & — и у подсказок-названий (класс E: «j & s law firm london»);
      г) R11, буква. Если сид стоит в ключе целиком, а слово сразу после буквы написал сам Google, буква — часть имени:
         «iphone repair c scheme» (район Джайпура), «iphone repair w warren», «iphone repair t mobile».
    Остаток, который правило пока не различает (смотреть глазами в списке снятых запросов людей, parser/export_en.py):
    настоящее слово, совпавшее с куском слова сида, — «iphone 17 air screen replacement» (rep|air).
"""

# ─────────────────────────────────────────────────────────────────────────────
# Общие функции
# ─────────────────────────────────────────────────────────────────────────────

_ZW = re.compile(r'[​-‏⁠﻿]')
# похожие буквы кириллицы и греческого → латиница (наши поломки lat2cyr)
_CONF = str.maketrans({'а': 'a', 'е': 'e', 'о': 'o', 'р': 'p', 'с': 'c', 'х': 'x', 'у': 'y', 'і': 'i', 'ј': 'j',
                       'ѕ': 's', 'ԁ': 'd', 'ο': 'o', 'ρ': 'p', 'α': 'a', 'ν': 'v', 'κ': 'k', 'τ': 't', 'ι': 'i'})
_LETTER = re.compile(r'^[^a-z0-9]*([a-z])[^a-z0-9]*$')          # одна буква, символы вокруг не в счёт
_AMP = re.compile(r'(?<![a-z0-9])([a-z])\s?&\s?([a-z])(?![a-z0-9])')          # pre_en_0.9: две буквы через &
_OTHER_LANGS = ['de', 'fr', 'es', 'it', 'nl', 'pt', 'pl', 'sv', 'da', 'nb', 'tr', 'fi', 'cs', 'ro', 'hu', 'id', 'ms',
                'vi', 'fil', 'ca', 'sh', 'sk', 'sl', 'lt', 'lv']
GOOD_SUBTYPES = {7, 8, 13, 30, 512}
PLACE_GLUE_SUBTYPE = 402            # pre_en_0.4: к нашему запросу Google дописал место, откуда запрос пришёл
PLACE_GLUE_ACTION = 'место'
TAIL_GLUE_SUBTYPE = 671             # pre_en_0.5: к нашему запросу Google дописал хвост популярного рядом запроса
TAIL_GLUE_ACTION = 'хвост'
GLUE_ACTIONS = (PLACE_GLUE_ACTION, TAIL_GLUE_ACTION)      # отложенные ключи: в работу не идут, складываются отдельно
SYNTH_SUBTYPES = {10, 21, 160, 402, 579, 671}             # pre_en_0.7: следы достройки ключа самим Google


# слова нашего запроса: звёздочка — отдельное слово; знаки-разделители делят слово, апостроф — нет
_QTOK_SPLIT = re.compile(r"\*+|[^\s*\-_:+./,&;=|~^\"()\[\]{}<>!?#@%$\\]+")
_QTOK_WS = re.compile(r"\*+|[^\s*]+")


VARIANTS_FILE = "en_spelling_variants.json.gz"   # справочник региональных написаний (VarCon), лежит рядом с модулем


def load_variants(path: Optional[str] = None) -> Dict[str, List[str]]:
    """Справочник региональных написаний: слово → его написания в других вариантах английского
    (американский, британский, канадский, австралийский). Нет файла — пустой справочник."""
    import gzip
    import json
    import os
    if path is None:
        path = os.path.join(os.path.dirname(os.path.abspath(__file__)), VARIANTS_FILE)
    if not os.path.exists(path):
        return {}
    with gzip.open(path, 'rt', encoding='utf-8') as f:
        return json.load(f)['variants']


def norm_key(s: str) -> str:
    return ' '.join((s or '').lower().split())


def plain(s: str) -> str:
    """Ключ без невидимых символов, с латиницей вместо похожих букв и без ударений."""
    t = _ZW.sub('', s).translate(_CONF)
    t = ''.join(c for c in unicodedata.normalize('NFKD', t) if not unicodedata.combining(c))
    return ' '.join(t.split())


def _nk(z: str) -> str:
    return unicodedata.normalize('NFKD', z).encode('ascii', 'ignore').decode()


def lev(a: str, b: str) -> int:
    d = list(range(len(b) + 1))
    for i, ca in enumerate(a, 1):
        p, d[0] = d[0], i
        for j, cb in enumerate(b, 1):
            p, d[j] = d[j], min(d[j] + 1, d[j - 1] + 1, p + (ca != cb))
    return d[-1]


def _sig(t: List[str], i: int, step: int) -> Optional[str]:
    """Следующее / предыдущее значимое слово (не из одних символов)."""
    j = i + step
    while 0 <= j < len(t):
        if re.search(r'[a-z0-9]', t[j]):
            return t[j]
        j += step
    return None


def _single(tok: str) -> Optional[str]:
    m = _LETTER.match(tok)
    return m.group(1) if m else None


_tok_cache: Dict[str, Tuple[Optional[str], str]] = {}


def token_lang(tok: str) -> Tuple[Optional[str], str]:
    """→ (класс, язык): 'script' (не латиница) | 'pure' (нет в английском, частое в другом языке) |
    'foreign' (редкое в английском, частое в другом) | 'english' | None."""
    r = _tok_cache.get(tok)
    if r is not None:
        return r
    res: Tuple[Optional[str], str] = (None, '')
    sc = {unicodedata.name(ch, '').split(' ')[0] for ch in tok if ch.isalpha()}
    if sc and 'LATIN' not in sc:
        res = ('script', next(iter(sc)))
    elif sc == {'LATIN'} and len([c for c in tok if c.isalpha()]) >= 3 and all(c.isalpha() or c in "'-" for c in tok):
        en = zf(tok, 'en')
        best, lang = max((zf(tok, l), l) for l in _OTHER_LANGS)
        if en == 0 and best >= 3.5:
            res = ('pure', lang)
        elif en < 2.5 and best >= 3.0:
            res = ('foreign', lang)
        elif en >= 3.0:
            res = ('english', 'en')
    _tok_cache[tok] = res
    return res


def mech_class(types: Iterable[str], subtypes: Iterable[int]) -> str:
    """Класс механизма Google по типам и подтипам подсказки (mech3 из архива)."""
    st = set(subtypes)
    ty = set(types)
    q = 'QUERY' in ty or (not ty and bool(st & GOOD_SUBTYPES))
    if q and st & GOOD_SUBTYPES:
        return 'A'
    if 751 in st:
        return 'E'
    if st & {671, 402}:
        return 'B'
    if 160 in st:
        return 'C'
    if 21 in st and 'TAIL' not in ty and not q:
        return 'C'
    if 'TAIL' in ty or 10 in st:
        return 'D'
    if q:
        return 'A2'
    return 'F'


def confirmed_by(key: str, q: str, cp: Optional[int], bt: Set[str]) -> bool:
    """Ключ подтверждён чистым запросом: запрос без звёздочек, поломок сида и не-ASCII; все целые слова запроса
    есть в ключе, слово у курсора — начало слова ключа; ключ не равен запросу (rule_clean.py из архива)."""
    if not q or '*' in q or re.search(r'[^\x00-\x7f]', q):
        return False
    words = q.split(' ')
    if any(w in bt for w in words if w):
        return False
    if key == q.strip():
        return False
    kt = key.split()
    c = cp if (cp is not None and cp >= 0) else len(q)
    pi, pos = None, 0
    for n, w in enumerate(words):
        if pos <= c <= pos + len(w):
            pi = n
            break
        pos += len(w) + 1
    for n, w in enumerate(words):
        if not w:
            continue
        if n == pi:
            if not any(t.startswith(w) for t in kt):
                return False
        elif w not in kt:
            return False
    return True


# ─────────────────────────────────────────────────────────────────────────────
# Повторный отлов: доля живых по классам без разметки (capture.py из архива, без scipy)
# ─────────────────────────────────────────────────────────────────────────────

def _betaln(a: float, b: float) -> float:
    return math.lgamma(a) + math.lgamma(b) - math.lgamma(a + b)


def _bb_logp(k: int, a: float, b: float, n: int) -> float:
    return math.log(math.comb(n, k)) + _betaln(k + a, n - k + b) - _betaln(a, b)


def fit_capture(freq: Sequence[float], n: int = 4):
    """freq[j] = число ключей, пойманных j+1 ловушками (j = 0…n-1). Бета-биномиальная модель живых ключей,
    подгонка по ключам, пойманным 2…n раз. → (a, b, q), где q — доля живых ключей, которых ловят 2+ ловушки,
    среди пойманных хоть раз. None, если данных мало."""
    f = [float(x) for x in freq]
    if sum(f[1:]) < 30:
        return None

    def nll(ta: float, tb: float) -> float:
        a, b = math.exp(ta), math.exp(tb)
        lp = [_bb_logp(k, a, b, n) for k in range(n + 1)]
        z = math.log(sum(math.exp(x) for x in lp[2:]))
        return -sum(f[k - 1] * (lp[k] - z) for k in range(2, n + 1))

    # Симплекс Нелдера — Мида по (ln a, ln b) от точки (0, 0), как в архиве (scipy там — тот же метод).
    # Первая версия здесь шла спуском по сетке и застревала в узкой долине: q выходил 0,63 вместо 0,55.
    pts = [(0.0, 0.0), (0.5, 0.0), (0.0, 0.5)]
    vals = [nll(*p) for p in pts]
    for _ in range(2000):
        order = sorted(range(3), key=lambda i: vals[i])
        pts = [pts[i] for i in order]
        vals = [vals[i] for i in order]
        if abs(vals[2] - vals[0]) < 1e-12 and max(abs(pts[i][j] - pts[0][j]) for i in (1, 2) for j in (0, 1)) < 1e-10:
            break
        cx, cy = (pts[0][0] + pts[1][0]) / 2, (pts[0][1] + pts[1][1]) / 2
        wx, wy = pts[2]
        rx, ry = cx + (cx - wx), cy + (cy - wy)
        fr = nll(rx, ry)
        if fr < vals[0]:
            ex, ey = cx + 2 * (cx - wx), cy + 2 * (cy - wy)
            fe = nll(ex, ey)
            pts[2], vals[2] = ((ex, ey), fe) if fe < fr else ((rx, ry), fr)
        elif fr < vals[1]:
            pts[2], vals[2] = (rx, ry), fr
        else:
            if fr < vals[2]:
                kx, ky = cx + 0.5 * (rx - cx), cy + 0.5 * (ry - cy)
            else:
                kx, ky = cx + 0.5 * (wx - cx), cy + 0.5 * (wy - cy)
            fk = nll(kx, ky)
            if fk < min(fr, vals[2]):
                pts[2], vals[2] = (kx, ky), fk
            else:
                bx, by = pts[0]
                pts = [pts[0]] + [(bx + 0.5 * (x - bx), by + 0.5 * (y - by)) for x, y in pts[1:]]
                vals = [vals[0]] + [nll(*p) for p in pts[1:]]
    ta, tb = pts[min(range(3), key=lambda i: vals[i])]
    a, b = math.exp(ta), math.exp(tb)
    p = [math.exp(_bb_logp(k, a, b, n)) for k in range(n + 1)]
    q = sum(p[2:]) / sum(p[1:])
    return a, b, q


# ─────────────────────────────────────────────────────────────────────────────
# Пре-фильтр
# ─────────────────────────────────────────────────────────────────────────────

class PreFilterEN:
    # параметры формулы f (документ, раздел 7)
    ALPHA = 1.0
    LIVE_T = 0.7
    SYN_T = 0.3
    HEAD_MIN = 0.7
    CORE_MIN_PARSERS = 2
    CORE_MIN_PARSERS_MORPH = 3
    MIN_CORE = 50            # слово своего хвоста: ключей ядра
    MIN_END = 50             # последним словом хвоста кончаются ключей ядра
    MAX_DF = 10              # соседний хвост: в скольких ключах сида
    ECHO_QUERY_SHARE = 0.30  # R11: доля QUERY у пары
    ITERS = 200
    TOL = 1e-6
    # доли живых по классам на iphone repair (документ) — запас, когда повторный отлов посчитать нельзя
    P0_FALLBACK = {'A': 0.80, 'A2': 0.77, 'E': 0.68, 'F': 0.23, 'B': 0.05, 'D': 0.01, 'C': 0.0}

    P0_RESCUED = 0.5         # v1: стартовая оценка ключа класса C, возвращённого в цепь
    TYPED_MIN = 0.98            # v1: символ «наш», если набран нами не меньше чем в 98% источников ключа
    PLACE_MIN = 0.90            # v1: …и не меньше чем в 90% стоит там же, где мы его набрали (или есть источник-эхо)
    SPONT_SHARE = 0.20          # v1: Google написал символ сам, если его нет хотя бы в 20% источников ключа
    COLLOC_CLASSES = ('A', 'A2', 'E')   # v1: …и только в подсказках-запросах (на наши поломки Google дописывает мусор сам)
    COLLOC_MIN_KEYS = 3         # v1: сочетание «слово + символ» настоящее, если Google сам написал его в 3+ ключах…
    COLLOC_MIN_SHARE = 0.10     # v1: …и это не меньше 10% ключей с таким сочетанием
    ECHO_DIVERSITY = 4          # v1: 4+ разных букв в одном месте рядом с одним словом — след перебора (для цифр не применяется)
    OWN_LANG_GAP = 0.5          # v1 (pre_en_0.10): своё слово — в английском чаще, чем в чужом языке, хотя бы в 3 раза (0,5 по шкале zipf)
    NAME_MAX_ZIPF = 6.0         # v1 (pre_en_0.9): значимое слово — реже этой частоты (тот же порог, что у слов сида: with 7,0; vitamin 4,6)
    WORD_LETTER_ZIPF = 6.5      # одиночная буква — самостоятельное слово языка (a: 7,4; i: 7,1; остальные ≤ 5,9)
    NOTE_OWN_LETTER = 'буква наша, эхо не доказано'   # v1 (pre_en_0.2): пометка ключа с нашей буквой в конце
    CURSOR_SPLITS_WORD = True   # v1: курсор внутри слова запроса делит его на два (i|phone → i, phone). False — не делит
    FORM_ENDINGS = ('s', 'es', 'ed', 'ing', 'er', 'ers')   # v1: окончания форм слова сида (грамматика, не список слов)
    FORM_ENDINGS_E = ('d', 'r', 'rs')                      # v1: …после конечной e (hire → hired, hirer)
    FORM_MIN_LIVE = 3        # v1 (pre_en_0.9): …или «слово сида + окончание» стоит в стольких запросах людей (класс A)
    FORM_MIN_ZIPF = 3.0      # v1: «настоящее английское слово» для форм короче слова сида (solicitor, panel, shoe)

    def __init__(self, seed: str, breakage_tokens: Iterable[str], mode: str = "v1",
                 count_runs_as_parsers: bool = False, forms: Optional[Dict[str, Set[str]]] = None,
                 breakage_map: Optional[Dict[str, Iterable[str]]] = None,
                 variants: Optional[Dict[str, List[str]]] = None):
        """count_runs_as_parsers=True — «число парсеров» = число прогонов (так считалось в исследовании на
        iphone repair, где инфикс шёл двумя прогонами); по умолчанию — число разных парсеров.
        forms — явный список форм слов сида (только для сверки с архивом, где он был вписан руками)."""
        assert mode in ("baseline", "v1")
        self.mode = mode
        self.seed = norm_key(seed)
        self.SW = self.seed.split()
        self.count_runs = count_runs_as_parsers
        self.BT = {t for t in breakage_tokens if t}
        self.SEEDISH = set(self.SW) | self.BT | {plain(t) for t in self.BT}
        self.BT_RARE = {t for t in self.SEEDISH if zf(t, 'en') < 2.5}
        self.CONTENT = [w for w in self.SW if zf(w, 'en') < 6.0] or list(self.SW)
        # слова сида, для которых ищем поломки и эхо (в архиве — оба слова сида iphone repair)
        self.SEEDW = [w for w in self.CONTENT if w.isalpha() and len(w) >= 3] or list(self.CONTENT)
        self._forms_given = forms
        self.FORMS: Dict[str, Set[str]] = {s: {s} for s in self.SEEDW}
        self.ALLF: Set[str] = set(self.SEEDW)
        self.PAIR: Dict[Tuple[str, str], List[int]] = collections.defaultdict(lambda: [0, 0])
        self.stats: Dict[str, object] = {}
        # v1: к какому слову сида относится каждое слово наших поломок; справочник региональных написаний
        self.bmap: Dict[str, Set[str]] = {t: set(ws) for t, ws in (breakage_map or {}).items()}
        self.variants = variants if variants is not None else (load_variants() if mode != 'baseline' else {})
        self._sw_cache: Dict[str, frozenset] = {}
        self._q_cache: Dict[tuple, list] = {}
        self._t_cache: Dict[tuple, tuple] = {}
        self._k_cache: Dict[str, List[str]] = {}
        self.VARF: Set[str] = set()
        self._sw_exact: Dict[str, Set[str]] = {}
        self._whole: Set[str] = set(self.SW)
        self._seed_set: Set[str] = set(self.SW)                      # pre_en_0.3: слова сида (R14, R15)
        self._seed_rx = re.compile(r'(?<![a-z0-9])' + re.escape(' '.join(self.SW)) + r'(?![a-z0-9])')
        self._seed_run: Dict[str, int] = {}                          # сколько раз подряд слово стоит в самом сиде
        _i = 0
        while _i < len(self.SW):
            _j = _i
            while _j + 1 < len(self.SW) and self.SW[_j + 1] == self.SW[_i]:
                _j += 1
            self._seed_run[self.SW[_i]] = max(self._seed_run.get(self.SW[_i], 1), _j - _i + 1)
            _i = _j + 1
        self._sym: Dict[str, Dict[int, tuple]] = {}
        self._live_tok: Dict[str, int] = {}                          # pre_en_0.9: слово → в скольких запросах людей (класс A) стоит
        self.COLLOC: Set[tuple] = set()
        self.DIV: Dict[tuple, int] = {}
        self._near = self.near if mode == 'baseline' else self.near_v1

    # ── вспомогательное ──────────────────────────────────────────────────────

    def n_parsers(self, x: dict) -> int:
        return len(x['runs']) if self.count_runs else len(x['parsers'])

    @staticmethod
    def example_query(x: dict) -> str:
        return x['queries'][0][0] if x['queries'] else ''

    def _build_forms(self, keys: Iterable[str]):
        """Формы слов сида: слово начинается со слова сида, длиннее не больше чем на 3 буквы и есть в английском
        корпусе. На iphone repair это ровно список из архива (repairs, repaired, repairing, repairer, repairers, iphones)."""
        if self._forms_given is not None:
            self.FORMS = {s: set(self._forms_given.get(s, {s})) | {s} for s in self.SEEDW}
        else:
            toks = set()
            for k in keys:
                toks.update(k.split())
            for s in self.SEEDW:
                # and t.isalpha() and zf(t, 'en') > 0}          (до pre_en_0.9)
                self.FORMS[s] = {s} | {t for t in toks if t != s and t.startswith(s) and len(t) <= len(s) + 3
                                       and t.isalpha() and (zf(t, 'en') > 0 or self._live_form(t, s))}
        self.ALLF = set().union(*self.FORMS.values()) if self.FORMS else set()

    # ── R1–R3, R7, R10 (apply_rules.py) ──────────────────────────────────────

    def r1(self, k: str) -> bool:
        if 'iphone' in self.SW and re.search(r'phone x$', k):
            return False
        return bool(re.search(r'(^|\s)[^a-z0-9\s]*[a-z]$', k))

    def r2(self, k: str) -> bool:
        t = k.split()
        if len(t) < 2:
            return False
        l = _single(t[0])
        if not l or l in ('a', 'i'):
            return False
        nx = _sig(t, 0, 1)
        return nx is not None and (nx in self.SEEDISH or plain(nx) in self.SEEDISH)

    def r3(self, k: str) -> bool:
        t = k.split()
        for i in range(1, len(t) - 1):
            l = _single(t[i])
            if not l or l in ('a', 'i'):
                continue
            if 'iphone' in self.SW and l == 'x' and t[i - 1].endswith('phone'):
                continue
            nx, pv = _sig(t, i, 1), _sig(t, i, -1)
            if nx is None or pv is None or len(nx) < 2 or not (nx in self.SEEDISH or plain(nx) in self.SEEDISH):
                continue
            if re.fullmatch(r'\d+', pv) or pv in self.SW or (pv + l) in self.SEEDISH:
                return True
        return False

    def r7(self, k: str) -> bool:
        t = k.split()
        if len(t) < 2:
            return False
        l = _single(t[0])
        if not l or l in ('a', 'i'):
            return False
        nx = _sig(t, 0, 1)
        if nx is None or nx in self.SEEDISH:
            return False
        glued = re.sub(r'[^a-z0-9]', '', nx)
        return any(len(w) >= 3 and w in glued and glued != w for w in self.SW) or any(
            len(b) >= 5 and b in glued and glued != b for b in self.BT_RARE)

    def has_seed(self, k: str) -> bool:
        t = k.split()
        for i, w in enumerate(t):
            p = plain(w)
            for c in self.CONTENT:
                if c in w or c in p or (len(c) >= 4 and (w.startswith(c[:4]) or p.startswith(c[:4]))):
                    return True
            if w in self.BT_RARE or p in self.BT_RARE:
                return True
            if i + 1 < len(t) and (w + t[i + 1]) in self.SEEDISH and any(c in (w + t[i + 1]) for c in self.CONTENT):
                return True
        return False

    def _live_form(self, t: str, s: str) -> bool:
        """pre_en_0.9 (п. 15а): «слово сида + обычное окончание» стоит в 3+ запросах людей — это форма слова (ibuprofens)."""
        ends = self.FORM_ENDINGS + (self.FORM_ENDINGS_E if s.endswith('e') else ())
        return t[len(s):] in ends and self._live_tok.get(t, 0) >= self.FORM_MIN_LIVE

    def foreign_strong(self, k: str) -> bool:
        return any(token_lang(t)[0] in ('script', 'pure') for t in k.split() if t not in self.SEEDISH)

    # ── R11 / R12 (rules_echo_brk.py, r12v2.py) ──────────────────────────────

    def near(self, t: str, s: str) -> bool:
        """t — искажение слова сида s."""
        t = _nk(t)
        raw = t
        t = re.sub(r'[^a-z0-9]', '', t)
        if not t:
            return False
        if t in self.ALLF:
            return raw != t and t in self.FORMS[s]                         # символ внутри слова: iph-one, repair's
        if s in t and any(o in t for o in self.SEEDW if o != s):
            return True                                                    # склейка слов сида: iphonerepair
        if len(t) >= 2 and s.startswith(t):
            return True                                                    # обрыв: iph, rep, repai
        if len(t) >= 4 and any(lev(t, f) <= 2 for f in self.FORMS[s]):
            return True                                                    # опечатка в любой форме
        if t.startswith(s) and len(t) <= len(s) + 3:
            return True                                                    # хвост: iphonees, iphone2
        return False

    def seed_of_accent(self, t: str) -> Optional[str]:
        """Слово сида, к которому относится токен с нашим «ударением» (repáir, iphóne)."""
        p = _nk(t)
        for s in self.SEEDW:
            if any(p.startswith(f[:5]) for f in self.FORMS[s]):
                return s
        return None

    def breakage(self, key: str, query: str) -> Optional[str]:
        """Поломка сида: в ключе стоит наше искажение слова сида (оно есть в нашем запросе), а правильной формы
        этого слова в ключе нет. → ключ с правильным словом на месте искажения, иначе None."""
        return self._breakage_q(key, set(_nk(query.lower()).replace('*', ' ').split()))

    # def _breakage_q(self, key, q, intact=None, q_all=None):          (до pre_en_0.9)
    def _breakage_q(self, key: str, q: Set[str], intact: Optional[Set[str]] = None, q_all: Optional[Set[str]] = None,
                    live: bool = False) -> Optional[str]:
        """q — слова, которые набрали мы (в архиве — слова запроса-примера, в v1 — слова всех источников).
        intact (v1) — слова сида, которые хотя бы в одном источнике мы набрали целыми: если Google и на целое
        слово вернул ключ без него, замена — его собственная, а не след нашей поломки."""
        intact = intact or set()
        qa = q if q_all is None else q_all        # v1: разрыв слова при целом сиде — наш, только если набран в каждом источнике
        hits = []
        for i, t in enumerate(key.split()):
            if _nk(t) != t:
                s = self.seed_of_accent(t)
                if s is not None:
                    hits.append((i, i + 1, s))
        w = _nk(key).split()
        for s in self.SEEDW:
            F = self.FORMS[s]
            for i, t in enumerate(w[:-1]):
                if (t + w[i + 1]) in F and t in qa and w[i + 1] in qa:
                    if live and t in F:                      # pre_en_0.9 (п. 15б): слово сида целое — «take d mannose»
                        continue
                    hits.append((i, i + 2, s))
                    break
            if any(t in F for t in w):
                continue
            for i, t in enumerate(w):
                if s in intact and not self._marked_seed(t):
                    continue                    # слово сида со знаком (iphone., fitting_near) — наш знак в любом случае
                if i + 1 < len(w) and (t + w[i + 1]) in (F | {s}) and t in q and w[i + 1] in q:
                    hits.append((i, i + 2, s))
                    break
                if self._near(t, s) and t in q:
                    hits.append((i, i + 1, s))
                    break
        if not hits:
            return None
        w2 = w[:]
        spans: Dict[Tuple[int, int], str] = {}
        for a, b, s in hits:
            spans.setdefault((a, b), s)
        for (a, b), s in sorted(spans.items(), reverse=True):
            t = re.sub(r'[^a-z0-9]', '', ''.join(w[a:b]))
            if len(self.SEEDW) > 1 and all(o in t for o in self.SEEDW):
                w2[a:b] = list(self.SEEDW)                                 # слитые слова сида: iphonerepair
            else:
                w2[a:b] = [s]
        return ' '.join(w2)

    def _people_spelling(self, k: str) -> Optional[str]:
        """pre_en_0.10 (п. 16б): слова сида написаны слитно или через дефис (rtx3060, heatpump, heat-pump) либо слово сида с 's.
        → ключ обычным написанием; None — в ключе нет такого слова или есть и другая поломка."""
        glued = {}
        for a in range(len(self.SW)):
            for b in range(a + 2, len(self.SW) + 1):
                part = self.SW[a:b]
                if all(len(w) >= 2 for w in part):
                    glued[''.join(part)] = part
        out, hit = [], False
        for t in k.split():
            base = re.sub(r"['’`]s$", '', t)
            if t.replace('-', '') in glued and t not in self.SW:
                out += glued[t.replace('-', '')]; hit = True
            elif base != t and (base in self.ALLF or base in self.SW):
                full = base + 's'
                out.append(full if full in self.ALLF else base); hit = True
            else:
                out.append(t)
        if not hit:
            return None
        if any(self._near(t, s) for t in out for s in self.SEEDW if t not in self.ALLF and t not in self.SW):
            return None
        return ' '.join(out)

    def _marked_seed(self, t: str) -> bool:
        """Слово со знаком, внутри которого стоит слово сида: iphone. / repair: / fitting_near / tyre+fitting."""
        if t in self.ALLF or not re.search(r"[^a-z0-9'’`]", t):
            return False
        parts = [p_ for p_ in re.split(r"[^a-z0-9'’`]+", t) if p_]
        return any(p_ in self.ALLF for p_ in parts)

    def glued_digit(self, key: str, query: str) -> Optional[str]:
        """R12 v2: поломка сида, которую Google достроил цифрами (repair16, iphone12, 0repairs)."""
        return self._glued_digit_q(key, set(_nk(query.lower()).replace('*', ' ').split()))

    def _glued_digit_q(self, key: str, q: Set[str], intact: Optional[Set[str]] = None) -> Optional[str]:
        intact = intact or set()
        w = _nk(key).split()
        for s in self.SEEDW:
            F = self.FORMS[s]
            if any(t in F for t in w) or s in intact:
                continue
            for i, t in enumerate(w):
                if t in q:
                    continue
                core = re.sub(r'\d', '', t)
                if core not in F or core == t:
                    continue
                if not any(len(u) >= 3 and t.startswith(u) and u != t and re.sub(r'\d', '', u) and self._near(u, s) for u in q):
                    continue
                m = re.match(r'^(\d*)([a-z]+)(\d*)$', t)
                if not m:
                    continue
                parts = [p for p in (m.group(1), m.group(2), m.group(3)) if p]
                return ' '.join(w[:i] + parts + w[i + 1:])
        return None

    def seedish_tok(self, t: str) -> bool:
        if self.mode != 'baseline' and t in self.SW:
            return True
        return t in self.ALLF or any(self._near(t, s) for s in self.SEEDW)

    def pairs(self, w0: List[str]) -> List[Tuple[str, str]]:
        """Пары «слово сида — одиночная буква/цифра (или серия)» в ключе."""
        w = [t for t in w0 if re.search(r'[a-z0-9]', t)]
        out = []
        i = 0
        while i < len(w):
            if len(w[i]) == 1 and w[i].isalnum():
                j = i
                while j < len(w) and len(w[j]) == 1 and w[j].isalnum():
                    j += 1
                run = ' '.join(w[i:j])
                left = w[i - 1] if i > 0 else None
                right = w[j] if j < len(w) else None
                if i > 0 and (run in ('a', 'i') if self.mode == 'baseline' else (len(run) == 1 and run.isalpha() and self._word_letter(run))):
                    i = j
                    continue
                if left is not None and self.seedish_tok(left):
                    out.append((left, run))
                if right is not None and self.seedish_tok(right) and (left is None or self.seedish_tok(left)):
                    out.append((run, right))
                i = j
            else:
                i += 1
        return out

    def echo(self, key: str, toks: Optional[List[str]] = None) -> bool:
        ps = self.pairs(key.split() if toks is None else toks)
        if not ps:
            return False
        sh = 0.0
        for p in ps:
            a = self.PAIR[p]
            sh += a[1] / max(1, a[0] + a[1])
        return sh / len(ps) < self.ECHO_QUERY_SHARE

    def is_variant(self, tok: str) -> bool:
        """Морф-форма слова сида: начинается со слова сида и длиннее его на 1–3 буквы (repairs, iphones)."""
        return any(tok != s and tok.startswith(s) and len(tok) - len(s) <= 3 for s in self.SEEDW)


    # ══ режим v1 ═════════════════════════════════════════════════════════════
    # Правила те же, что в архиве, но каждое «наш ввод» проверяется по ВСЕМ запросам-источникам ключа,
    # а не по виду ключа и не по одному запросу-примеру. v1 срезает не больше, чем архив (кроме R4 и R13).

    def _word_letter(self, l: str) -> bool:
        """Одиночная буква, которая сама по себе слово языка (a, i) — по частоте в корпусе, без списка."""
        return zf(l, 'en') >= self.WORD_LETTER_ZIPF

    def _inflections(self, s: str) -> Set[str]:
        """Формы слова, которые не начинаются с него самого: единственное число, основа от -ing / -ed,
        множественное на -ies, формы с удвоением (fit → fitting). Только настоящие слова корпуса."""
        c: Set[str] = set()
        if len(s) > 4 and s.endswith('ies'):
            c.add(s[:-3] + 'y')
        if len(s) > 4 and s.endswith(('ses', 'xes', 'zes', 'ches', 'shes')):
            c.add(s[:-2])
        if len(s) > 3 and s.endswith('s') and not s.endswith('ss'):
            c.add(s[:-1])
        if len(s) > 5 and s.endswith('ing'):
            b = s[:-3]
            c.update({b, b + 'e'})
            if len(b) > 2 and b[-1] == b[-2]:
                c.add(b[:-1])
        if len(s) > 4 and s.endswith('ed'):
            b = s[:-2]
            c.update({b, b + 'e'})
            if len(b) > 2 and b[-1] == b[-2]:
                c.add(b[:-1])
        if s.endswith('y') and len(s) > 3:
            c.add(s[:-1] + 'ies')
        if s.endswith('e'):
            c.add(s[:-1] + 'ing')
        if len(s) >= 3 and s[-1] not in 'aeiouywx' and s[-2] in 'aeiou':
            c.update({s + s[-1] + 'ing', s + s[-1] + 'ed'})
        return {x for x in c if x != s and len(x) >= 3 and x.isalpha() and zf(x, 'en') >= self.FORM_MIN_ZIPF}

    def _build_forms_v1(self, keys: Iterable[str]):
        """Формы и региональные написания слов сида + точная карта «слово → слово сида»."""
        self._build_forms(keys)                                  # основа — как в архиве (слово сида + до 3 букв)
        if self._forms_given is None:
            # …но окончание должно быть окончанием формы слова (-s, -es, -ed, -ing, -er, -ers; после e: -d, -r, -rs):
            # иначе «формами» становятся чужие слова (car → care, card, cart; import → importa)
            for s in self.SEEDW:
                ends = self.FORM_ENDINGS + (self.FORM_ENDINGS_E if s.endswith('e') else ())
                self.FORMS[s] = {t for t in self.FORMS[s] if t == s or t[len(s):] in ends}
            self.VARF = set()
            for s in self.SEEDW:
                base = set(self.FORMS[s])
                F = base | self._inflections(s)
                for w in list(F):
                    for v in self.variants.get(w, ()):
                        if v.isalpha() and zf(v, 'en') > 0:
                            F.add(v)
                            F |= self._inflections(v)
                            F |= {x for x in (v + 's', v + 'es') if zf(x, 'en') >= self.FORM_MIN_ZIPF}
                            if w in base:                       # написание самого слова сида или его формы «слово + окончание»
                                self.VARF |= {v} | {x for x in (v + 's', v + 'es') if zf(x, 'en') >= self.FORM_MIN_ZIPF}
                self.FORMS[s] = F
            self.ALLF = set().union(*self.FORMS.values()) if self.FORMS else set()
        self._sw_exact = {}
        for w in self.SW:
            self._sw_exact.setdefault(w, set()).add(w)
        for s2, F in self.FORMS.items():
            for f_ in F:
                self._sw_exact.setdefault(f_, set()).add(s2)
        for t, ws in self.bmap.items():
            for c in (t, plain(t)):
                if len(re.sub(r'[^a-z0-9]', '', c)) >= 2:        # одиночный символ словом сида не считается
                    self._sw_exact.setdefault(c, set()).update(ws)
        self._whole = set(self.SW) | self.ALLF
        self._sw_cache.clear()
        self._q_cache.clear()
        self._t_cache.clear()
        self._k_cache.clear()

    def near_v1(self, t: str, s: str) -> bool:
        """Как near, но: слово самого сида и его формы — не поломка; порог опечатки зависит от длины слова."""
        t = _nk(t)
        raw = t
        t = re.sub(r'[^a-z0-9]', '', t)
        if not t:
            return False
        if t in self.ALLF:
            return raw != t and t in self.FORMS[s]
        if t in self.SW:
            return False
        if len(t) >= 2 and (s in self.bmap.get(raw, ()) or s in self.bmap.get(t, ())):
            return True                                   # слово, которое наш генератор набирал вместо этого слова сида
        if s in t and any(o in t for o in self.SEEDW if o != s):
            return True
        if len(t) >= 2 and s.startswith(t):
            return True
        if len(t) >= 4 and any(lev(t, f) <= (1 if len(f) <= 5 else 2) for f in self.FORMS[s]):
            return True
        if t.startswith(s) and len(t) <= len(s) + 3:
            return True
        return False

    def _sw(self, tok: str) -> frozenset:
        """Слова сида, которые стоят за токеном (само слово, форма, наша поломка, искажение). Пусто — обычное слово."""
        r = self._sw_cache.get(tok)
        if r is not None:
            return r
        res: Set[str] = set()
        p = plain(tok)
        p2 = re.sub(r'[^a-z0-9]', '', p)
        for c in (tok, p, p2):
            if c in self._sw_exact:
                res |= self._sw_exact[c]
        if not res and len(p2) >= 2:
            for s in self.SEEDW:
                if self.near_v1(p, s):
                    res.add(s)
        r = frozenset(res)
        self._sw_cache[tok] = r
        return r

    def _same(self, a: str, b: str) -> bool:
        return a == b or bool(self._sw(a) & self._sw(b))

    @staticmethod
    def _one(tok: str) -> Optional[str]:
        """Одиночная буква или цифра (символы вокруг не в счёт)."""
        m = _LETTER.match(tok)
        if m:
            return m.group(1)
        m = re.fullmatch(r'[^a-z0-9]*([0-9])[^a-z0-9]*', tok)
        return m.group(1) if m else None

    def _ktoks(self, key: str) -> List[str]:
        """Слова ключа. Слово со знаком внутри делится на части, только если это наша склейка: все части — слова
        сида (их формы, наши поломки) или одиночные символы и хотя бы одна — слово сида (0-iphone → 0, iphone;
        fitting_near → fitting, near). Обычные 8.5, h&m, t&e остаются целыми."""
        r = self._k_cache.get(key)
        if r is not None:
            return r
        out: List[str] = []
        for w in key.split():
            if not re.search(r'[a-z0-9]', plain(w)):
                continue
            parts = [p_ for p_ in _QTOK_SPLIT.findall(w) if re.search(r'[a-z0-9]', plain(p_))]
            if len(parts) > 1:
                seedy = [p_ in self.ALLF or self._seedish(p_) for p_ in parts]
                if any(seedy) and all(sd or self._one(p_) for sd, p_ in zip(seedy, parts)):
                    out.extend(parts)
                    continue
            out.append(w)
        if len(self._k_cache) < 2000000:
            self._k_cache[key] = out
        return out

    @staticmethod
    def _qwords(q: str, cp: Optional[int], split_marks: bool = True) -> Tuple[List[str], Set[int]]:
        """Слова нашего запроса так, как их видит Google: курсор внутри слова делит его на два (i|phone → i, phone),
        знаки-разделители тоже (0-iphone → 0, iphone; iph-one → iph, one); апостроф слово не делит.
        → (слова; номера слов, которые Google достраивает или заменяет: слово вплотную к курсору (с любой стороны),
        а при курсоре в конце — последнее)."""
        ql = q.lower()
        at_end = cp is None or cp < 0 or cp >= len(ql.rstrip())
        toks: List[str] = []
        comp: Set[int] = set()
        rx = _QTOK_SPLIT if split_marks else _QTOK_WS
        for m in rx.finditer(ql):
            w, a_, b_ = m.group(), m.start(), m.end()
            parts = [(w, a_, b_)]
            if PreFilterEN.CURSOR_SPLITS_WORD and not at_end and a_ < cp < b_:
                parts = [(ql[a_:cp], a_, cp), (ql[cp:b_], cp, b_)]
            for t, st_, e in parts:
                if not t.strip('*'):
                    if not toks or toks[-1] != '*':
                        toks.append('*')
                    continue
                if not re.search(r'[a-z0-9]', plain(t)):
                    continue
                toks.append(t)
                if not at_end and (e == cp or st_ == cp):      # слово вплотную к курсору — с любой стороны
                    comp.add(len(toks) - 1)
        if at_end:
            for i in range(len(toks) - 1, -1, -1):
                if toks[i] != '*':
                    comp.add(i)
                    break
        return toks, comp

    def _qparse(self, q: str, cp: Optional[int]) -> list:
        """Наш запрос → варианты разбора [(слова, номера достраиваемых слов, одиночные символы)].
        '*' остаётся отдельным словом («здесь что угодно»). Второй вариант — со склеенными кусками наших
        разрывов слова сида (i phone → iphone, r epair → repair)."""
        ck = (q, cp)
        r = self._q_cache.get(ck)
        if r is not None:
            return r
        toks, comp = self._qwords(q, cp)
        out = [(toks, comp)]
        mt: List[str] = []
        mcomp: Set[int] = set()
        i = 0
        changed = False
        while i < len(toks):
            a_ = toks[i]
            if a_ != '*' and i + 1 < len(toks) and toks[i + 1] != '*':
                j = re.sub(r'[^a-z0-9]', '', plain(a_) + plain(toks[i + 1]))
                if j in self._whole and plain(a_) not in self._whole and plain(toks[i + 1]) not in self._whole:
                    if i in comp or (i + 1) in comp:
                        mcomp.add(len(mt))
                    mt.append(j)
                    i += 2
                    changed = True
                    continue
            if i in comp:
                mcomp.add(len(mt))
            mt.append(a_)
            i += 1
        if changed:
            out.append((mt, mcomp))
        r = [(t, c, {self._one(w) for w in t if w != '*'} - {None}) for t, c in out]
        self._q_cache[ck] = r
        return r

    def _seed_own(self, K: List[str], i: int, c: str) -> bool:
        """Одиночная буква/цифра ключа — это буква самого сида (t shirt, vitamin d, usb c)."""
        S = self.SW
        for j, w in enumerate(S):
            if self._one(w) != c:
                continue
            if j > 0 and i > 0 and self._same(K[i - 1], S[j - 1]):
                return True
            if j < len(S) - 1 and i < len(K) - 1 and self._same(K[i + 1], S[j + 1]):
                return True
            if len(S) == 1:
                return True
        return False

    def _typed_here(self, K: List[str], i: int, c: str, Q: List[str], comp: Set[int]) -> bool:
        """Символ набран нами в запросе Q в том же месте: соседи слева и справа совпадают. Край запроса, '*'
        и слово под курсором совпадают с чем угодно: там Google дописывает и заменяет сам."""
        nK, nQ = len(K), len(Q)
        for p, w in enumerate(Q):
            if w == '*' or self._one(w) != c:
                continue
            ok = True
            for d in (-1, 1):
                pq = p + d
                if pq < 0 or pq >= nQ or pq in comp:
                    continue
                if Q[pq] == '*':
                    # за звёздочкой стоит наше следующее слово: в ключе оно должно быть по ту же сторону от символа
                    # (на любом расстоянии). «…heat pump * 3» → «what is a 3 phase heat pump»: цифра не на месте.
                    while 0 <= pq < nQ and Q[pq] == '*':
                        pq += d
                    if pq < 0 or pq >= nQ or pq in comp:
                        continue
                    side = K[:i] if d < 0 else K[i + 1:]
                    if not any(self._same(kt, Q[pq]) or (len(Q[pq]) >= 3 and kt.startswith(Q[pq])) for kt in side):
                        ok = False
                        break
                    continue
                ik = i + d
                if ik < 0 or ik >= nK:
                    ok = False
                    break
                if not (self._same(K[ik], Q[pq]) or (len(Q[pq]) >= 3 and K[ik].startswith(Q[pq]))):
                    ok = False
                    break
            if ok:
                return True
        return False

    def _nothing_added(self, K: List[str], Q: List[str]) -> bool:
        """Google ничего не добавил: каждое слово ключа есть в нашем запросе (порядок может быть другим)."""
        Qw = [w for w in Q if w != '*']
        return all(any(self._same(k, w) for w in Qw) for k in K)

    def _symbol_stats(self, K: List[str], queries: Sequence[Tuple[str, Optional[int]]]) -> Dict[int, tuple]:
        """Для каждого одиночного символа ключа — что о нём говорят источники:
        позиция → (символ, источников, где он набран нами, где набран в том же месте, есть ли источник-эхо).
        Источник-эхо — запрос, к которому Google не добавил ни слова (ключ собран из наших же слов)."""
        pos = [(i, self._one(w)) for i, w in enumerate(K)]
        pos = [(i, c) for i, c in pos if c]
        if not pos:
            return {}
        n = len(queries)
        typed = {i: 0 for i, _c in pos}
        here = {i: 0 for i, _c in pos}
        pure = {i: False for i, _c in pos}
        for q, cp in queries:
            ps = self._qparse(q, cp)
            na = None
            for i, c in pos:
                t = h = False
                for Q, comp, singles in ps:
                    if c not in singles:
                        continue
                    t = True
                    if self._typed_here(K, i, c, Q, comp):
                        h = True
                        break
                if not t:
                    continue
                typed[i] += 1
                if na is None:
                    na = any(self._nothing_added(K, Q) for Q, _comp, _s in ps)
                if na:
                    pure[i] = True
                if h or na:
                    here[i] += 1
        return {i: (c, n, typed[i], here[i], pure[i]) for i, c in pos}

    @staticmethod
    def _slots(K: List[str], i: int) -> Tuple[List[tuple], Optional[tuple]]:
        """Место символа в ключе → (ключи для сочетаний «слово + символ», ключ для счёта перебора).
        E — символ последний (слово слева), S — первый (слово справа), ML / MR — в середине."""
        n = len(K)
        if n < 2:
            return [], None
        if i == n - 1:
            return [('E', K[i - 1])], ('E', K[i - 1])
        if i == 0:
            return [('S', K[1])], ('S', K[1])
        return [('ML', K[i - 1]), ('E', K[i - 1]), ('MR', K[i + 1]), ('S', K[i + 1])], ('ML', K[i - 1])

    def _collect_symbols(self, R: Dict[str, dict]):
        """Один проход по всем ключам. Собирает:
        • сведения об одиночных символах каждого ключа (_symbol_stats);
        • сочетания «слово + символ», которые Google пишет сам, без нашего ввода (iphone x, vitamin d, dublin 2);
        • след перебора: сколько разных букв (и отдельно цифр) мы набрали в одном и том же месте рядом с одним словом."""
        self._sym = {}
        sp = collections.Counter()
        al = collections.Counter()
        div: Dict[tuple, Set[str]] = collections.defaultdict(set)
        for k, x in R.items():
            K = self._ktoks(k)
            st = self._symbol_stats(K, x['queries'])
            if not st:
                continue
            self._sym[k] = st
            for i, (c, n, typed, _h, _p) in st.items():
                if n == 0:
                    continue
                cs, ds = self._slots(K, i)
                own = (n - typed) / n >= self.SPONT_SHARE and mech_class(x['types'], x['subtypes']) in self.COLLOC_CLASSES
                for sl in cs[:1] + cs[2:3]:                      # считаем сочетание в его собственном месте
                    al[(sl, c)] += 1
                    if own:
                        sp[(sl, c)] += 1
                if ds is not None and typed / n >= self.TYPED_MIN:
                    div[(ds, c.isdigit())].add(c)
        self.COLLOC = {pr for pr, m in sp.items() if m >= self.COLLOC_MIN_KEYS and m / al[pr] >= self.COLLOC_MIN_SHARE}
        self.DIV = {sl: len(v) for sl, v in div.items()}
        self.stats['collocations'] = len(self.COLLOC)

    def _is_echo(self, k: str, K: List[str], i: int, x: dict) -> bool:
        """Одиночный символ ключа — след нашего перебора, если всё сразу:
        1) он набран нами почти во всех источниках ключа;
        2) это не буква самого сида (t shirt) и не сочетание, которое Google пишет и сам (iphone x, vitamin d);
        3) Google к нашему запросу ничего не добавил (хотя бы в одном источнике), либо символ стоит там же, где мы
           его набрали, либо в этом месте рядом с этим словом мы перебрали много разных букв (repair + a…z)."""
        st = self._sym.get(k)
        if st is None:
            st = self._sym[k] = self._symbol_stats(K, x['queries'])
        if i not in st:
            return False
        c, n, typed, here, pure = st[i]
        if n == 0 or typed / n < self.TYPED_MIN:
            return False
        if self._seed_own(K, i, c):
            return False
        if c.isdigit() and not pure and self.mode != 'baseline' and mech_class(x['types'], x['subtypes']) == 'A':      # pre_en_0.8 (п. 14)
            return False
        cs, ds = self._slots(K, i)
        if any((sl, c) in self.COLLOC for sl in cs):
            return False
        if pure or here / n >= self.PLACE_MIN:
            return True
        return ds is not None and not c.isdigit() and self.DIV.get((ds, False), 0) >= self.ECHO_DIVERSITY

    def _google_name(self, K: List[str], i: int, x: dict) -> bool:
        """pre_en_0.9 (п. 15г): перед последней буквой стоит значимое слово, которое написал сам Google (vitamin d, hepatitis b)."""
        if i < 1:
            return False
        w = K[i - 1]
        if len(w) < 3 or not w.isalpha() or self._sw(w) or self._seedish(w) or not 0 < zf(w, 'en') < self.NAME_MAX_ZIPF:
            return False
        return any(w not in q.lower() for q, _cp in x['queries'])

    def _google_after(self, k: str, x: dict) -> bool:
        """pre_en_0.10 (п. 16г): сид в ключе целиком, а слово сразу после одиночной буквы написал сам Google (repair c scheme)."""
        if not self.all_content_present(k):
            return False
        K = self._ktoks(k)
        pos = [i for i, w in enumerate(K) if (self._one(w) or '').isalpha()]
        if not pos:
            return False
        qs = [q.lower() for q, _cp in x['queries']]
        for i in pos:
            w = K[i + 1] if i + 1 < len(K) else ''
            if len(w) < 3 or not w.isalpha() or self._sw(w) or self._seedish(w) or any(w in q for q in qs):
                return False
        return bool(qs)

    @staticmethod
    def _amp_name(k: str, c: Optional[str], x: dict) -> bool:
        """pre_en_0.9 (п. 15г): буква стоит в паре через &, а мы этот знак не набирали (f&p, m & s)."""
        if not any(c is None or c in m.groups() for m in _AMP.finditer(k)):
            return False
        return bool(x['queries']) and not any('&' in q for q, _cp in x['queries'])

    def _seedish(self, t: str) -> bool:
        return t in self.SEEDISH or plain(t) in self.SEEDISH

    def r1_v1(self, K: List[str]) -> Optional[Tuple[int, str]]:
        if not K:
            return None
        c = self._one(K[-1])
        return (len(K) - 1, c) if c and c.isalpha() else None

    def r2_v1(self, K: List[str]) -> Optional[Tuple[int, str]]:
        if len(K) < 2:
            return None
        c = self._one(K[0])
        if not c or not c.isalpha() or self._word_letter(c):
            return None
        return (0, c) if self._seedish(K[1]) else None

    def r3_v1(self, K: List[str]) -> Optional[Tuple[int, str]]:
        for i in range(1, len(K) - 1):
            c = self._one(K[i])
            if not c or not c.isalpha() or self._word_letter(c):
                continue
            nx, pv = K[i + 1], K[i - 1]
            if len(nx) < 2 or not self._seedish(nx):
                continue
            if re.fullmatch(r'\d+', pv) or pv in self.SW or (pv + c) in self.SEEDISH:
                return (i, c)
        return None

    def seed_tail_echo(self, k: str) -> bool:
        """R14: сид стоит в ключе целиком, а остальное (хвост) — только слова самого сида."""
        m = self._seed_rx.search(k)
        if not m:
            return False
        tail = (k[:m.start()] + ' ' + k[m.end():]).split()
        return bool(tail) and all(w in self._seed_set for w in tail)

    def seed_word_repeat(self, k: str) -> Optional[str]:
        """R15: слово сида стоит в ключе подряд больше раз, чем в самом сиде. → ключ без лишних повторов, иначе None.
        Сид, в котором слово само идёт дважды (bora bora hotels), повтором не считается."""
        t = k.split()
        out: List[str] = []
        hit = False
        i = 0
        while i < len(t):
            j = i
            while j + 1 < len(t) and t[j + 1] == t[i]:
                j += 1
            run, w = j - i + 1, t[i]
            keep = self._seed_run.get(w, 1)
            if run >= 2 and run > keep and w in self._seed_set and len(w) > 1 and re.search(r'[a-z]', w):
                hit = True
                out.extend([w] * keep)
            else:
                out.extend(t[i:j + 1])
            i = j + 1
        return ' '.join(out) if hit else None

    def own_last_letter(self, k: str, x: dict) -> bool:
        """Последнее слово ключа — одиночная буква, набранная нами (не меньше чем в 98% источников), не буква
        самого сида и не сочетание, которое Google пишет сам. Доказано ли эхо — здесь не проверяется."""
        K = self._ktoks(k)
        if len(K) < 3:
            return False
        i = len(K) - 1
        c = self._one(K[i])
        if not c or not c.isalpha():
            return False
        st = self._sym.get(k)
        if st is None:
            st = self._sym[k] = self._symbol_stats(K, x['queries'])
        if i not in st:
            return False
        _c, n, typed, _here, _pure = st[i]
        if n == 0 or typed / n < self.TYPED_MIN or self._seed_own(K, i, c):
            return False
        cs, _ds = self._slots(K, i)
        return not any((sl, c) in self.COLLOC for sl in cs)

    def echo_symbol_v1(self, key: str, x: dict) -> bool:
        """R11: статистика пар архива + хотя бы один одиночный символ ключа — след нашего перебора."""
        K = self._ktoks(key)
        return any(self._one(w) and self._is_echo(key, K, i, x) for i, w in enumerate(K))

    @staticmethod
    def _echo_of_query(key: str, queries: Sequence[Tuple[str, Optional[int]]]) -> bool:
        """R13: ключ — это наш же запрос. Во всех источниках ключ равен запросу; запрос с опечаткой в одну букву,
        которую Google поправил (uy → buy), тоже считается тем же запросом, но хотя бы один источник равен точно.
        Если Google хоть раз достроил ключ из более короткого запроса (p → price) — это уже его подсказка."""
        kt = key.split()
        exact = False
        for q, _cp in queries:
            qt = [w for w in q.lower().replace('*', ' ').split() if re.search(r'[a-z0-9]', w)]
            if qt == kt:
                exact = True
                continue
            if len(qt) != len(kt):
                return False
            for a_, b_ in zip(qt, kt):
                if a_ == b_:
                    continue
                if b_.startswith(a_):                       # Google достроил наше слово (us → usa) — это его подсказка
                    return False
                if not (len(a_) >= 2 and len(b_) >= 2 and lev(a_, b_) <= 1):
                    return False
        return exact

    def _typed(self, x: dict) -> Tuple[Set[str], Set[str], Set[str]]:
        """По всем источникам ключа: (слова, набранные хотя бы в одном; слова, набранные в каждом;
        слова сида, которые хотя бы в одном источнике стоят целыми — сами или своей формой)."""
        anyt: Set[str] = set()
        allt: Optional[Set[str]] = None
        intact: Set[str] = set()
        seen = set()
        for q, cp in x['queries']:
            if (q, cp) in seen:
                continue
            seen.add((q, cp))
            r = self._t_cache.get((q, cp))
            if r is None:
                raw = [t for t in self._qwords(q, cp)[0] if t != '*']
                parts = {_nk(t) for t in raw}
                whole = {_nk(t) for t in self._qwords(q, cp, split_marks=False)[0] if t != '*'}
                ok = {t for t in raw if _nk(t) == t}          # слово с невидимым символом или чужой буквой — не целое
                bare = ok | {re.sub(r"['’`]s?$", '', t) for t in ok} | {re.sub(r"['’`]", '', t) for t in ok}
                r = (parts | whole, frozenset(s for s in self.SEEDW if bare & self.FORMS[s]))
                self._t_cache[(q, cp)] = r
            toks, it = r
            anyt |= toks
            allt = set(toks) if allt is None else (allt & toks)
            intact |= it
        return anyt, (allt or set()), intact

    def all_content_present(self, key: str) -> bool:
        toks = set(key.split()) | {plain(t) for t in key.split()}
        return all(c in toks or (toks & self.FORMS.get(c, set())) for c in self.CONTENT)

    def foreign_v1(self, k: str) -> bool:
        infos = [token_lang(t)[0] for t in k.split() if t not in self.SEEDISH and t not in self.ALLF]
        if 'script' in infos:
            return True
        if self.all_content_present(k):
            return False                      # полный сид + слово латиницей: имя, название или место (buket yilmaz london solicitors)
        nf = sum(1 for i in infos if i in ('pure', 'foreign'))
        ne = sum(1 for i in infos if i == 'english')
        return 'pure' in infos or (nf >= 2 and nf > ne)

    def _english_phrase(self, k: str) -> bool:
        """pre_en_0.10 (п. 16а): фраза английская, а чужое слово в ней — марка или место. Своё слово — то, что в английском
        заметно чаще, чем в языке чужого слова (hoe и lang есть в английском словаре, но в нидерландском они чаще в сотни раз).
        Нужно не меньше трёх своих слов и больше двух своих на каждое чужое."""
        t = [w for w in k.split() if re.search(r'[a-z]', plain(w))]
        infos = {w: token_lang(w) for w in t}
        if any(i[0] == 'script' for i in infos.values()):
            return False
        F = [w for w in t if infos[w][0] in ('pure', 'foreign') and w not in self.SEEDISH and w not in self.ALLF]
        if not F:
            return False
        langs = {infos[w][1] for w in F}
        own = [w for w in t if w not in F and len(w) >= 2 and all(zf(w, 'en') >= zf(w, l) + self.OWN_LANG_GAP for l in langs)]
        return len(own) >= 3 and len(own) > 2 * len(F)

    def has_seed_v1(self, k: str) -> bool:
        if self.has_seed(k):
            return True
        return any(t in self.VARF or plain(t) in self.VARF for t in k.split())   # другое написание слова сида (tyre → tire, tires)

    # ── правила: полный проход ───────────────────────────────────────────────

    def apply_rules(self, R: Dict[str, dict]) -> Dict[str, dict]:
        """Проставляет action / rule / twin. Возвращает словарь записей (ключи R5 без двойника переименованы
        в латинскую форму, как в архиве)."""
        for x in R.values():
            x['action'] = ''
            x['rule'] = ''
            x['twin'] = ''
            x['note'] = ''
        st = collections.Counter()

        def work():
            return [(k, x) for k, x in R.items() if x['action'] == '']

        def mark(k, action, rule, twin=''):
            x = R[k]
            x['action'], x['rule'], x['twin'] = action, rule, twin
            st[rule] += 1

        v1 = self.mode != 'baseline'
        if v1:
            self._live_tok = collections.Counter(t for k, x in R.items() if mech_class(x['types'], x['subtypes']) == 'A' for t in set(k.split()))
            self._build_forms_v1(R.keys())
            self._collect_symbols(R)
            for rid, fn in (('R1', self.r1_v1), ('R2', self.r2_v1), ('R3', self.r3_v1)):
                for k, x in work():
                    K = self._ktoks(k)
                    hit = fn(K)
                    # if hit and (self._is_echo(k, K, hit[0], x) or self.echo_symbol_v1(k, x)):          (до pre_en_0.9)
                    if not hit:
                        continue
                    live = mech_class(x['types'], x['subtypes']) == 'A'
                    if not (self._is_echo(k, K, hit[0], x) or (not live and self.echo_symbol_v1(k, x))):
                        continue
                    # if live and ((rid == 'R1' and self._google_name(K, hit[0], x)) or self._amp_name(k, hit[1], x)):      (до pre_en_0.10)
                    if (live and rid == 'R1' and self._google_name(K, hit[0], x)) or (mech_class(x['types'], x['subtypes']) in ('A', 'E') and self._amp_name(k, hit[1], x)):      # п. 15г, 16в
                        st['буква — часть названия'] += 1
                        continue
                    if True:
                        mark(k, 'брак', rid)
        else:
            for rid, fn in (('R1', self.r1), ('R2', self.r2), ('R3', self.r3)):
                for k, _x in work():
                    if fn(k):
                        mark(k, 'брак', rid)
        for k, _x in work():
            if (self.foreign_v1(k) if v1 else self.foreign_strong(k)):
                if v1 and mech_class(_x['types'], _x['subtypes']) == 'A' and self._english_phrase(k):      # pre_en_0.10 (п. 16а)
                    st['чужое слово в английской фразе — имя'] += 1
                    continue
                mark(k, 'брак', 'R4')

        # R5 / R6: чужой алфавит, ударение, невидимый символ в слове сида
        renamed = {}
        for k, x in work():
            if not (_ZW.search(k) or re.search(r'[^\x00-\x7f]', k)):
                continue
            p = plain(k)
            if p == k:
                continue
            if not any(plain(t) != t and len(plain(t)) >= 3 and (plain(t) in self.SEEDISH or any(w in plain(t) for w in self.CONTENT))
                       for t in k.split()):
                continue
            if p in R and p != k:
                mark(k, 'дубль', 'R5', p)
            else:
                if not any(confirmed_by(p, q or '', cp, self.BT_RARE) for q, cp in x['queries']):
                    mark(k, 'брак', 'R6')
                else:
                    renamed[k] = p
                    st['R5 исправлено'] += 1
        for k, p in renamed.items():
            x = R.pop(k)
            x['original'] = k
            R[p] = x

        for k, _x in work():
            if self.r7(k):
                mark(k, 'брак', 'R7')
        for k, _x in work():
            if '*' not in k:
                continue
            p = ' '.join(k.replace('*', ' ').split())
            if p in R and p != k:
                mark(k, 'брак' if R[p]['action'] == 'брак' else 'дубль', 'R8', p)
            else:
                mark(k, 'брак', 'R9')
        for k, _x in work():
            if not (self.has_seed_v1(k) if v1 else self.has_seed(k)):
                mark(k, 'брак', 'R10')
        st['в работе после R10'] = sum(1 for x in R.values() if x['action'] == '')

        # R11 / R12: статистика пар считается по ключам в работе после R1–R10
        if v1:
            self._build_forms_v1(R.keys())
        else:
            self._build_forms(R.keys())
        self.PAIR.clear()
        for k, x in work():
            for p in set(self.pairs(self._ktoks(k) if v1 else k.split())):
                self.PAIR[p][1 if 'QUERY' in x['types'] else 0] += 1
        allk = set(R)
        typed: Dict[str, Tuple[Set[str], Set[str], Set[str]]] = {}
        for k, x in work():
            if v1:
                typed[k] = self._typed(x)
                # tw = self._breakage_q(k, typed[k][0], typed[k][2], typed[k][1])          (до pre_en_0.9)
                tw = self._breakage_q(k, typed[k][0], typed[k][2], typed[k][1], live=mech_class(x['types'], x['subtypes']) == 'A')
                is_echo = self.echo(k, self._ktoks(k)) and self.echo_symbol_v1(k, x)
                if is_echo and mech_class(x['types'], x['subtypes']) in ('A', 'E') and self._amp_name(k, None, x):      # pre_en_0.9 (п. 15г), 0.10 (п. 16в)
                    is_echo = False
                if is_echo and mech_class(x['types'], x['subtypes']) == 'A' and self._google_after(k, x):      # pre_en_0.10 (п. 16г)
                    is_echo = False
            else:
                tw = self.breakage(k, self.example_query(x))
                is_echo = self.echo(k)
            if is_echo:
                mark(k, 'брак', 'R11')
            elif tw is not None:
                if v1 and mech_class(x['types'], x['subtypes']) == 'A':                                         # pre_en_0.10 (п. 16б)
                    t2 = self._people_spelling(k)
                    if t2 is not None:
                        if t2 in allk and t2 != k:
                            mark(k, 'дубль', 'R12', t2)
                        else:
                            st['слитно или с апострофом — написание людей'] += 1
                        continue
                if tw in allk and tw != k:
                    mark(k, 'дубль', 'R12', tw)
                else:
                    mark(k, 'брак', 'R12')
        for k, x in work():
            if v1:
                tw = self._glued_digit_q(k, typed[k][0], typed[k][2])
            else:
                tw = self.glued_digit(k, self.example_query(x))
            if tw is not None:
                if tw in allk and tw != k:
                    mark(k, 'дубль', 'R12', tw)
                else:
                    mark(k, 'брак', 'R12')
                st['R12 v2'] += 1
        if v1:
            for k, x in work():                 # слово сида со знаком (iphone. repair near me) — дубль ключа без знака
                w = k.split()
                w2 = [re.sub(r'[^a-z0-9]', '', t) if (t not in self.ALLF and re.sub(r'[^a-z0-9]', '', t) in self.ALLF) else t for t in w]
                if w2 != w and ' '.join(w2) in allk:
                    mark(k, 'дубль', 'R12', ' '.join(w2))
        # R13: эхо нашего запроса
        for k, x in work():
            if v1:
                if x['queries'] and self._echo_of_query(k, x['queries']):
                    mark(k, 'брак', 'R13')
            elif self.n_parsers(x) == 1:
                q = ' '.join(re.sub(r'[*]', ' ', self.example_query(x).lower()).split())
                if k == q:
                    mark(k, 'брак', 'R13')
        if v1:
            # pre_en_0.3: эхо слов сида (см. п. 9 в PREFILTER_EN_CHANGES)
            seed_key = ' '.join(self.SW)
            for k, _x in work():
                if self.seed_tail_echo(k):                    # R14: хвост только из слов сида
                    if seed_key in allk and seed_key != k:
                        mark(k, 'дубль', 'R14', seed_key)
                    else:
                        mark(k, 'брак', 'R14')
            for k, _x in work():
                tw = self.seed_word_repeat(k)                 # R15: слово сида два раза подряд
                if tw is not None:
                    if tw in allk and tw != k:
                        mark(k, 'дубль', 'R15', tw)
                    else:
                        mark(k, 'брак', 'R15')
        if v1:
            # pre_en_0.2: наша буква в конце ключа, эхо не доказано (см. п. 8 в PREFILTER_EN_CHANGES)
            own = [(k, x) for k, x in work() if self.own_last_letter(k, x)]
            own_keys = {k for k, _x in own}
            inwork = {k for k, x in R.items() if x['action'] == ''}
            for k, x in own:
                twin = ' '.join(k.split()[:-1])
                if twin in inwork and twin not in own_keys and not self.all_content_present(k):
                    mark(k, 'дубль', 'R1', twin)             # Google заменил слово сида, букву оставил; ключ без буквы есть
                    st['R1 свёрнуто в ключ без буквы'] += 1
                else:
                    x['note'] = self.NOTE_OWN_LETTER
                    st['пометка: буква наша'] += 1
        st['в работе'] = sum(1 for x in R.values() if x['action'] == '')
        self.stats['rules'] = dict(st)
        return R

    # ── классы и стартовая оценка ────────────────────────────────────────────

    def classify(self, R: Dict[str, dict]):
        for x in R.values():
            x['mech'] = mech_class(x['types'], x['subtypes'])

    def p0_by_class(self, R: Dict[str, dict]) -> Dict[str, float]:
        """Доля живых по классам через повторный отлов: парсеры — независимые «ловушки».
        живых в классе ≈ (ключей класса, найденных 2+ парсерами) / q, q подгоняется по классу A."""
        W = [x for x in R.values() if x['action'] == '']
        n_traps = max((len(x['parsers']) for x in W), default=0)
        res = dict(self.P0_FALLBACK)
        info = {'traps': n_traps, 'method': 'fallback'}
        if n_traps >= 3:
            cnt = collections.Counter(len(x['parsers']) for x in W if x['mech'] == 'A')
            fit = fit_capture([cnt.get(j, 0) for j in range(1, n_traps + 1)], n=n_traps)
            if fit is not None and fit[2] > 1e-6:
                a, b, q = fit
                info.update({'method': 'capture', 'a': round(a, 4), 'b': round(b, 4), 'q': round(q, 4)})
                for m in ('A', 'A2', 'E', 'F', 'B', 'D', 'C'):
                    cl = [x for x in W if x['mech'] == m]
                    if not cl:
                        continue
                    multi = sum(1 for x in cl if len(x['parsers']) >= 2)
                    res[m] = max(0.0, min(1.0, (multi / q) / len(cl)))
        self.stats['p0'] = {'by_class': {k: round(v, 4) for k, v in res.items()}, **info}
        return res

    # ── формула f ────────────────────────────────────────────────────────────

    def solve(self, R: Dict[str, dict], p0: Dict[str, float], f_prev: Optional[Dict[str, float]] = None):
        """Один проход формулы f (harmonic4.build из архива). f_prev=None — без возвратов ключей класса C."""
        keys = list(R)
        nb: Dict[str, List[str]] = collections.defaultdict(list)
        head: Dict[str, str] = {}
        for k in keys:
            w = k.split()
            for n in range(len(w) - 1, 0, -1):
                h = ' '.join(w[:n])
                if h in R:
                    nb[k].append(h)
                    nb[h].append(k)
                    head[k] = h
                    break

        def incore(k, x):
            if not ('QUERY' in x['types'] or x['mech'] == 'A'):
                return False
            np_ = self.n_parsers(x)
            if np_ < self.CORE_MIN_PARSERS:
                return False
            if any(self.is_variant(t) for t in k.split()) and np_ < self.CORE_MIN_PARSERS_MORPH:
                return False
            return True

        corekeys = [k for k, x in R.items() if x['action'] == '' and incore(k, x)]
        wc = collections.Counter(t for k in corekeys for t in set(k.split()))
        wend = collections.Counter(k.split()[-1] for k in corekeys)
        dfc = collections.Counter(t for k in keys for t in set(k.split()))
        strong_by_last: Dict[str, List[str]] = collections.defaultdict(list)
        for k, x in R.items():
            if ('QUERY' in x['types'] or 'ENTITY' in x['types']) and (set(x['subtypes']) & GOOD_SUBTYPES):
                strong_by_last[k.split()[-1]].append(k)
        _pd: Dict[str, int] = {}

        def phrase_df(t):
            if t not in _pd:
                needle = ' ' + t + ' '
                _pd[t] = sum(1 for k2 in keys if needle in (' ' + k2 + ' '))
            return _pd[t]

        def has_sibling(k, h):
            tail = k[len(h):].strip()
            tw = tail.split()
            if not tail or len(tw) > 2:
                return False
            if len(tw) == 1 and dfc[tail] > self.MAX_DF:
                return False
            if len(tw) == 2 and phrase_df(tail) > self.MAX_DF:
                return False
            return any(k2 != k and k2.endswith(' ' + tail) and not k2.startswith(h + ' ') and k2[:-len(tail)].strip() in R
                       for k2 in strong_by_last.get(tw[-1], ()))

        def strong_anc(k):
            w = k.split()
            for n in range(len(w) - 1, 0, -1):
                a = ' '.join(w[:n])
                if a in R and f_prev.get(a, 0) >= self.HEAD_MIN:
                    return a
            return None

        fixed: Dict[str, float] = {}
        rescued = {'tail': [], 'sibling': [], 'chain': []}
        for k, x in R.items():
            m = x['mech']
            if x['action'] != '' or m == 'D':
                fixed[k] = 0.0
            elif m == 'C':
                h = head.get(k)
                tail = k[len(h):].split() if h else k.split()
                if f_prev is None:
                    fixed[k] = 0.0
                elif (h is not None and f_prev.get(h, 0) >= self.HEAD_MIN and tail
                        and all(wc[t] >= self.MIN_CORE for t in tail) and wend[tail[-1]] >= self.MIN_END):
                    rescued['tail'].append(k)
                elif h is not None and f_prev.get(h, 0) >= self.HEAD_MIN and has_sibling(k, h):
                    rescued['sibling'].append(k)
                else:
                    a = strong_anc(k)
                    if a is not None and has_sibling(k, a):
                        rescued['chain'].append(k)
                        if h in nb[k]:
                            nb[k].remove(h)
                        if k in nb.get(h, []):
                            nb[h].remove(k)
                        if a not in nb[k]:
                            nb[k].append(a)
                            nb[a].append(k)
                    else:
                        fixed[k] = 0.0
            elif incore(k, x):
                fixed[k] = 1.0
        pk = {k: p0.get(R[k]['mech'], 0.5) if 'p0' not in R[k] else R[k]['p0'] for k in keys}
        if self.mode != 'baseline':                      # v1: возвращённый ключ класса C стартует с 0,5
            for grp in rescued.values():
                for k in grp:
                    pk[k] = self.P0_RESCUED
        f = {k: fixed.get(k, pk[k]) for k in keys}
        free = [k for k in keys if k not in fixed]
        al = self.ALPHA
        for _ in range(self.ITERS):
            d = 0.0
            for k in free:
                s = al * pk[k]
                z = al
                for v in nb[k]:
                    s += f[v]
                    z += 1
                nv = s / z
                dd = abs(nv - f[k])
                if dd > d:
                    d = dd
                f[k] = nv
            if d < self.TOL:
                break
        return f, head, {'core': len(corekeys), 'rescued': {a: len(b) for a, b in rescued.items()}}

    @staticmethod
    def place_glued(x: dict) -> bool:
        """pre_en_0.4, R16: место в ключ дописал сам Google (подтип 402), настоящим запросом ключ не приходил."""
        return PLACE_GLUE_SUBTYPE in x['subtypes'] and 'QUERY' not in x['types']

    @staticmethod
    def tail_glued(x: dict) -> bool:
        """pre_en_0.5, R17: хвост ключа дописал сам Google (подтип 671), настоящим запросом ключ не приходил."""
        return TAIL_GLUE_SUBTYPE in x['subtypes'] and 'QUERY' not in x['types']

    # pre_en_0.6: осколок слова сида (R18)
    SHARD_WORD_MIN = 4         # слово сида короче четырёх букв пополам не ломается заметно (car, uk)
    SHARD_PAIR_SHARE = 0.5     # у какой доли ключей с парой «буква + слово» среди источников есть само разломанное слово

    def _shard_sources(self, c: str, w: str, queries: Sequence[Tuple[str, Optional[int]]]) -> Tuple[int, bool, bool]:
        """Что говорят наши запросы: (в скольких источниках буква набрана отдельно; был ли целый запрос без этой буквы;
        был ли запрос с разломанным словом «i buprofen»)."""
        has, whole, broken = 0, False, False
        forms = self.FORMS.get(w, {w})
        for q, cp in queries:
            key = (q, cp, c, w)
            r = self._shard_cache.get(key)
            if r is None:
                t = [y for y in re.findall(r"[a-z0-9'’]+", _nk(q.lower()))]
                here = c in t
                r = (here, (not here) and all(s in t for s in self.SW),
                     here and any(t[i] == c and (c + t[i + 1]) in forms for i in range(len(t) - 1)))
                self._shard_cache[key] = r
            has += r[0]
            whole = whole or r[1]
            broken = broken or r[2]
        return has, whole, broken

    def seed_word_shards(self, R: Dict[str, dict]) -> List[str]:
        """pre_en_0.6, R18: ключи, где от слова сида осталась оторванная нашей пробой буква (п. 12 в PREFILTER_EN_CHANGES)."""
        self._shard_cache: Dict[tuple, tuple] = {}
        pairs: Dict[tuple, List[tuple]] = collections.defaultdict(list)
        out: List[str] = []
        long_words = {}
        for w in self.SW:
            if len(w) >= self.SHARD_WORD_MIN and w.isalpha():
                for v in self.FORMS.get(w, {w}):
                    long_words.setdefault(v, w)
        for k, x in R.items():
            if x['action'] != '' or not x['queries']:
                continue
            K = self._ktoks(k)
            for i, t in enumerate(K):
                if len(t) != 1 or not t.isalpha() or t in self._seed_set:
                    continue
                nx, pv = (K[i + 1] if i + 1 < len(K) else ''), (K[i - 1] if i else '')
                if nx in long_words and nx.startswith(t):
                    pairs[(t, long_words[nx])].append((k, x))
                    break
                hit = None
                for j, w in enumerate(self.SW):
                    if len(w) < 2 or not w.startswith(t) or any(f in K for f in self.FORMS.get(w, {w})):
                        continue
                    if (j + 1 < len(self.SW) and nx and nx in self.FORMS.get(self.SW[j + 1], {self.SW[j + 1]})) or \
                            (j and pv and pv in self.FORMS.get(self.SW[j - 1], {self.SW[j - 1]})):
                        hit = w
                        break
                if hit:
                    has, whole, _b = self._shard_sources(t, hit, x['queries'])
                    if not whole and has / len(x['queries']) >= self.TYPED_MIN:
                        out.append(k)
                    break
        for (c, w), ks in pairs.items():
            info = [(k,) + self._shard_sources(c, w, x['queries']) + (len(x['queries']),) for k, x in ks]
            if any(whole for _k, _h, whole, _b, _n in info):
                continue                                        # Google пишет эту пару сам («can i import a car from uk»)
            if sum(1 for y in info if y[3]) < self.SHARD_PAIR_SHARE * len(info):
                continue                                        # разломанного слова в наших запросах не было
            out.extend(k for k, has, _w, _b, n in info if has / n >= self.TYPED_MIN)
        return out

    def band(self, v: float) -> str:
        return 'живой' if v >= self.LIVE_T else ('синтетика' if v < self.SYN_T else 'спорный')

    @staticmethod
    def no_synth_sign(x: dict) -> bool:
        """pre_en_0.7 (п. 13): Google не оставил на ключе ни одного признака достройки — это чей-то запрос."""
        return x['mech'] == 'A' or (x['mech'] in ('A2', 'E', 'F') and 'TAIL' not in x['types'] and not (set(x['subtypes']) & SYNTH_SUBTYPES))

    # ── всё вместе ───────────────────────────────────────────────────────────

    def run(self, records: Dict[str, dict]) -> Dict[str, dict]:
        R = self.apply_rules(records)
        self.classify(R)
        p0 = self.p0_by_class(R)
        f_prev, _h, _i = self.solve(R, p0, None)
        f, head, info = self.solve(R, p0, f_prev)
        bands = collections.Counter()
        mech = collections.Counter()
        n_floor = 0                                              # pre_en_0.7
        for k, x in R.items():
            v = round(f[k], 4)
            x['f'] = v
            x['head'] = head.get(k, '')
            if x['action'] == '':
                x['band'] = self.band(v)
                if self.mode != 'baseline' and x['band'] == 'синтетика' and self.no_synth_sign(x):      # pre_en_0.7 (п. 13)
                    x['band'] = 'спорный'
                    n_floor += 1
                if x.get('note') and x['band'] == 'живой':      # pre_en_0.2: ключ с пометкой «живым» не называется
                    x['band'] = 'спорный'
                bands[x['band']] += 1
                mech[x['mech']] += 1
            else:
                x['band'] = ''
        if self.mode != 'baseline':                              # pre_en_0.4: R16 — место подставил Google (п. 10)
            # n_glue = 0                                         (до pre_en_0.5: только место)
            n_glue = {'R16': 0, 'R17': 0}
            for k, x in R.items():
                if x['action'] != '':
                    continue
                # if x['action'] == '' and self.place_glued(x):  (до pre_en_0.5)
                act = (PLACE_GLUE_ACTION, 'R16') if self.place_glued(x) else ((TAIL_GLUE_ACTION, 'R17') if self.tail_glued(x) else None)
                if act:
                    bands[x['band']] -= 1
                    mech[x['mech']] -= 1
                    x['action'], x['rule'], x['glue_band'], x['band'] = act[0], act[1], x['band'], ''
                    n_glue[act[1]] += 1
            self.stats.setdefault('rules', {})['R16 место подставил Google'] = n_glue['R16']
            self.stats['rules']['R17 хвост подставил Google'] = n_glue['R17']
            shards = self.seed_word_shards(R)                    # pre_en_0.6: R18 — осколок слова сида (п. 12)
            shards = [k for k in shards if not (R[k]['mech'] in ('A', 'E') and self._amp_name(k, None, R[k]))]      # pre_en_0.9 (п. 15г): c&h heat pump; 0.10 (п. 16в)
            for k in shards:
                x = R[k]
                bands[x['band']] -= 1
                mech[x['mech']] -= 1
                x['action'], x['rule'], x['band'] = 'брак', 'R18', ''
            self.stats['rules']['R18 осколок слова сида'] = len(shards)
            self.stats['rules']['не синтетика: признаков достройки нет'] = n_floor
        self.stats.update({'build': PREFILTER_EN_BUILD, 'mode': self.mode, 'seed': self.seed, 'keys': len(R),
                           'bands': dict(bands), 'mech_in_work': dict(mech), 'f': info})
        return R
