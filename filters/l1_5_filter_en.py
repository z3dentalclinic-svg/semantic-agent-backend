"""
l1_5_filter_en.py — английский L1.5: разбирает ключи, в которых L0 не нашёл сид целиком (GREY «сид не найден»).

Принцип тот же, что у русского L1.5 (filters/l1_5_filter_v2.py):
    • по умолчанию такой ключ — мусор;
    • он остаётся в GREY, если в нём сохранились якоря сида: предмет и действие;
    • VALID фильтр не выдаёт — это работа следующих фильтров.

Версия l15_en_0.5 (20.12.2026). Правила версии 0.1 выверены на разметке Andrew: 88 нерешённых ключей из 260
(из 50 мусорных уходит 39, из 38 нормальных теряется 1) и 100 срезанных ключей (ошибок нет, один спорный).
В 0.2 добавлено два правила (Andrew 20.12.2026: «мусор проходит — это плохо»; «по юристу Лондон согласен»):
    • якорь без информации — если к слову сида «близко» больше 10% слов сбора (tyre: 36%), близость к нему
      не считается (см. NOISE_SHARE);
    • другое место — места из сида в ключе нет, а названо другое место: «solicitor kilkenny», «solicitors
      leeds» при сиде «solicitors london» (см. L15FilterEN._other_place). Нужны сведения гео-базы о местах.

В 0.3 добавлено одно правило (Andrew 20.12.2026: «надо работать, чтобы ключи по смыслу проходили»):
    • остальной сид на месте — в ключе нет только слова действия, а все остальные обязательные слова сида есть
      (и их не меньше двух): «bringing a car from uk to ireland» при сиде «import car from uk». Такой ключ не
      режется, а остаётся в GREY (см. REST_MIN_WORDS).

В 0.4 добавлены два правила (Andrew 20.12.2026: «это мусор — сразу слать туда, чтобы не перегружать остальные фильтры»):
    • нет уточнителя сида — весь сид на месте, кроме уточнителя (price), и он не назван синонимом: «rtx 3060 12gb»
      при сиде «rtx 3060 price» → мусор;
    • другое слово после предмета — остальной сид на месте, действия нет, а сразу после предмета стоит другое
      существительное: «car finance no deposit» при сиде «car hire no deposit» → мусор (см. HEAD_STEM_MIN).
      В 0.5 это правило ВЫКЛЮЧЕНО (OTHER_HEAD_TRASH): оно же резало «mobile tyre repair near me» — ценные ключи.

В 0.6 добавлено одно правило (Andrew 22.12.2026: «мы будем заведомо слать в L3 мусор и одни и те же ключи проверять
дважды — это нехорошо»; «no credit card при сиде car hire no deposit — валид, 100 процентов тот же интент»):
    • уточнение сида из справки — справка о сиде (её пишет сильная модель ещё во время парсинга) называет слова сида,
      которые сужают запрос: «no deposit», «mobile», «women's». Если в ключе такого уточнения нет, фильтр сравнивает
      уточнение с кусками ключа в 1–3 слова по модели векторов:
          близкого условия нет («7 seater car hire kildare»)        → до 0.6: мусор сразу, без платных моделей;
                                                                      с 0.7: пометка «условия нет» (far), а режет такой ключ
                                                                      L2 — если слова его хвоста не частые рядом с полным
                                                                      сидом (см. COND_DEFER_FAR);
          условие почти то же («car hire no credit card»)           → GREY с пометкой «то же условие» — следующие
                                                                      фильтры не штрафуют ключ за отсутствие слова;
          середина («car hire with debit card», «cheap car hire»)   → GREY, как раньше.
      Уточнения из меток парсера (price, cost) правило не трогает — по ним работает правило версии 0.4.
      С 0.9 пометку «то же условие» одной близости мало (men's близко к women's): её подтверждают данные парсинга —
      см. COND_CONFIRM и L15FilterEN.condition_evidence.
      См. T_COND_TRASH, T_COND_SAME и L15FilterEN._condition.

Якоря сида
    предмет   — главное существительное: iphone (iphone repair), car (car hire no deposit), boiler.
                Составной предмет: heat pump, solar panels — определяющее слово (heat, solar) обязательно;
                running shoes — достаточно shoes, потому что running shoe по словарю — разновидность shoe.
    действие  — слово-действие: repair, hire, fitting, download (последнее слово сида) или глагол перед
                предметом: import car, replace a boiler. В сиде-вопросе (can you take …, is it worth …)
                действие необязательно.
    модель    — как в L0 (s21, 2850, 3060). У сида с моделью достаточно модели и одного из двух:
                предмета или действия.
    место     — место из сида. Мусор — когда в ключе названо другое место: место другой страны от 50 тыс.
                жителей (правило 0.1) или любое другое место, если оно стоит в ключе как место (правило 0.2).
                Район города из сида, место рядом с ним, его страна и регион другим местом не считаются.

Как слово ключа доказывает якорь
    1) само слово сида или его форма (берётся из L0);
    2) опечатка в слове сида: одна правка, для длинных слов — две (drivet, d0wnload);
    3) синоним действия по словарю WordNet (fix — repair, rental — hire);
    4) близость по модели векторов MiniLM — той, что уже стоит в сервисе (filters/shared_model.py):
       предмет от 0,60 (apple — iphone, law firms — solicitors), действие от 0,55 (replacement — repair).
       Модель русского L1.5 (e5) для английских слов не годится: замер 20.12.2026 показал, что fix и support
       для неё одинаково близки к repair.

Что уходит в TRASH: нет модели сида; нет предмета сида; нет действия сида; место в другой стране; названо другое место.
Списков слов ниши, брендов и магазинов в фильтре нет. Сведения о словах — из словаря WordNet 3.0
(filters/en_wordnet_l15.json.gz, собирается скриптом ops/build_en_wordnet_index.py).

Вход и выход — как у русского apply_l1_5_filter_v2:
    result["keywords_grey"]  → остаются ключи, прошедшие проверку (и ключи, которые L1.5 не разбирает)
    result["_l1_5_trace"]   += запись на каждый срезанный ключ: keyword, label, decided_by, reason, signals
    result["_l1_5_diag"]    += запись на каждый разобранный ключ (для проверки)
Если модель векторов недоступна, фильтр ничего не режет (без неё близкие слова не узнать).
"""
import collections
import functools
import gzip
import json
import logging
import os
import re
import sys
import time
import math
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple

try:
    from .l0_filter_en import FUNCTION_WORDS, L0FilterEN, _strip_pos, zf
except ImportError:                                        # запуск файлом, без пакета
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from l0_filter_en import FUNCTION_WORDS, L0FilterEN, _strip_pos, zf   # type: ignore

logger = logging.getLogger(__name__)

# L15_EN_BUILD = "l15_en_0.1"   # первая версия (20.12.2026): место — только другая страна от 50 тыс. жителей; шумный якорь не проверялся
# L15_EN_BUILD = "l15_en_0.2"   # 20.12.2026: ключ без слова действия шёл в мусор, даже когда весь остальной сид на месте («bringing a car from uk to ireland»)
# L15_EN_BUILD = "l15_en_0.3"   # 20.12.2026: ключ без уточнителя сида («rtx 3060 12gb») и ключ с другой услугой после предмета («car finance no deposit») оставались в GREY
# L15_EN_BUILD = "l15_en_0.4"   # 20.12.2026: правило «другое слово после предмета» резало и «mobile tyre repair near me» — Andrew: «очень ценные ключи, их нельзя в мусор никак»
# L15_EN_BUILD = "l15_en_0.5"   # 20.12.2026: правило «другое слово после предмета» выключено (ценные ключи по шинам)
# L15_EN_BUILD = "l15_en_0.6"   # 22.12.2026: уточнение сида из справки — ключ без него и без близкого условия шёл в мусор сразу: срезан «emergency tyre fitting near me»
# L15_EN_BUILD = "l15_en_0.7"   # 22.12.2026: ключ без уточнения и без близкого условия L1.5 только помечал (far); резал его L2, если хвост не частый
# L15_EN_BUILD = "l15_en_0.8"   # 22.12.2026, вечер: пометка far выключена (COND_DEFER_FAR = False) — решения как в 0.6; код 0.7 оставлен под переключателем
L15_EN_BUILD = "l15_en_0.9"     # 22.12.2026, ночь: пометку «то же условие» (same) подтверждают данные парсинга — что сам Google ставит на место уточнения

T_OBJECT = 0.60          # близость слова ключа к предмету сида
T_ACTION = 0.55          # близость слова ключа к действию сида
MIN_WORD_LEN = 3         # слова короче в сравнение близости не идут
GEO_MIN_POP = 50000      # место другой страны считаем только с таким населением (мелкие названия совпадают с фамилиями)

# ── l15_en_0.2 (Andrew 20.12.2026: «мусор проходит — это плохо, нужно решить»; «по юристу Лондон согласен») ──
# Якорь «без информации». У части слов вектор модели пустой: к «tyre» оказались «близки» 36% всех слов сбора
# (naas 0.92, male 0.88, bra 0.74), к «fitting» — 14%; у обычных якорей таких слов 0–8% (iphone 1%, repair 3%).
# Если к якорю «близко» больше NOISE_SHARE слов сбора, близость к нему ничего не значит и не учитывается:
# предмет тогда доказывается только самим словом (или близостью к сочетанию «определение + предмет»),
# действие — только словом или синонимом по словарю.
NOISE_SHARE = 0.10
NOISE_MIN_WORDS = 50       # на меньшем числе слов сбора долю не считаем
# Правило «другое место» (место из сида в ключе не названо, а названо другое): см. L15FilterEN._other_place.
LOCATIVE = frozenset({'in', 'near', 'around'})             # предлоги места — грамматика, не слова ниши
PLACE_R_MIN, PLACE_R_MAX = 15.0, 40.0                      # км: что считать «в том же месте» (Лондон — 35 км, город на 100 тыс. — 15)
PLACE_POP_NEAR = 1000      # место, которое идёт в счёт: от стольких жителей
PLACE_POP_FAR = GEO_MIN_POP   # без предлога места и не редкое слово: только от 50 тыс. жителей (фамилии: kennedy, moore)
PLACE_CC_SHARE = 0.20      # «страна сбора»: на неё приходится от 20% названий, стоящих в сборе после предлога места (при 5% в сбор про Лондон попадали США: fairview, smithfield — районы Дублина с тёзками в США)
# ── l15_en_0.3 (Andrew 20.12.2026: «надо работать, чтобы ключи по смыслу проходили, а не только по прямому совпадению») ──
# Остальной сид на месте. В ключе нет слова действия (и нет его синонима или близкого слова), но все остальные
# обязательные слова сида есть — и их не меньше двух: «bringing a car from uk to ireland», «buy car from uk»,
# «duty on cars from uk» при сиде «import car from uk»; «mobile tyres galway», «mobile tyre repair near me» при
# сиде «mobile tyre fitting near me». Такой ключ отличается от сида одним словом: действие названо иначе или
# опущено. Узнать по одному слову, то же это действие или другое (bring — import, но finance — не hire), модель
# векторов не умеет (замер 20.12.2026: bring — import 0,53, rental — hire 0,27, finance — hire 0,27), поэтому ключ
# не режется, а остаётся в GREY — решают следующие фильтры. Место сида должно стоять с тем же предлогом
# направления, что в сиде («from uk»): «how to register a car in uk» под правило не попадает.
# Сид из двух слов (iphone repair) под правило не попадает: одного предмета мало — как раньше, нужно действие.
REST_MIN_WORDS = 2
# ── l15_en_0.4 (Andrew 20.12.2026, 18:49: «это мусор, если есть возможность — сразу слать туда, чтобы не перегружать
#    остальные фильтры»; «car finance no deposit — мусор, если можно сразу отбрасывать — нужно делать») ──
# 1) Нет уточнителя сида. Все слова сида на месте, кроме уточнителя (price у «rtx 3060 price»), и он не назван ни
#    синонимом по словарю (cost), ни вопросом «how much» (его засчитывает L0): «rtx 3060 12gb», «is rtx 3060 worth it»,
#    «rtx 3060 ram size». Ключ о другом — в мусор (-no_qualifier). В 0.3 такие ключи оставались в GREY.
# 2) Другое слово после предмета. Остальной сид на месте, слова действия нет, а сразу после предмета сида стоит другое
#    существительное: «car finance no deposit», «car insurance no deposit» (сид «car hire no deposit»), «what car
#    brands are from uk» (сид «import car from uk»), «mobile tyre repair near me» (сид «mobile tyre fitting near me»;
#    Andrew в проверке 100 ключей: мусор). Предмет сида стал определением к другому слову — услуга или предмет другие.
#    Такой ключ — в мусор (-other_head). Ключи, где после предмета стоит место, предлог или ничего («mobile tyres
#    galway», «bringing a car from uk to ireland», «cars no deposit»), остаются в GREY, как в 0.3.
#    Не считаются «другим словом»: слово сида, служебное слово, место, число, уточнитель из меток парсера (prices,
#    reviews) и слово того же корня, что действие сида (fitters, fitted при fitting) — см. HEAD_STEM_MIN.
HEAD_STEM_MIN = 4
# ── l15_en_0.5 (Andrew 20.12.2026, 21:02: «в шинах надо чинить, это очень ценные ключи, их нельзя в мусор никак») ──
# Правило 2 версии 0.4 («другое слово после предмета» → мусор) выключено. Оно резало «car finance no deposit»
# (мусор), но тем же ходом — «mobile tyre repair / service / replacement near me» (366 ключей), а это ценные ключи.
# Разделить их дёшево не получилось (замер 20.12.2026): близость слова к действию сида — deals–hire 0,46 (мусор),
# installation–fitting 0,34 (ценный); частота слова рядом с полным сидом — finance 4 (мусор), replacement 2 (ценный).
# Поэтому такие ключи снова остаются в GREY (как в 0.3) — и ценные, и «car finance»; разделит их фильтр с LLM.
# Правило 1 версии 0.4 (нет уточнителя сида → мусор) действует. Откат к 0.4: OTHER_HEAD_TRASH = True.
OTHER_HEAD_TRASH = False
TYPO_ZIPF_MAX = 3.0      # обычное слово (phone) опечаткой в слове сида (iphone) не считаем
# ── l15_en_0.6 (Andrew 22.12.2026) ──
# Уточнение сида из справки. Справка о сиде (filters/l2_5_filter_en.make_seed_card) называет слова сида, которые сужают
# запрос: условие, способ, признак («no deposit», «mobile», «women's»). До 0.6 ключи без такого слова L1.5 не трогал
# (предмет и действие на месте), L2 поднимал их в VALID по частоте слов, и разбирали их уже платные фильтры: на трёх
# сидах — 2 307 ключей. Теперь уточнение сравнивается с кусками ключа по модели векторов (замер 22.12.2026, MiniLM):
#   «no deposit» — no credit card 0,71, without a credit 0,65; cheap 0,49; debit card 0,43; rental 0,42; места до 0,36;
#   «women's»    — ladies 0,79, female 0,72, woman 0,67, men's 0,67 (противоположное тоже близко!), girls 0,61;
#   «mobile»     — у 124 ключей без него ничего выше 0,42 (van).
# Модель видит, есть ли в ключе условие того же рода, но не отличает то же условие от противоположного (women's —
# men's), поэтому валидом она ключ не делает — только снимает штраф за отсутствие слова; решает судья L2.5.
# Границы подобраны прогоном цепочки на трёх сидах 22.12.2026 (3 894 ключа без уточнения; из них 2 122 были живы):
#   ниже 0,43   — места, размеры, фирмы, слова самого сида другими словами (rental 0,42): условия нет;
#   0,43 – 0,60 — смесь: debit card 0,43–0,47, no excess 0,45, don't require a credit card 0,48, cheap 0,49,
#                 car loan 0,54, men's при «women's» 0,56–0,58 — отличить может только модель с пониманием смысла;
#   от 0,60     — no credit card / without credit card (76 ключей), ladies, female, woman, girls; сюда же попадает
#                 men's при уточнении «women's» (0,67) — поэтому пометка не делает ключ валидом, а только снимает штраф.
# T_COND_TRASH = 0.45    # пробная граница первого прогона: резала половину ключей про debit card (0,434–0,438)
T_COND_TRASH = 0.43      # лучшая близость куска ключа к уточнению ниже — условия нет, ключ в мусор
T_COND_SAME = 0.60       # не ниже — условие то же: ключ не штрафуется за отсутствие слова-уточнения
COND_NGRAM = 3           # куски ключа: от одного до трёх слов подряд
# ── l15_en_0.7 (Andrew 22.12.2026) ──
# Правило 0.6 срезало «emergency tyre fitting near me» при сиде «mobile tyre fitting near me»: близость «emergency» к
# «mobile» 0,17, условия «с выездом» модель векторов в нём не видит. Andrew: «а этот ключ разве не релевантен нашему
# сиду?». Проба справки показала, что и сильная модель такие условия не называет (ни «emergency» при «mobile», ни
# «no credit card» при «no deposit»). Andrew: «пункт 2 предпочтительней, я боюсь, что модель не угадает» — пункт 2:
# не резать ключи с частым хвостом, те, что L2 поднимает, потому что их слова часто стоят рядом с полным сидом.
# Что часто рядом с полным сидом, знает L2 (он считает частоту слов по принятым ключам), поэтому L1.5 такой ключ больше
# не режет, а ставит пометку diag["condition_zone"] = 'far'; L2 (l2_en_0.5) поднимает его, если слова хвоста частые,
# иначе отправляет в мусор с той же причиной «нет уточнения сида и близкого условия».
# Откат к 0.6: COND_DEFER_FAR = False (тогда и L2 пометки не увидит).
# COND_DEFER_FAR = True          # l15_en_0.7
# ── l15_en_0.8 (22.12.2026, вечер) ── проверка до конца: из 1 692 ключей без условия L2 пропускал дальше 102 (5 про
# срочность, остальные — «7 seater car hire», «cheapest car hire», «tyre fitting cost»); L3 на пробной инструкции удалил
# все 102, включая «emergency tyre fitting near me» — и с правилом «без уточнения сида или его синонима», и с правилом
# «…или другого условия, при котором человеку нужно то же, что в сиде» (Gemini 4 Hydrogen и GPT-6.1 Terra, 0 из 105 оба
# раза). Выигрыша нет, платные фильтры проверяют лишнее. По плану, одобренному Andrew («окей, давай пробовать»):
# «если не получилось — пункт 2 откатываю». Включить снова: COND_DEFER_FAR = True.
COND_DEFER_FAR = False
# ── l15_en_0.9 (Andrew 22.12.2026: «твою идею и эту можно совместить, доработать»; на связку — «да, давай») ──
# Пометка «то же условие» (same) до 0.9 ставилась по одной близости векторов, а модель векторов не отличает то же
# условие от противоположного: «men's» к «women's» 0,67. Теперь условие считается заменой уточнения, только если
# сходятся три сигнала — все три бесплатные, без моделей и без новых запросов к Google:
#   1. близость векторов не ниже T_COND_SAME (как раньше);
#   2. сам Google ставит это условие на место уточнения (идея другого чата): среди наших запросов с ЦЕЛЫМ сидом,
#      на которые он вернул ключ без уточнения, доля запросов, вернувших ключ с этим условием, не ниже
#      COND_GOOGLE_MIN. Запрос, где мы сами подсказали условие первой буквой, не считается. Замер 22.12.2026:
#      no credit card вместо no deposit — 54 %, ladies вместо women's — 41 %, female — 16 %, men's — 2 %;
#      emergency вместо mobile — 0 запросов из 57 072 (все такие ключи пришли на запросы со сломанным «mobile»);
#   3. условие стоит ВМЕСТО уточнения, а не РЯДОМ с ним: слово, которое часто встречается в ключах с целым сидом
#      (7 seater, airport, город), — добавка к сиду, а не замена уточнения.
# Одного счёта Google мало: «walking» вместо «running» он ставит в 47 % случаев, а это другая обувь (близость 0,50).
# Ключ, у которого близость высокая, а подтверждения нет, получает пометку near (спорный, как середина).
# Для подтверждения нужен журнал запросов парсера (query_log в apply_l1_5_filter_en); без него всё как в 0.8.
# Откат к 0.8: COND_CONFIRM = False.
COND_CONFIRM = True
COND_GOOGLE_MIN = 0.03           # доля среди запросов с целым сидом, вернувших ключ без уточнения
COND_GOOGLE_MIN_QUERIES = 20     # и не меньше стольких разных запросов
COND_ADD_RATIO = 1.0             # доля среди ключей с целым сидом / доля среди ключей без уточнения: не ниже — «добавка»
COND_ADD_MIN = 3                 # и не меньше стольких ключей с целым сидом
_COND_ARTICLES = frozenset(('a', 'an', 'the'))
_COND_NEG = frozenset(('no', 'not', 'without', 'non', 'never', 'none'))


def cond_norm(tokens: Iterable[str]) -> Tuple[str, ...]:
    """Фраза-условие для сравнения: без артиклей, отрицания сведены к «no», остальные слова — основы.
    «without a credit card» и «no credit cards» → ('no', 'credit', 'card')."""
    return tuple('no' if t in _COND_NEG else _cond_stem(t) for t in tokens if t not in _COND_ARTICLES)


def _cond_segments(key_tokens: List[str], drop_stems: Iterable[str]) -> List[List[str]]:
    """Слова ключа без слов сида, кусками между ними: каждое слово сида снимается один раз (второе «no» ключа
    «car hire no deposit no credit card» остаётся), артикли выбрасываются."""
    left = collections.Counter(drop_stems)
    segs: List[List[str]] = []
    cur: List[str] = []
    for t in key_tokens:
        st = _cond_stem(t)
        if left.get(st, 0) > 0:
            left[st] -= 1
            if cur:
                segs.append(cur)
                cur = []
        elif t not in _COND_ARTICLES:
            cur.append(t)
    if cur:
        segs.append(cur)
    return segs


def _cond_find(segs: List[List[str]], phrase: Tuple[str, ...]) -> Optional[List[str]]:
    """Слова ключа (как написаны), которыми в нём названа фраза-условие; None — фразы нет."""
    n = len(phrase)
    for seg in segs:
        nn = cond_norm(seg)
        for i in range(len(nn) - n + 1):
            if nn[i:i + n] == phrase:
                return seg[i:i + n]
    return None
COND_WORD_MIN = 4        # в уточнении из нескольких слов наличие проверяется по словам от 4 букв (как в L2.5: «no deposit» → deposit)

QUESTION_START = frozenset("what how why when where which who can could is are do does did should will would was were "
                           "has have may must".split())   # закрытый класс: вопросительные слова и вспомогательные глаголы

_RX_WORD = re.compile(r"[a-z]+(?:['’\-][a-z]+)*")


def words_of(text: str) -> List[str]:
    """Слова текста: только буквы (с апострофом и дефисом внутри), от двух букв."""
    return [t for t in _RX_WORD.findall(text.lower()) if len(t) >= 2]


def bigrams_of(text: str) -> List[str]:
    """Пары соседних слов («law firms», «screen replacement»)."""
    t = text.lower().split()
    ok = [bool(_RX_WORD.fullmatch(x)) and len(x) >= 2 for x in t]
    return [f"{t[i]} {t[i + 1]}" for i in range(len(t) - 1) if ok[i] and ok[i + 1]]


# ── словарь WordNet (готовый файл рядом с модулем) ───────────────────────────────────────────────────
_WN: Optional[dict] = None
_BIT = {'n': 1, 'v': 2, 'a': 4}


def _wn() -> dict:
    global _WN
    if _WN is None:
        path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'en_wordnet_l15.json.gz')
        with gzip.open(path, 'rt', encoding='utf-8') as f:
            _WN = json.load(f)
    return _WN


@functools.lru_cache(maxsize=50000)
def _lemmas(word: str, p: str) -> Tuple[str, ...]:
    """Начальные формы слова для части речи p (n, v, a) — тем же способом, что WordNet (morphy)."""
    d = _wn()
    pos, bit, subs = d['pos'], _BIT[p], d['subs'][p]

    def known(forms):
        out = []
        for x in forms:
            if (pos.get(x, 0) & bit) and x not in out:
                out.append(x)
        return out

    exc = d['exc'][p].get(word)
    if exc is not None:
        return tuple(known([word] + exc))
    forms = [word[:-len(o)] + n for o, n in subs if word.endswith(o)]
    res = known([word] + forms)
    while not res and forms:
        forms = [f[:-len(o)] + n for f in forms for o, n in subs if f.endswith(o)]
        res = known(forms)
    return tuple(res)


def _is_verb(w: str) -> bool:
    return bool(_lemmas(w, 'v'))


def _is_adj(w: str) -> bool:
    return bool(_lemmas(w, 'a'))


def _is_noun(w: str) -> bool:
    return bool(_lemmas(w, 'n'))


def _is_act_noun(w: str) -> bool:
    pos = _wn()['pos']
    return any(pos.get(m, 0) & 8 for m in _lemmas(w, 'n'))


def _compound(a: str, b: str) -> Tuple[bool, bool]:
    """Составное название из словаря (heat pump) → (есть в словаре, это разновидность второго слова)."""
    comp = _wn()['comp']
    for m in (b,) + _lemmas(b, 'n'):
        v = comp.get(f"{a} {m}")
        if v is not None:
            return True, bool(v)
    return False, False


@functools.lru_cache(maxsize=50000)
def _syn(word: str) -> frozenset:
    """Синонимы и однокоренные слова по первым значениям слова (как глагола и как существительного)."""
    syn = _wn()['syn']
    out: Set[str] = set()
    for p in ('v', 'n'):
        for m in _lemmas(word, p):
            out.add(m)
            out.update(syn[p].get(m, ()))
    out.discard(word)
    return frozenset(out)


def _first(word: str, p: str) -> str:
    m = _lemmas(word, p)
    return m[0] if m else word


def is_synonym(tok: str, anchor: str) -> bool:
    """Слово ключа — синоним слова сида по словарю, в любую сторону: fix — repair, rental → rent → hire."""
    base = {tok, _first(tok, 'n'), _first(tok, 'v')}
    av, an = _first(anchor, 'v'), _first(anchor, 'n')
    if base & (_syn(anchor) | _syn(av) | _syn(an)):
        return True
    return any(anchor in _syn(b) or av in _syn(b) for b in base)


# ── опечатка в слове сида ────────────────────────────────────────────────────────────────────────────
def _dl(a: str, b: str, cap: int = 2) -> int:
    """Расстояние Дамерау — Левенштейна (перестановка соседних букв — одна правка)."""
    if abs(len(a) - len(b)) > cap:
        return cap + 1
    d = [[0] * (len(b) + 1) for _ in range(len(a) + 1)]
    for i in range(len(a) + 1):
        d[i][0] = i
    for j in range(len(b) + 1):
        d[0][j] = j
    for i in range(1, len(a) + 1):
        for j in range(1, len(b) + 1):
            c = 0 if a[i - 1] == b[j - 1] else 1
            d[i][j] = min(d[i - 1][j] + 1, d[i][j - 1] + 1, d[i - 1][j - 1] + c)
            if i > 1 and j > 1 and a[i - 1] == b[j - 2] and a[i - 2] == b[j - 1]:
                d[i][j] = min(d[i][j], d[i - 2][j - 2] + 1)
    return d[len(a)][len(b)]


def is_typo(tok: str, word: str) -> bool:
    """Опечатка в слове сида: одна правка для слов от 5 букв, две — от 9 (drivet, d0wnload, odwnload).
    Обычное английское слово опечаткой не считаем: phone — не опечатка в iphone."""
    if len(word) < 5 or tok == word or zf(tok, 'en') >= TYPO_ZIPF_MAX:
        return False
    return _dl(tok, word, 2) <= (2 if len(word) >= 9 else 1)


# ── l15_en_0.6: уточнение сида из справки ────────────────────────────────────────────────────────────
_RX_ALNUM = re.compile(r"[a-z0-9]+")


def _cond_stem(word: str) -> str:
    """Грубая основа слова — та же, что в filters/l2_5_filter_en._stem (deposit / deposits, price / prices / pricing)."""
    w = word
    if len(w) > 4:
        if w.endswith("ies") and len(w) > 5:
            w = w[:-3] + "y"
        else:
            for suf in ("ings", "ing", "ers", "est", "ed", "es", "er", "s"):
                if w.endswith(suf) and len(w) - len(suf) >= 3:
                    w = w[:-len(suf)]
                    break
    if len(w) > 3 and w.endswith("e"):
        w = w[:-1]
    return w


def qualifier_missing(key: str, qualifier: str) -> bool:
    """Нет ли уточнения в ключе. Считает так же, как filters/l2_5_filter_en.missing_qualifier: по основам слов,
    в уточнении из нескольких слов — по словам от 4 букв («no deposit» → deposit)."""
    have = {_cond_stem(t) for t in _RX_ALNUM.findall(key.lower())}
    toks = _RX_ALNUM.findall(qualifier.lower())
    need = [t for t in toks if len(t) >= COND_WORD_MIN] or toks
    return not all(_cond_stem(t) in have for t in need)


def qualifier_surface(seed: str, qualifier: str) -> str:
    """Уточнение так, как оно написано в сиде: «women s» → «women's» (для модели векторов важен обычный вид слова)."""
    low = seed.lower()
    spans = [(m.group(0), m.start(), m.end()) for m in _RX_ALNUM.finditer(low)]
    q = _RX_ALNUM.findall(qualifier.lower())
    for i in range(len(spans) - len(q) + 1):
        if q and [t for t, _, _ in spans[i:i + len(q)]] == q:
            return low[spans[i][1]:spans[i + len(q) - 1][2]]
    return ' '.join(q)


# ── близость слов: модель векторов сервиса ──────────────────────────────────────────────────────────
class MiniLMSimilarity:
    """Близость двух текстов по MiniLM — той же модели, что сервис использует в L2 (filters/shared_model.py)."""

    def __init__(self):
        self._vec: Dict[str, Any] = {}
        self._model = None
        self._failed = False

    def _get_model(self):
        if self._model is None and not self._failed:
            try:
                try:
                    from .shared_model import get_embedding_model
                except ImportError:
                    from shared_model import get_embedding_model   # type: ignore
                self._model = get_embedding_model()
            except Exception as e:
                logger.warning(f"[L1.5/EN] модель векторов недоступна: {e}")
            self._failed = self._model is None
        return self._model

    def available(self) -> bool:
        return self._get_model() is not None

    def warm(self, texts: Iterable[str], batch: int = 64) -> int:
        """Считает векторы заранее, пачками."""
        import numpy as np
        model = self._get_model()
        todo = [t for t in dict.fromkeys(texts) if t not in self._vec]
        if model is None or not todo:
            return 0
        for i in range(0, len(todo), batch):
            part = todo[i:i + batch]
            for t, v in zip(part, model.embed(part)):
                v = np.asarray(v, dtype=np.float32)
                n = float(np.linalg.norm(v))
                self._vec[t] = v / n if n > 0 else v
        return len(todo)

    def __call__(self, a: str, b: str) -> Optional[float]:
        self.warm([a, b])
        va, vb = self._vec.get(a), self._vec.get(b)
        if va is None or vb is None:
            return None
        return float(va @ vb)


# ── якоря сида ───────────────────────────────────────────────────────────────────────────────────────
def seed_structure(f: L0FilterEN) -> dict:
    """Номера слов сида по ролям: действие, предмет, определение предмета, прочие. f — разбор сида из L0."""
    sw, role = f.SW, f.ROLE_AT
    content = [i for i in range(len(sw)) if role[i] == 'core' and not (i > 0 and role[i - 1] == 'neg')]
    st = {'question': bool(sw) and sw[0] in QUESTION_START, 'action': None, 'object': None, 'obj_mod': [],
          'obj_mod_required': False,
          'other': [i for i in range(len(sw)) if role[i] == 'core' and i > 0 and role[i - 1] == 'neg']}   # «no deposit»
    if not content:
        return st
    last = content[-1]
    w = sw[last]
    if len(content) >= 2 and ((_is_verb(w) and not _is_noun(w)) or _is_act_noun(w)):   # … repair, … hire, … fitting, … download
        st['action'], st['object'] = last, content[-2]
        st['other'] += content[:-2]
        return st
    st['object'] = last
    rest = content[:-1]
    for n, i in enumerate(rest):                           # import car, take ibuprofen, getting solar panels
        if _is_verb(sw[i]) and not _is_adj(sw[i]) and not _compound(sw[i], sw[content[n + 1]])[0]:
            st['action'] = i
            rest = [j for j in rest if j != i]
            break
    if rest:
        m = rest[-1]
        if m == last - 1:                                  # слово прямо перед предметом — его определение
            in_dict, kind = _compound(sw[m], sw[last])
            st['obj_mod'] = [m]
            st['obj_mod_required'] = in_dict and not kind  # heat pump — нужны оба слова; running shoes — хватит shoes
            rest = rest[:-1]
        st['other'] += rest
    return st


# ── фильтр ───────────────────────────────────────────────────────────────────────────────────────────
class L15FilterEN:
    """Решение по ключам «сид не найден» одного сида. l0 — разбор сида и ключей из L0 (L0FilterEN)."""

    # def __init__(self, l0: L0FilterEN, sim: Callable[[str, str], Optional[float]]):          (до 0.6)
    def __init__(self, l0: L0FilterEN, sim: Callable[[str, str], Optional[float]],
                 seed_qualifiers: Optional[Iterable[str]] = None):
        self.f = l0
        self.sim = sim
        self.st = seed_structure(l0)
        f = l0
        self.card_quals: List[Dict[str, Any]] = self._card_qualifiers(seed_qualifiers)   # l15_en_0.6
        self.geo_idx = [i for i in range(len(f.SW)) if f.ROLE_AT[i] == 'geo']
        self.countries = getattr(f.geo, 'countries', None) if f.geo else None   # {название: {страна: население}}
        self.home: Set[str] = set()                        # страна места из сида
        if self.countries:
            for i in self.geo_idx:
                rec = self.countries.get(f.SW[i]) or {}
                if rec:
                    self.home.add(max(rec, key=rec.get))
        # l15_en_0.2
        self.noisy: Set[str] = set()                       # 'object' / 'action' — якорь без информации (см. prepare)
        self.anchor_share: Dict[str, float] = {}
        self.places = getattr(f.geo, 'places', None) if f.geo else None            # {название: [(страна, жители, широта, долгота, вид, регион)]}
        self.district_of = (getattr(f.geo, 'district_of', None) if f.geo else None) or {}   # {название: {город}}
        self.seed_place: Optional[tuple] = None            # запись места из сида
        self.seed_place_name = ' '.join(f.SW[i] for i in self.geo_idx)
        self.loc_names: Set[str] = set()                   # названия, которые в сборе стоят после предлога места
        self.attested: Set[str] = set()                    # «страны сбора»
        if self.places and self.geo_idx:
            strong = [r for r in (self.places.get(self.seed_place_name) or []) if r[4] in 'PCR']
            if strong:
                self.seed_place = max(strong, key=lambda r: r[1])
                self.attested.add(self.seed_place[0])

    def prepare(self, keys: Iterable[str]) -> None:
        """Проверка якорей по сбору: к какому якорю «близко» слишком много слов сбора (см. NOISE_SHARE)."""
        f, st = self.f, self.st
        words: Set[str] = set()
        for k in keys:
            if not k:
                continue
            a = f.parse(k)
            if a['found']:
                continue
            words.update(c for c in self._candidates(a, k)[0] if ' ' not in c)
        for role, i, thr in (('object', st['object'], T_OBJECT), ('action', st['action'], T_ACTION)):
            if i is None:
                continue
            vals = [v for v in (self.sim(w, f.SW[i]) for w in words) if v is not None]
            if len(vals) < NOISE_MIN_WORDS:
                continue
            share = sum(1 for v in vals if v >= thr) / len(vals)
            self.anchor_share[role] = round(share, 3)
            if share > NOISE_SHARE:
                self.noisy.add(role)
        if self.seed_place:
            self._prepare_places(keys)

    @staticmethod
    def _km(a: tuple, b: tuple) -> float:
        la1, lo1, la2, lo2 = map(math.radians, (a[2], a[3], b[2], b[3]))
        h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
        return 6371.0 * 2 * math.asin(min(1.0, math.sqrt(h)))

    # ── правило «другое место» (l15_en_0.2) ─────────────────────────────────────────────────────────
    def _radius(self) -> float:
        S = self.seed_place
        return min(PLACE_R_MAX, max(PLACE_R_MIN, 15.0 + 10.0 * math.log10(max(S[1], 1) / 100000.0))) if S[4] == 'P' else 0.0

    def _spans(self, P: List[str], is_seed: List[bool]) -> List[Tuple[int, int, str]]:
        """Названия из гео-базы в ключе: самое длинное совпадение слева направо; слова сида, служебные слова
        и слова короче трёх букв (me, no, at, dk — коды стран) названиями не считаются."""
        n, i, out = len(P), 0, []
        while i < n:
            hit = 0
            for L in (3, 2, 1):
                if i + L > n or any(is_seed[i:i + L]):
                    continue
                name = ' '.join(P[i:i + L])
                if L == 1 and (len(name) < 3 or name in FUNCTION_WORDS):
                    continue
                if name in self.places or name in self.district_of:
                    out.append((i, L, name))
                    hit = L
                    break
            i += hit or 1
        return out

    def _elsewhere(self, name: str) -> Optional[tuple]:
        """Лучшая запись места, если оно не в месте сида; None — это само место сида, его район, место рядом,
        его страна или регион, либо надёжной записи нет."""
        S = self.seed_place
        if self.seed_place_name in self.district_of.get(name, ()):   # район города из сида
            return None
        recs = self.places.get(name) or []
        strong = [r for r in recs if r[4] in 'PCR']
        if not strong:
            return None
        if any(r[4] == 'C' and r[0] == S[0] for r in strong):                      # страна, где место сида
            return None
        if any(r[4] == 'R' and r[0] == S[0] and r[5] and r[5] == S[5] for r in strong):   # его регион
            return None
        if S[4] == 'P':
            radius = self._radius()
            if any(self._km(r, S) <= radius for r in recs):   # рядом с местом сида есть место с этим названием (от 1000 жителей)
                return None
        elif S[4] == 'C':
            if any(r[0] == S[0] for r in recs):              # сид про страну: место в этой же стране
                return None
        elif any(r[0] == S[0] and r[5] and r[5] == S[5] for r in recs):            # сид про регион
            return None
        return max(strong, key=lambda r: r[1])

    def _free(self, P: List[str], is_seed: List[bool], k: int) -> bool:
        """Позиция k не занята обычным словом: край ключа, слово сида, число или служебное слово."""
        return k < 0 or k >= len(P) or is_seed[k] or P[k].isdigit() or P[k] in FUNCTION_WORDS

    def _tokens(self, a: dict) -> Tuple[List[str], List[bool]]:
        f = self.f
        P = [_strip_pos(p) for p in a['P']]
        return P, [bool(f.tok2seed.get(a['T'][i]) or f.tok2seed.get(a['P'][i])) for i in range(len(P))]

    def _prepare_places(self, keys: Iterable[str]) -> None:
        """По сбору: какие названия стоят после предлога места («solicitors in athlone») и в каких странах
        такие места — эти страны считаются «странами сбора»."""
        self.loc_names: Set[str] = set()
        self.attested: Set[str] = {self.seed_place[0]}
        by_cc: Dict[str, int] = {}
        for k in keys:
            if not k:
                continue
            a = self.f.parse(k)
            P, is_seed = self._tokens(a)
            for i, L, name in self._spans(P, is_seed):
                if i > 0 and P[i - 1] in LOCATIVE and self._free(P, is_seed, i + L) and name not in self.loc_names:
                    strong = [r for r in (self.places.get(name) or []) if r[4] in 'PCR']
                    if strong:
                        self.loc_names.add(name)
                        cc = max(strong, key=lambda r: r[1])[0]
                        by_cc[cc] = by_cc.get(cc, 0) + 1
        total = sum(by_cc.values())
        if total:
            self.attested |= {cc for cc, c in by_cc.items() if c / total >= PLACE_CC_SHARE}

    def _other_place(self, a: dict) -> Optional[str]:
        """Название другого места в ключе, где места из сида нет. None — другого места не видно.

        В счёт идёт основное или английское название населённого пункта, страны или региона из гео-базы, после
        которого нет обычного слова («solicitors dublin 7», но не «liverpool street station»). Дальше — по тому,
        насколько слово похоже на место, а не на фамилию или обычное слово:
          • после предлога места (in, near, around) — от 1000 жителей (обычное слово вроде bath — от 15 тыс.);
          • редкое слово (athlone, kinlough) — от 1000 жителей, если это место в «стране сбора» (страны, чьи
            места в этом сборе стоят после предлога) или в сборе есть ключ, где оно стоит после предлога;
            иначе от 50 тыс. (так отсекаются редкие фамилии: noonan, forde, bourke — посёлки в Канаде и Норвегии);
          • слово средней частоты (hull, leeds, moore, stafford — бывают фамилиями): перед ним тоже не должно
            быть обычного слова («pc moore solicitors» — фамилия); в конце ключа — город от 50 тыс.
            («yd solicitors bradford»); в начале («thornton solicitors» — чаще фамилия) — только если в сборе
            оно стоит после предлога;
          • частое слово (bath, reading, sale, liverpool) — только после предлога.
        Не «другое место»: район города из сида (таблица районов гео-базы), место в пределах радиуса от него
        (croydon, watford), страна и регион, где он находится (uk, england).
        """
        P, is_seed = self._tokens(a)
        n = len(P)
        for i, L, name in self._spans(P, is_seed):
            best = self._elsewhere(name)
            if best is None:
                continue
            j = i + L
            if not self._free(P, is_seed, j):               # дальше обычное слово («liverpool street», «paul smith») — не место
                continue
            z = zf(name, 'en') if L == 1 else 0.0
            known = name in self.loc_names
            if i > 0 and P[i - 1] in LOCATIVE:
                need = PLACE_POP_NEAR if z < 4.3 else 15000
            elif z >= 4.3:                                  # частое слово — только после предлога
                continue
            elif z < 3.0:
                near_cc = any(r[4] in 'PCR' and r[0] in self.attested and r[1] >= PLACE_POP_NEAR for r in self.places.get(name) or [])
                need = PLACE_POP_NEAR if (known or near_cc) else PLACE_POP_FAR
            else:
                if not self._free(P, is_seed, i - 1):       # перед словом средней частоты — обычное слово: это фамилия
                    continue
                at_end = all(t.isdigit() for t in P[j:])
                if known:
                    need = PLACE_POP_NEAR
                elif at_end:
                    need = PLACE_POP_FAR
                else:
                    continue
            if best[1] >= need:
                return name
        return None

    def _rest_kept(self, a: dict, cov: Set[int]) -> bool:
        """l15_en_0.3. Все обязательные слова сида, кроме действия, в ключе есть (и их не меньше REST_MIN_WORDS);
        место сида стоит с тем же предлогом направления, что в сиде (from uk)."""
        f, act = self.f, self.st['action']
        rest = [i for i in f.CORE_IDX if i != act]
        if len(rest) < REST_MIN_WORDS or any(i not in cov for i in rest):
            return False
        P = [_strip_pos(p) for p in a['P']]
        for gi, prep in f.DIRECTION.items():
            same = False
            for i in [k for k, so in enumerate(a['seed_of']) if gi in so]:
                j = i - 1
                while j >= 0 and P[j] == 'the':
                    j -= 1
                if j >= 0 and P[j] == prep:
                    same = True
            if not same:
                return False
        return True

    def _other_head(self, a: dict) -> Optional[str]:
        """l15_en_0.4. Сразу после предмета сида стоит другое существительное («car finance», «tyre repair», «car brands»):
        возвращает это слово, иначе None."""
        f, o, act = self.f, self.st['object'], self.st['action']
        if o is None:
            return None
        if 'geo' not in a:
            a['geo'] = f._geo_spans(a['T'])
        kinds = f._kinds(a)
        P = [_strip_pos(p) for p in a['P']]
        aw = _strip_pos(f.SW[act]) if act is not None else ''
        for j in range(len(P) - 1):
            if o not in a['seed_of'][j]:
                continue
            t = j + 1
            w = P[t]
            if a['seed_of'][t] or kinds.get(t) != 'word' or w in FUNCTION_WORDS:
                continue
            if w in f.QUALIFIERS or any(x in f.QUALIFIERS for x in _lemmas(w, 'n')):   # prices, reviews — уточнители, а не другой предмет
                continue
            if aw and len(os.path.commonprefix([w, aw])) >= HEAD_STEM_MIN:             # fitters, fitted — то же слово, что действие сида
                continue
            if _is_noun(w) and not _is_adj(w):
                return w
        return None

    # ── уточнение сида из справки (l15_en_0.6) ──────────────────────────────────────────────────────
    def _card_qualifiers(self, seed_qualifiers: Optional[Iterable[str]]) -> List[Dict[str, Any]]:
        """Уточнения из справки о сиде, по которым работает правило 0.6: {'q' — как в справке, 'phrase' — как в сиде,
        'idx' — номера слов сида}. Не берутся: уточнение не из слов сида; только из служебных слов и отрицаний (from);
        только из уточнителей меток парсера (price, cost — по ним работает правило 0.4). У сида-вопроса (is it worth …)
        правило не работает совсем: там сужает само слово вопроса, его проверяет L2."""
        f = self.f
        if not seed_qualifiers or self.st['question']:
            return []
        seed_text = ' '.join(f.SW)
        out: List[Dict[str, Any]] = []
        for q in seed_qualifiers:
            toks = _RX_ALNUM.findall((q or '').lower())
            if not toks:
                continue
            idx = [i for i in range(len(f.SW)) if (lambda t: t and all(x in toks for x in t))(_RX_ALNUM.findall(f.SW[i]))]
            if not idx or sorted(x for i in idx for x in _RX_ALNUM.findall(f.SW[i])) != sorted(toks):
                continue                                   # уточнение должно целиком состоять из слов сида
            roles = {f.ROLE_AT[i] for i in idx}
            if roles <= {'func', 'neg'} or roles <= {'qual'} or roles & {'geo', 'model', 'num', 'mprefix'}:
                continue
            phrase = qualifier_surface(seed_text, q)
            if phrase not in [c['phrase'] for c in out]:
                out.append({'q': ' '.join(toks), 'phrase': phrase, 'idx': set(idx)})
        return out

    def _cond_chunks(self, a: dict, q: Dict[str, Any]) -> List[str]:
        """Куски ключа в 1–3 слова подряд, которые сравниваются с уточнением. Слова остального сида (car, hire)
        выбрасываются; в куске должно быть хотя бы одно знаменательное слово (не служебное, от трёх букв, не число)."""
        T, P = a['T'], a['P']
        rest = [(T[i], P[i]) for i in range(len(T)) if not (a['seed_of'][i] - q['idx'])]
        content = [bool(re.search(r'[a-z]', p)) and len(p) >= MIN_WORD_LEN and p not in FUNCTION_WORDS
                   and _strip_pos(p) not in FUNCTION_WORDS for _, p in rest]
        out: List[str] = []
        for n in range(1, COND_NGRAM + 1):
            for i in range(0, len(rest) - n + 1):
                if any(content[i:i + n]):
                    out.append(' '.join(t for t, _ in rest[i:i + n]))
        return out

    def _condition(self, a: dict, key: str) -> List[Tuple[str, float, Optional[str]]]:
        """По каждому уточнению справки, которого нет в ключе: (уточнение, лучшая близость куска ключа к нему, кусок)."""
        res: List[Tuple[str, float, Optional[str]]] = []
        for q in self.card_quals:
            if not qualifier_missing(key, q['q']):
                continue
            v, c = self._closest(self._cond_chunks(a, q), [q['phrase']])
            res.append((q['phrase'], round(v, 3), c))
        return res

    def texts_for(self, key: str) -> List[str]:
        """Тексты, чья близость может понадобиться для ключа (для расчёта векторов заранее)."""
        # return self._candidates(self.f.parse(key), key)[0]                                    (до 0.6)
        a = self.f.parse(key)
        out = list(self._candidates(a, key)[0])
        for q in self.card_quals:                          # l15_en_0.6: куски ключа для сравнения с уточнением сида
            if qualifier_missing(key, q['q']):
                out += self._cond_chunks(a, q)
        return out

    def targets(self) -> List[str]:
        f, st = self.f, self.st
        out = [f.SW[i] for i in (st['object'], st['action']) if i is not None]
        if st['object'] is not None:
            out += [f"{f.SW[m]} {f.SW[st['object']]}" for m in st['obj_mod']]
        out += [q['phrase'] for q in self.card_quals]      # l15_en_0.6
        return out

    def _candidates(self, a: dict, key: str) -> Tuple[List[str], Set[str]]:
        """Слова и пары соседних слов ключа, которые можно сравнивать с якорями: не слова сида и не служебные."""
        f, T, P = self.f, a['T'], a['P']
        seedtok = {T[i] for i in range(len(T)) if (f.tok2seed.get(T[i]) or f.tok2seed.get(P[i]))}
        cand = [w for w in words_of(key) if w not in FUNCTION_WORDS and w not in seedtok and len(w) >= MIN_WORD_LEN]
        cand += [b for b in bigrams_of(key) if not any(x in seedtok or x in FUNCTION_WORDS for x in b.split())]
        return cand, seedtok

    def _closest(self, cand: List[str], targets: List[str]) -> Tuple[float, Optional[str]]:
        best: Tuple[float, Optional[str]] = (0.0, None)
        for to in targets:
            for c in cand:
                v = self.sim(c, to)
                if v is not None and v > best[0]:
                    best = (v, c)
        return best

    def condition_evidence(self, phrases_by_q: Dict[str, Set[Tuple[str, ...]]], with_keys: Iterable[str],
                           without_keys: Iterable[str], query_log: Callable[[], Iterable[Tuple[str, Iterable[str]]]]
                           ) -> Dict[Tuple[str, Tuple[str, ...]], Dict[str, Any]]:
        """l15_en_0.9. Данные парсинга по фразам-условиям, которые модель векторов считает близкими к уточнению.

        phrases_by_q — {уточнение как в сиде: {фраза после cond_norm}}; with_keys — ключи с целым сидом (приняты L0);
        without_keys — спорные ключи сбора; query_log() — пары (ключ прогонов парсера, наши запросы, на которые Google
        его вернул) по ВСЕМ ключам прогонов. → {(уточнение, фраза): {'queries', 'drop_queries', 'share', 'raw_keys',
        'kw', 'kn', 'addition', 'confirmed'}}."""
        f = self.f
        seed_tokens = _RX_ALNUM.findall(' '.join(f.SW).lower())
        seed_stems = [_cond_stem(t) for t in seed_tokens]
        info: Dict[str, Dict[str, Any]] = {}
        for q in self.card_quals:
            if phrases_by_q.get(q['phrase']):
                core = [_cond_stem(t) for i in range(len(f.SW)) if i not in q['idx'] and f.ROLE_AT[i] not in ('func', 'neg', 'qual')
                        for t in _RX_ALNUM.findall(f.SW[i].lower())]
                info[q['phrase']] = {'q': q['q'], 'core': core, 'need': collections.Counter(core), 'phr': set(phrases_by_q[q['phrase']]),
                                     'n_with': 0, 'n_without': 0, 'drop': set()}
        ev: Dict[Tuple[str, Tuple[str, ...]], Dict[str, Any]] = {
            (qp, ph): {'kw': 0, 'kn': 0, 'raw_keys': 0, 'q': set()} for qp, d in info.items() for ph in d['phr']}
        if not info:
            return {}

        def has_core(have: collections.Counter, d: Dict[str, Any]) -> bool:
            return all(have.get(st, 0) >= n for st, n in d['need'].items())

        # сигнал 3: рядом с уточнением (ключи с целым сидом) или вместо него (ключи без уточнения) — по чистым ключам сбора
        for k in with_keys:
            kt = _RX_ALNUM.findall((k or '').lower())
            if not kt:
                continue
            segs = _cond_segments(kt, seed_stems)
            for qp, d in info.items():
                d['n_with'] += 1
                for ph in d['phr']:
                    if _cond_find(segs, ph):
                        ev[(qp, ph)]['kw'] += 1
        for k in without_keys:
            kt = _RX_ALNUM.findall((k or '').lower())
            if not kt:
                continue
            have = collections.Counter(_cond_stem(t) for t in kt)
            for qp, d in info.items():
                if not has_core(have, d) or not qualifier_missing(k, d['q']):
                    continue
                d['n_without'] += 1
                segs = _cond_segments(kt, d['core'])
                for ph in d['phr']:
                    if _cond_find(segs, ph):
                        ev[(qp, ph)]['kn'] += 1

        # сигнал 2: что Google возвращает на запрос с целым сидом — по всем ключам прогонов парсера
        seed_cnt = collections.Counter(seed_tokens)
        qcache: Dict[str, Tuple[bool, Tuple[str, ...]]] = {}

        def query_info(q: str) -> Tuple[bool, Tuple[str, ...]]:
            r = qcache.get(q)
            if r is None:
                left = collections.Counter(seed_cnt)
                extra = []
                for t in _RX_ALNUM.findall(q.lower()):
                    if left.get(t, 0) > 0:
                        left[t] -= 1
                    else:
                        extra.append(t)
                r = qcache[q] = (sum(left.values()) == 0, tuple(extra))   # сид цел; слова, которые добавили мы
            return r

        for key, queries in query_log():
            kt = _RX_ALNUM.findall((key or '').lower())
            if not kt:
                continue
            have = collections.Counter(_cond_stem(t) for t in kt)
            for qp, d in info.items():
                if not has_core(have, d) or not qualifier_missing(key, d['q']):
                    continue
                segs = _cond_segments(kt, d['core'])
                found = {}
                for ph in d['phr']:
                    w = _cond_find(segs, ph)
                    if w:
                        found[ph] = w
                        ev[(qp, ph)]['raw_keys'] += 1
                for q in set(queries):
                    ok, extra = query_info(q)
                    if not ok:
                        continue                           # сид в запросе сломан нами — Google отвечал на другой запрос
                    d['drop'].add(q)
                    for ph, w in found.items():
                        if not any(x.startswith(e) for e in extra for x in w):   # условие не подсказано нашей буквой
                            ev[(qp, ph)]['q'].add(q)

        out: Dict[Tuple[str, Tuple[str, ...]], Dict[str, Any]] = {}
        for (qp, ph), e in ev.items():
            d = info[qp]
            nq, nd = len(e['q']), len(d['drop'])
            share = nq / nd if nd else 0.0
            pw = e['kw'] / d['n_with'] if d['n_with'] else 0.0
            pn = e['kn'] / d['n_without'] if d['n_without'] else 0.0
            addition = e['kw'] >= COND_ADD_MIN and pw >= COND_ADD_RATIO * pn
            out[(qp, ph)] = {'queries': nq, 'drop_queries': nd, 'share': round(share, 4), 'raw_keys': e['raw_keys'],
                             'kw': e['kw'], 'kn': e['kn'], 'addition': addition,
                             'confirmed': (not addition) and nq >= COND_GOOGLE_MIN_QUERIES and share >= COND_GOOGLE_MIN}
        return out

    def classify(self, key: str) -> dict:
        f, st = self.f, self.st
        a = f.parse(key)
        T, P = a['T'], a['P']
        cov = set(a['covered'])
        diag: Dict[str, Any] = {}

        def out(label: str, reason: str, signal: str = '') -> dict:
            return {'keyword': key, 'label': label, 'decided_by': 'l1_5_en', 'reason': reason,
                    'signals': [signal] if signal else [], 'diag': diag}

        if a['found']:                                     # сид найден — это не наш ключ (его оставил в GREY сам L0)
            return out('GREY', 'сид найден — L1.5 не разбирает')
        cand, seedtok = self._candidates(a, key)

        # опечатка в слове сида или два соседних слова сида слитно — слово считаем найденным
        for i in f.CORE_IDX:
            if i in cov or f.ROLE_AT[i] != 'core':
                continue
            w = f.SW[i]
            near = [f.SW[j] for j in (i - 1, i + 1) if 0 <= j < len(f.SW)]
            if any(is_typo(t, w) for t in P if t not in seedtok) or any(t in [w + x for x in near] + [x + w for x in near] for t in P):
                cov.add(i)
                diag.setdefault('typo', []).append(w)

        # 0а. (l15_en_0.4) уточнитель сида: все остальные слова сида на месте, а уточнителя нет и синонимом он не назван
        qmiss = [i for i in f.CORE_IDX if f.ROLE_AT[i] == 'qual' and i not in cov]
        if qmiss and all(i in cov for i in f.CORE_IDX if f.ROLE_AT[i] != 'qual'):
            single = [w for w in cand if ' ' not in w]
            if not all(any(is_synonym(w, _strip_pos(f.SW[i])) for w in single) for i in qmiss):
                return out('TRASH', f"нет уточнителя сида: «{f.SW[qmiss[0]]}»", '-no_qualifier')
            diag['qualifier'] = 'synonym'

        # 0б. (l15_en_0.6) уточнение сида из справки: в ключе его нет — есть ли условие того же рода
        if self.card_quals:
            conds = self._condition(a, key)
            if conds:
                diag['condition'] = conds
                worst = min(conds, key=lambda x: x[1])
                # if worst[1] < T_COND_TRASH:                                                      (l15_en_0.6)
                #     return out('TRASH', f"нет уточнения сида «{worst[0]}» и близкого к нему условия", '-no_condition')
                # diag['condition_zone'] = 'same' if worst[1] >= T_COND_SAME else 'near'
                if worst[1] < T_COND_TRASH:
                    if not COND_DEFER_FAR:
                        return out('TRASH', f"нет уточнения сида «{worst[0]}» и близкого к нему условия", '-no_condition')
                    diag['condition_zone'] = 'far'             # l15_en_0.7: решит L2 по частоте слов хвоста
                else:
                    diag['condition_zone'] = 'same' if worst[1] >= T_COND_SAME else 'near'

        # 1. модель сида
        if f.MODEL_RX and not all(i in cov for i in f.MODEL_RX):
            return out('TRASH', f"нет модели сида: «{' '.join(f.MODELS)}»", '-no_model')

        # 2. предмет сида (у сида с моделью предмет — сама модель, она уже проверена)
        o, act = st['object'], st['action']
        if o is not None and not f.MODEL_RX:
            head = o in cov
            mod = any(m in cov for m in st['obj_mod'])
            proven = head and (mod or not st['obj_mod_required'])
            partial = (not head) and mod                   # есть определяющее слово предмета (solar, running)
            if not proven and not partial:
                targets = [f.SW[o]] + ([f"{f.SW[m]} {f.SW[o]}" for m in st['obj_mod']] if not head else [])
                if 'object' in self.noisy:                 # l15_en_0.2: к самому слову «близко» всё подряд — оставляем только сочетание
                    targets = targets[1:]
                    diag['object_noisy'] = True
                v, c = self._closest(cand, targets)
                diag['object_closest'] = (round(v, 3), c)
                if not head and v >= T_OBJECT:
                    proven = True
                else:
                    name = ' '.join([f.SW[m] for m in st['obj_mod']] + [f.SW[o]])
                    return out('TRASH', f"нет предмета сида: «{name}»", '-no_object')
            diag['object'] = 'word' if proven and head else ('part' if partial else 'close')

        # 3. действие сида (в сиде-вопросе необязательно; у сида с моделью хватает предмета)
        if act is not None and not st['question'] and act not in cov:
            if f.MODEL_RX and o is not None and o in cov:
                diag['action'] = 'not_required'
            elif any(is_synonym(c, f.SW[act]) for c in cand if ' ' not in c):
                diag['action'] = 'synonym'
            elif 'action' in self.noisy:                   # l15_en_0.2: близость к якорю без информации не считаем
                diag['action_noisy'] = True
                # return out('TRASH', f"нет действия сида: «{f.SW[act]}»", '-no_action')   # l15_en_0.2
                if not self._rest_kept(a, cov):            # l15_en_0.3: остальной сид на месте — не режем
                    return out('TRASH', f"нет действия сида: «{f.SW[act]}»", '-no_action')
                # oh = self._other_head(a)                   # l15_en_0.4: …кроме ключей с другим словом после предмета
                oh = self._other_head(a) if OTHER_HEAD_TRASH else None   # l15_en_0.5: правило выключено
                if oh:
                    return out('TRASH', f"нет действия сида «{f.SW[act]}»: после предмета сида стоит другое слово — «{oh}»", '-other_head')
                diag['action'] = 'rest_kept'
            else:
                v, c = self._closest(cand, [f.SW[act]])
                diag['action_closest'] = (round(v, 3), c)
                # if v < T_ACTION:                                                          # l15_en_0.2
                #     return out('TRASH', f"нет действия сида: «{f.SW[act]}»", '-no_action')
                # diag['action'] = 'close'
                if v >= T_ACTION:
                    diag['action'] = 'close'
                # elif self._rest_kept(a, cov):              # l15_en_0.3
                #     diag['action'] = 'rest_kept'
                # else:
                #     return out('TRASH', f"нет действия сида: «{f.SW[act]}»", '-no_action')
                elif not self._rest_kept(a, cov):
                    return out('TRASH', f"нет действия сида: «{f.SW[act]}»", '-no_action')
                else:
                    # oh = self._other_head(a)               # l15_en_0.4
                    oh = self._other_head(a) if OTHER_HEAD_TRASH else None   # l15_en_0.5: правило выключено
                    if oh:
                        return out('TRASH', f"нет действия сида «{f.SW[act]}»: после предмета сида стоит другое слово — «{oh}»", '-other_head')
                    diag['action'] = 'rest_kept'

        # 4. место сида.
        # l15_en_0.2: места из сида в ключе нет, а названо другое место — мусор (Andrew 20.12.2026). Нужны сведения
        # гео-базы о местах (geo.places); без них работает прежнее правило 0.1 ниже — только другая страна от 50 тыс.
        #   Прежнее правило 0.1 (место другой страны от 50 тыс. жителей) работает как раньше и идёт первым.
        if self.geo_idx and self.countries and self.home and not f.DIRECTION and not all(i in cov for i in self.geo_idx):
            for j, name in f._geo_spans(T).items():
                if f.tok2seed.get(T[j]) or f.tok2seed.get(P[j]):
                    continue
                rec = self.countries.get(name) or {}
                if rec and not (set(rec) & self.home) and max(rec.values()) >= GEO_MIN_POP:
                    return out('TRASH', f"место в другой стране: «{name}»", '-foreign_geo')
        if self.geo_idx and self.seed_place and not f.DIRECTION and not all(i in cov for i in self.geo_idx):
            name = self._other_place(a)                    # l15_en_0.2
            if name:
                return out('TRASH', f"названо другое место: «{name}»", '-other_place')
        if diag.get('action') == 'rest_kept':              # l15_en_0.3
            return out('GREY', f"нет только действия сида («{f.SW[act]}»), остальной сид на месте")
        return out('GREY', 'якоря сида на месте')


def apply_l1_5_filter_en(prev_result: Dict[str, Any], seed: str, forms: Optional[Dict[str, Set[str]]] = None,
                         geo: Any = None, qualifiers: Optional[Iterable[str]] = None,
                         sim: Optional[Callable[[str, str], Optional[float]]] = None,
                         l0: Optional[L0FilterEN] = None,
                         seed_qualifiers: Optional[Iterable[str]] = None,
                         query_log: Optional[Callable[[], Iterable[Tuple[str, Iterable[str]]]]] = None) -> Dict[str, Any]:
    """Английский L1.5 для ключей одного сида. Интерфейс — как у русского apply_l1_5_filter_v2.

    seed_qualifiers (l15_en_0.6) — уточнения сида из справки о сиде (make_seed_card(...)["qualifiers"]): «no deposit»,
    «mobile». Не переданы — правило 0.6 не работает, фильтр ведёт себя как 0.5. В result["_l1_5_diag"] у ключа,
    где уточнения нет, появляется diag["condition"] и diag["condition_zone"] ('same' — то же условие, 'near' — середина,
    'far' (l15_en_0.7) — условия нет: такой ключ остаётся в GREY, а поднимает или режет его L2 по частоте слов хвоста).

    query_log (l15_en_0.9) — журнал запросов парсера: функция без параметров, отдаёт пары (ключ, наши запросы, на
    которые Google вернул этот ключ) по всем ключам прогонов. С ним пометка 'same' остаётся только у ключей, чьё условие
    подтверждают данные парсинга (см. COND_CONFIRM); неподтверждённые получают 'near'. Подтверждённые замены пишутся в
    result["seed_qualifier_replacements"] = {уточнение: [фразы]} — для строки «Уточнения сида» в L3. Без журнала — как 0.8.

    forms, geo, qualifiers — те же, что получил L0 (apply_l0_filter_en); можно передать готовый разбор l0.
    geo.places — {название: [(страна, жители, широта, долгота, вид, регион)]}, вид: P — населённый пункт под основным
    или английским названием, C — страна, R — регион первого уровня, w — прочие записи (идут в счёт только как
    «такое место есть рядом»); geo.district_of — {название: {город, районом которого оно записано}}. С ними работает
    правило «другое место». Без них — прежнее правило по geo.countries ({название места: {страна: население}});
    без обоих проверка места не делается.
    sim(a, b) — близость двух текстов; по умолчанию модель MiniLM сервиса.
    """
    t0 = time.perf_counter()
    grey = list(prev_result.get('keywords_grey', []) or [])
    prev_result.setdefault('_l1_5_trace', [])
    stats = {'build': L15_EN_BUILD, 'input': len(grey), 'checked': 0, 'trash': 0, 'skipped': ''}
    prev_result['_l1_5_en_stats'] = stats
    if not grey:
        return prev_result

    def text(it) -> str:
        return ' '.join((it if isinstance(it, str) else it.get('query', '')).strip().lower().split())

    keys = [text(it) for it in grey]
    if l0 is None:
        allk = [text(it) for it in (prev_result.get('keywords', []) or [])] + keys
        l0 = L0FilterEN(seed, forms=forms, geo=geo, keys_for_forms=[k for k in allk if k], qualifiers=qualifiers)
    if sim is None:
        sim = MiniLMSimilarity()
        if not sim.available():                            # без модели близкие слова не узнать — ничего не режем
            stats['skipped'] = 'no_similarity_model'
            logger.warning("[L1.5/EN] модель векторов недоступна — фильтр пропущен")
            return prev_result
    # flt = L15FilterEN(l0, sim)                                                              (до 0.6)
    flt = L15FilterEN(l0, sim, seed_qualifiers=seed_qualifiers)
    stats['seed_qualifiers'] = [q['phrase'] for q in flt.card_quals]
    if hasattr(sim, 'warm'):
        need = list(flt.targets())
        for k in keys:
            if k and not l0.parse(k)['found']:
                need += flt.texts_for(k)
        sim.warm(need)
    flt.prepare(keys)                                      # l15_en_0.2: проверка якорей по сбору
    stats['noisy_anchors'] = sorted(flt.noisy)
    stats['anchor_share'] = dict(flt.anchor_share)
    kept, trash, diag = [], [], []
    for it, k in zip(grey, keys):
        if not k:
            kept.append(it)
            continue
        r = flt.classify(k)
        if r['reason'].startswith('сид найден'):
            kept.append(it)
            continue
        stats['checked'] += 1
        diag.append(r)
        if r['label'] == 'TRASH':
            trash.append({'keyword': k, 'label': 'TRASH', 'decided_by': 'l1_5_en', 'reason': r['reason'], 'signals': r['signals']})
        else:
            kept.append(it)
    stats['trash'] = len(trash)
    stats['condition_far'] = sum(1 for r in diag if r['label'] != 'TRASH' and r['diag'].get('condition_zone') == 'far')   # l15_en_0.7
    if COND_CONFIRM and flt.card_quals and query_log is not None:      # l15_en_0.9: пометку same подтверждают данные парсинга
        qmap = {q['phrase']: q for q in flt.card_quals}
        same = [r for r in diag if r['label'] != 'TRASH' and r['diag'].get('condition_zone') == 'same']
        close: Dict[str, List[Tuple[str, Tuple[str, ...], str, float]]] = {}    # ключ → [(уточнение, фраза, как в ключе, близость)]
        phrases_by_q: Dict[str, Set[Tuple[str, ...]]] = {}
        for r in same:
            a = l0.parse(r['keyword'])
            lst = close.setdefault(r['keyword'], [])
            for qp, _v, _c in r['diag'].get('condition') or []:
                for c in flt._cond_chunks(a, qmap[qp]):
                    v = flt.sim(c, qp)
                    if v is not None and v >= T_COND_SAME:
                        ph = cond_norm(_RX_ALNUM.findall(c.lower()))
                        if ph:
                            lst.append((qp, ph, ' '.join(_RX_ALNUM.findall(c.lower())), float(v)))
                            phrases_by_q.setdefault(qp, set()).add(ph)
        vkeys = [text(it) for it in (prev_result.get('keywords', []) or [])]
        evd = flt.condition_evidence(phrases_by_q, vkeys, keys, query_log)
        surface: Dict[Tuple[str, Tuple[str, ...]], collections.Counter] = {}
        unconfirmed = 0
        for r in same:
            need = [qp for qp, _v, _c in r['diag'].get('condition') or []]
            notes, good_q = [], set()
            for qp, ph, sf, v in close.get(r['keyword'], []):
                e = evd.get((qp, ph)) or {}
                notes.append((qp, sf, round(v, 3), e.get('share'), e.get('queries'), bool(e.get('confirmed'))))
                if e.get('confirmed'):
                    good_q.add(qp)
                    surface.setdefault((qp, ph), collections.Counter())[sf] += 1
            r['diag']['condition_confirm'] = notes
            if not all(qp in good_q for qp in need):
                r['diag']['condition_zone'] = 'near'
                unconfirmed += 1
        repl: Dict[str, List[str]] = {}
        for (qp, ph), cnt in sorted(surface.items(), key=lambda x: (-sum(x[1].values()), x[0][1])):
            longer = any(o != ph and qo == qp and len(o) > len(ph) and any(o[i:i + len(ph)] == ph for i in range(len(o) - len(ph) + 1))
                         for (qo, o) in surface)
            if longer:
                continue                                   # «no credit» внутри «no credit card» — называем длинную
            for sf, _n in cnt.most_common(2):
                if sf not in repl.setdefault(qp, []):
                    repl[qp].append(sf)
        stats['condition_same'] = len(same) - unconfirmed
        stats['condition_same_unconfirmed'] = unconfirmed
        stats['condition_evidence'] = [{'qualifier': qp, 'phrase': ' '.join(ph), **e} for (qp, ph), e in sorted(evd.items(), key=lambda x: -x[1]['queries'])]
        prev_result['seed_qualifier_replacements'] = {qmap[qp]['q']: v[:6] for qp, v in repl.items()}
    prev_result['keywords_grey'] = kept
    prev_result['keywords_grey_count'] = len(kept)
    prev_result['_l1_5_trace'].extend(trash)
    prev_result.setdefault('_l1_5_diag', []).extend(diag)
    prev_result.setdefault('_filter_timings', {})['l15_en'] = {'total': round(time.perf_counter() - t0, 3), 'build': L15_EN_BUILD}
    logger.info(f"[L1.5/EN] {seed!r}: разобрано {stats['checked']}, в мусор {stats['trash']}, осталось в GREY {len(kept)}")
    return prev_result
