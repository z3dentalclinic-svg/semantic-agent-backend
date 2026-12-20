"""
Shared geo-context guards (G4/G6) — применяются во всех geo-фильтрах.

G4 — adj-город + street marker справа → улица/район внутри seed_city,
     не чужой город. Примеры: 'харьковский район', 'днепровское шоссе'.

G6 — жк/мкр/микрорайон слева от топонима → название ЖК/комплекса,
     не город. Примеры: 'жк софия', 'мкр крылатское', 'жк паркленд'.

Guards принимают words[] (список слов в их исходном порядке) и индекс/слово.
Возвращают True если слово НЕ является независимым топонимом (skip lookup).

ИСПОЛЬЗОВАНИЕ:
  from filters._geo_context import is_street_name_context, is_complex_name_context

  # внутри цикла по словам:
  if is_street_name_context(raw_word, word_norm, word_positions, words):
      continue
  if is_complex_name_context(raw_word, word_positions, words):
      continue
"""

# G4 — маркеры улично-районной структуры.
# Нарицательные существительные которые после адъективной формы города
# превращают его в название улицы/района внутри текущего города.
STREET_MARKERS = frozenset({
    # RU
    'район', 'шоссе', 'массив', 'проспект', 'улица', 'переулок', 'площадь',
    'бульвар', 'переезд', 'вокзал', 'набережная', 'аллея', 'тупик',
    'квартал', 'проезд', 'станция', 'метро',
    # UA
    'вулиця', 'провулок', 'майдан', 'набережна', 'площа', 'станція',
    # Сокращения
    'ул', 'пр', 'просп', 'пер', 'пл', 'ст', 'наб', 'бул',
})

# G6 — маркеры жилого/торгового комплекса.
# После маркера идёт произвольное название, которое не должно трактоваться
# как независимый топоним.
COMPLEX_MARKERS = frozenset({
    # RU
    'жк', 'мкр', 'микрорайон', 'жилой', 'комплекс', 'тц', 'трц', 'бц',
    'жм', 'жилмассив',
    # UA
    'житловий',
})

# Адъективные суффиксы для распознавания adj-формы города.
_ADJ_SUFFIXES = (
    # RU
    'ский', 'ская', 'ское', 'ской', 'ским', 'ского', 'ским', 'ских',
    # UA
    'ськ', 'ська', 'ське', 'ською', 'ському', 'ських',
)


# У1 (20.12, Andrew «да»): улица, названная по человеку, с номером дома — «евроопт пушкина 75», «дзержинского 94
# цветы», «нестерова 49». Слово в родительном падеже (не начальная форма), за ним номер дома, перед ним нет предлога
# родительного падежа («из минска 5» — не улица) → улица, а не город: раньше «пушкина» резался как город Пушкин (RU),
# «дзержинского» — как Дзержинский (RU). Общая проверка для geo_garbage, батч-фильтра и L0. Откат: STREET_NUM_OFF=1.
_U1_HOUSE_NUM = __import__("re").compile(r'\d{1,4}[а-яa-z]?(/\d{1,4}[а-яa-z]?)?(к\d{1,2})?$')
# _U1_GEN_PREPS = frozenset({'из', 'изо', 'от', 'до', 'с', 'со', 'у', 'для', 'около', 'возле', 'без', 'после',
#                            'вдоль', 'мимо', 'напротив', 'вокруг', 'среди', 'кроме', 'против'})   # до У1 (2)
# У1 (2): перед улицей из предлогов допустим только «на» («на пушкина 75»). После «в» родительный совпадает с
# предложным у стран и городов: «купить айфон в россии 16», «отдых в турции 2026» — не улицы.
_U1_GEN_PREPS = frozenset({'в', 'во', 'из', 'изо', 'от', 'до', 'с', 'со', 'у', 'к', 'ко', 'по', 'о', 'об', 'обо',
                           'при', 'про', 'за', 'под', 'над', 'перед', 'через', 'для', 'около', 'возле', 'без',
                           'после', 'вдоль', 'мимо', 'напротив', 'вокруг', 'среди', 'кроме', 'против', 'между'})
_U1_YEAR = __import__("re").compile(r'(19|20)\d\d$')
_U1_SURN_GEN_ENDINGS = ('ова', 'ева', 'ёва', 'ина', 'ына', 'ского', 'цкого', 'ого', 'его')
_U1_GENT_CACHE = {}
_U1_MORPH = None


def _u1_gent_inflected(word):
    """Слово — форма родительного падежа, отличная от начальной («пушкина» ← «пушкин», «дзержинского»)."""
    global _U1_MORPH
    r = _U1_GENT_CACHE.get(word)
    if r is not None:
        return r
    r = False
    try:
        if _U1_MORPH is None:
            try:
                from .shared_morph import morph as _m
            except Exception:  # noqa: BLE001
                from filters.shared_morph import morph as _m
            _U1_MORPH = _m
        _ps = _U1_MORPH.parse(word)
        # слово само — начальная форма в каком-то разборе («астана», «гатчина», «баку») — не родительный падеж
        if not any(p.normal_form == word for p in _ps):
            r = any('gent' in p.tag and p.normal_form != word for p in _ps)
            # У1 (2): слова нет в словаре — разборы угаданы («опалиха» → «опалих», «уманская» → «уманскай»);
            # тогда улица — только с окончанием фамилии в родительном («притыцкого», «урванцева», «драгоманова»)
            if r and not _U1_MORPH.word_is_known(word):
                r = word.endswith(_U1_SURN_GEN_ENDINGS)
    except Exception:  # noqa: BLE001
        r = False
    _U1_GENT_CACHE[word] = r
    return r


def street_with_number(raw_word, word_positions, words):
    """У1: слово — название улицы в родительном падеже, за которым номер дома («пушкина 75», «дзержинского 3б»)."""
    if __import__("os").environ.get("STREET_NUM_OFF", "").strip() == "1":
        return False
    pos = word_positions.get(raw_word, -1)
    if pos < 0 or pos + 1 >= len(words):
        return False
    _nx = words[pos + 1] or ''
    if not _U1_HOUSE_NUM.match(_nx):
        return False
    # «24/7», «24 7», «24 часа» — круглосуточно, не номер дома; «2026» — год
    if _nx == '24/7' or (_nx == '24' and pos + 2 < len(words) and words[pos + 2] in ('7', 'часа', 'часов')):
        return False
    if _U1_YEAR.match(_nx):
        return False
    if pos >= 1 and words[pos - 1] in _U1_GEN_PREPS:
        return False
    return _u1_gent_inflected(raw_word)


def is_street_name_context(raw_word, word_norm, word_positions, words):
    """
    G4: raw_word — адъективная форма города AND следующее слово —
    маркер улицы/района.

    Пример срабатывания:
      raw_word='харьковский' word_norm='харьков' words[pos+1]='район' → True
      raw_word='днепровское' word_norm='днепр'   words[pos+1]='шоссе' → True

    НЕ срабатывает:
      raw_word='николаев' word_norm='николаев' → raw==norm → не адъектив → False
      raw_word='харьков'  word_norm='харьков'  → не адъектив → False
      raw_word='харьковский' но справа ничего → False

    У1 (20.12): ещё — улица по человеку с номером дома («пушкина 75»), см. street_with_number.
    """
    # У1: улица с номером дома
    if street_with_number(raw_word, word_positions, words):
        return True
    # Не адъектив (raw == norm означает чистое имя города, не склоняемое)
    if raw_word == word_norm:
        return False
    if not any(raw_word.endswith(s) for s in _ADJ_SUFFIXES):
        return False
    # Справа — street marker?
    pos = word_positions.get(raw_word, -1)
    if pos < 0 or pos + 1 >= len(words):
        return False
    return words[pos + 1] in STREET_MARKERS


def is_complex_name_context(raw_word, word_positions, words):
    """
    G6: слева от raw_word — complex_marker (жк/мкр/микрорайон).
    Значит raw_word — название ЖК, не независимый топоним.

    Пример:
      words=['курсы','английского','жк','софия'] raw_word='софия'
      → pos=3, words[2]='жк' → True

      words=['курсы','киев','паркленд'] raw_word='паркленд'
      → pos=2, words[1]='киев' → False (киев не complex_marker)
    """
    pos = word_positions.get(raw_word, -1)
    if pos <= 0:
        return False
    # return words[pos - 1] in COMPLEX_MARKERS  # до gc_0.1
    if words[pos - 1] not in COMPLEX_MARKERS:
        return False
    # gc_0.1 (2026-12-13, П9): номерной микрорайон («524 микрорайон харьков», «12 мкр минск») назван
    # числом — слово после маркера не его имя, а отдельный топоним. Раньше «харьков» здесь считался
    # названием ЖК и проходил как свой в прогонах KG и RU.
    if pos >= 2 and words[pos - 2].isdigit():
        return False
    return True


# ═══════════════════════════════════════════════════════════════════
# С5 (решение Andrew 2026-12-18): международные запросы — направление.
# Слово стоит как НАПРАВЛЕНИЕ, если перед ним «в/во/на/через» и оно в винительном падеже («авиабилеты в москву»,
# «посылки в украину», «на кипр») или «из/изо/с/со/от/до» и оно в родительном («перевозки из москвы», «до киева»).
# Место в такой позиции — откуда или куда, а не где нужна услуга: гео-фильтры его не режут, решают L1.5–L3.
# Неизменяемое название после предлога («в баку», «из тбилиси») — падеж не различить, считается направлением.
# «В москве», «в германии» — предложный падеж: место услуги, не направление, режется как раньше.
# Название из двух слов после предлога («в нижний новгород», «из нью йорка») покрывается целиком: следующее
# слово в том же падеже тоже считается направлением.
# Откат всего С5: переменная окружения C5_OFF=1.
# ═══════════════════════════════════════════════════════════════════
import os as _os
import re as _re

DIRECTION_ACC_PREPS = frozenset({'в', 'во', 'на', 'через'})
DIRECTION_GEN_PREPS = frozenset({'из', 'изо', 'с', 'со', 'от', 'до'})
# После этих предлогов место в родительном за существительным — тоже «откуда/докуда» («из аэропорта тбилиси»).
# «с/со» сюда не входят: «квартира с котлована алматы» — «с котлована» значит «на этапе стройки», не маршрут.
DIRECTION_GEN_CHAIN_PREPS = frozenset({'из', 'изо', 'от', 'до'})
_CYR_RU = _re.compile(r'[а-яё]')


def c5_on() -> bool:
    return _os.environ.get("C5_OFF", "").strip() != "1"


def _parses(word, morph):
    if not word or len(word) < 2 or not _CYR_RU.search(word) or morph is None:
        return []
    try:
        return [p for p in morph.parse(word)
                if p.tag.POS not in ('PREP', 'CONJ', 'PRCL', 'INTJ', 'VERB', 'INFN', 'GRND', 'PRTS')]
    except Exception:  # noqa: BLE001
        return []


def _word_in_case(word, want, morph, fixd_ok=True) -> bool:
    """Слово в падеже want ('accs' | 'gent') или неизменяемое (Fixd). Для винительного — только если у слова
    нет разбора в предложном: «германии» (предложный ед. ч.) совпадает с винительным мн. ч., но после «в»
    это место, а не направление.
    fixd_ok=False (С5, 18.12): неизменяемое слово после «в/на» направлением не считается — «в баку», «в алматы»,
    «в спб» одинаково значат «куда» и «где»."""
    ps = _parses(word, morph)
    if not ps:
        return False
    if any('Fixd' in p.tag for p in ps):
        # return True   # до правки 18.12: «имплантация в спб», «аренда авто в батуми» стали «направлением»
        return fixd_ok
    if want == 'accs' and any(p.tag.case in ('loct', 'loc2') for p in ps):
        return False
    return any(p.tag.case == want for p in ps)


def _locative_only(word, morph) -> bool:
    ps = _parses(word, morph)
    return bool(ps) and any(p.tag.case in ('loct', 'loc2') for p in ps) and not any(
        p.tag.case == 'accs' or 'Fixd' in p.tag for p in ps)


def _route_context(words, morph) -> bool:
    """В ключе есть «откуда»: из/изо/от/до или «с/со» + родительный («из ташкента в баку», «с москвы»).
    Тогда «в/на» + неизменяемое название — направление маршрута, а не место."""
    for j, w in enumerate(words):
        if w in ('из', 'изо', 'от', 'до'):
            return True
        if w in ('с', 'со') and j + 1 < len(words):
            ps = _parses(words[j + 1], morph)
            if ps and any(p.tag.case == 'gent' for p in ps) and not any(p.tag.case == 'ablt' for p in ps):
                return True
    return False


# def direction_positions(words, morph) -> set:   # до П9 19.12
def direction_positions(words, morph, fixd_dir: bool = False) -> set:
    """Индексы слов списка words, стоящих как направление (С5). Пустое множество при C5_OFF=1.
    fixd_dir (П9, 19.12): пакет ключей сида — «куда» (см. batch_fixd_dir): неизменяемое название после «в/на»
    («в баку») — направление и без «из …»."""
    out = set()
    if not c5_on() or morph is None:
        return out
    preps = DIRECTION_ACC_PREPS | DIRECTION_GEN_PREPS
    # С5 (18.12): неизменяемое название после «в/на» — направление только в маршруте (есть «из/от/до/с …»)
    # _fixd_acc = _route_context(words, morph)   # до П9 19.12
    _fixd_acc = bool(fixd_dir) or _route_context(words, morph)
    for i in range(1, len(words)):
        prep = words[i - 1]
        if prep in DIRECTION_ACC_PREPS:
            want = 'accs'
        elif prep in DIRECTION_GEN_PREPS:
            want = 'gent'
        else:
            continue
        nxt = words[i + 1] if i + 1 < len(words) and words[i + 1] not in preps else ''
        # «на иссык куле», «в нижнем новгороде»: падеж составного названия виден по второму слову
        if want == 'accs' and nxt and _locative_only(nxt, morph):
            continue
        # if _word_in_case(words[i], want, morph):   # до правки 18.12
        _fx = _fixd_acc if want == 'accs' else True
        if _word_in_case(words[i], want, morph, fixd_ok=_fx):
            out.add(i)
            # if nxt and _word_in_case(nxt, want, morph):   # до правки 18.12
            # if nxt and _word_in_case(nxt, want, morph, fixd_ok=_fx):   # до правки 18.12 (2)
            # Второе слово — часть того же названия, только если первое — прилагательное («в нижний новгород»,
            # «в великий новгород») или неизменяемое («в нью йорк»): иначе «аккумулятор на скутер бишкек» делал
            # «бишкек» направлением.
            # «из аэропорта тбилиси», «из центра москвы»: после «из/от/до» место в родительном за словом — тоже
            # откуда/докуда (родительное определение), голова может быть и существительным
            # if nxt and (_compound_head(words[i], morph) or want == 'gent') \
            #         and _word_in_case(nxt, want, morph, fixd_ok=_fx):   # до правки 18.12 (3)
            # После «с/со» продолжение за существительным не берём: «купить квартиру с котлована алматы»
            # («алматы» — где квартира, а не откуда), как в правиле С5 («из/до/от» + родительный)
            if nxt and (_compound_head(words[i], morph) or prep in DIRECTION_GEN_CHAIN_PREPS) \
                    and _word_in_case(nxt, want, morph, fixd_ok=_fx):
                out.add(i + 1)
    return out


def _compound_head(word, morph) -> bool:
    """Первое слово составного названия: прилагательное или неизменяемое слово."""
    ps = _parses(word, morph)
    return bool(ps) and any(p.tag.POS in ('ADJF', 'PRTF') or 'Fixd' in p.tag for p in ps)


# ═══════════════════════════════════════════════════════════════════
# П18 (18.12): термин ниши, совпадающий с названием чужого города
# ═══════════════════════════════════════════════════════════════════
# «сплит система», «монтаж сплит системы», «мульти сплит систему»: «сплит» — город Сплит (HR, 176 тыс.),
# и батч-фильтр с L0 резали всю нишу кондиционеров (по ~150 ключей в каждой стране). Признак термина берётся
# из самого пакета ключей, без списков слов: слово встречается в пакете много раз и почти всегда стоит перед
# одним и тем же нарицательным существительным, которого нет в сиде («сплит» → «система»). Название места
# так себя не ведёт: «москва», «баку» стоят в конце, перед разными словами, в разных падежах.
# Отключение: COMPOUND_OFF=1.
COMPOUND_MIN_COUNT = 10     # слово встречается в пакете хотя бы столько раз
COMPOUND_SHARE = 0.7        # и в такой доле случаев за ним одно и то же существительное


def compound_terms(keywords, morph, seed: str = "", brands: bool = True) -> set:
    """Слова пакета, которые в нём ведут себя как часть устойчивого термина («сплит» в «сплит система»).
    brands=False — без П18 (2) (слово после бренда), только термины по следующему слову и их формы (так зовёт L1.5).
    Любая ошибка — пустое множество: фильтры работают как без правила."""
    if _os.environ.get("COMPOUND_OFF", "").strip() == "1" or morph is None or not keywords:
        return set()
    try:
        return _compound_terms(keywords, morph, seed, brands)
    except Exception:  # noqa: BLE001
        return set()


def _compound_terms(keywords, morph, seed: str = "", brands: bool = True) -> set:
    _lem_cache = {}

    def _lem(w):
        r = _lem_cache.get(w)
        if r is None:
            try:
                r = morph.parse(w)[0].normal_form
            except Exception:  # noqa: BLE001
                r = w
            _lem_cache[w] = r
        return r

    seed_words = _re.findall(r'[а-яёa-z0-9-]+', (seed or "").lower())
    seed_l = set(seed_words) | {_lem(w) for w in seed_words}
    tot, nxt = {}, {}
    prv = {}   # П18 (2): слово → {предыдущий токен: сколько раз}
    for kw in keywords:
        ws = _re.findall(r'[а-яёa-z0-9-]+', str(kw).lower())
        for i, w in enumerate(ws):
            if not _CYR_RU.search(w) or w in seed_l:
                continue
            tot[w] = tot.get(w, 0) + 1
            if i + 1 < len(ws):
                d = nxt.setdefault(w, {})
                l = _lem(ws[i + 1])
                d[l] = d.get(l, 0) + 1
            if i > 0:
                pd = prv.setdefault(w, {})
                pd[ws[i - 1]] = pd.get(ws[i - 1], 0) + 1
    out = set()
    for w, n in tot.items():
        if n < COMPOUND_MIN_COUNT or w not in nxt:
            continue
        l, k = max(nxt[w].items(), key=lambda t: t[1])
        if k < COMPOUND_SHARE * n or l in seed_l or l == _lem(w):
            continue
        try:
            ps = morph.parse(l)
        except Exception:  # noqa: BLE001
            continue
        # партнёр — известное нарицательное существительное, не место («система», а не «йорк», «каменогорск»)
        # строкой: у анализатора батч-фильтра в наборе граммем может не быть Geox («Grammeme is unknown»)
        if any('Geox' in str(p.tag) for p in ps):
            continue
        if not any(p.tag.POS == 'NOUN' and p.is_known for p in ps):
            continue
        out.add(w)

    # П18 (2), 20.12 (Andrew «надо исправить все баги»): слово, которое во всех своих появлениях в пакете (≥ 2)
    # стоит сразу после одного и того же бренда или магазина из brands.json / retailers.json, — часть названия товара
    # или услуги, а не город: «яндекс сплит» (Сплит, HR), «яндекс маркет» (Маркет, US), «хонда леад» (Лид, US),
    # «яндекс еда». На всех 290 сохранённых заданиях правило нашло 191 такое слово — все названия моделей и услуг,
    # ни одного настоящего места. Откат: COMPOUND_BRAND_OFF=1.
    if brands and _os.environ.get("COMPOUND_BRAND_OFF", "").strip() != "1" and prv:
        try:
            from geo.district_junk import _brand_names as _p18_brands
            _bn = _p18_brands()
        except Exception:  # noqa: BLE001
            _bn = set()
        if _bn:
            for w, pd in prv.items():
                n = tot.get(w, 0)
                if n < 2 or w in out:
                    continue
                b, k = max(pd.items(), key=lambda t: t[1])
                if k == n and b in _bn and b not in seed_l:
                    out.add(w)

    # П18 (2): другие формы того же слова тоже термин («установка сплита цена» при «сплит» в «сплит система»)
    if out and _os.environ.get("COMPOUND_FORMS_OFF", "").strip() != "1":
        _ol = {_lem(w) for w in out}
        for w in tot:
            if w not in out and _lem(w) in _ol:
                out.add(w)
    return out


# ═══════════════════════════════════════════════════════════════════
# С5, правки 19.12 (решения Andrew после живого прогона 19.12)
# ═══════════════════════════════════════════════════════════════════
def c5_route_ff_on() -> bool:
    """Маршрут между двумя чужими местами, своего места в ключе нет («доставка цветов в сша из россии» в AM),
    режется, а не уходит в L3: на живом прогоне L3 пропускал такие ключи в VALID. Откат: C5_ROUTE_FF_OFF=1."""
    return c5_on() and _os.environ.get("C5_ROUTE_FF_OFF", "").strip() != "1"


def c5_own2_on() -> bool:
    """Второй свой город рядом с гео сида в ключе («такси шереметьево домодедово») уходит в L3, а не режется
    правилом «2+ города». Откат: C5_OWN2_OFF=1."""
    return c5_on() and _os.environ.get("C5_OWN2_OFF", "").strip() != "1"


# def direction_groups(words, morph) -> list:   # до П9 19.12
def direction_groups(words, morph, fixd_dir: bool = False) -> list:
    """Позиции направлений по группам: слова после одного предлога — одна группа
    («из аэропорта тбилиси» — одна, «в сша из россии» — две)."""
    groups = []
    # for i in sorted(direction_positions(words, morph)):   # до П9 19.12
    for i in sorted(direction_positions(words, morph, fixd_dir)):
        if groups and i == groups[-1][-1] + 1:
            groups[-1].append(i)
        else:
            groups.append([i])
    return groups


# ═══════════════════════════════════════════════════════════════════
# П9 (19.12, решение Andrew): «в баку» — куда или где? Решает пакет ключей сида
# ═══════════════════════════════════════════════════════════════════
# Несклоняемое название после «в/на» («авиабилеты в баку», «в сочи», «в алматы») одинаково значит и «куда»,
# и «где». Склоняемые места в том же пакете падежом это показывают: у «авиабилеты» почти всегда «в москву»,
# «в казань» (винительный — куда), у «ремонт телефонов» — «в москве» (предложный — где). Если пакет — «куда»,
# несклоняемое название после «в/на» — направление (решает L3), иначе — место, как раньше.
# Отключение: FIXD_DIR_OFF=1.
FIXD_DIR_MIN = 5        # в пакете хотя бы столько склоняемых мест после «в/на» в винительном
FIXD_DIR_SHARE = 0.7    # и они — такая доля от всех склоняемых мест после «в/на»


def fixd_dir_on() -> bool:
    return c5_on() and _os.environ.get("FIXD_DIR_OFF", "").strip() != "1"


# до П9 (2) 20.12:
# def batch_fixd_counts(keywords, morph) -> tuple:
#     """(винительный, предложный): склоняемые места (Geox) после «в/во/на/через» по всему пакету."""
#     acc = loc = 0
#     for kw in keywords or ():
#         if not isinstance(kw, str):
#             kw = (kw or {}).get("query") or (kw or {}).get("keyword") or ""
#         words = kw.lower().split()
#         for i in range(1, len(words)):
#             if words[i - 1] not in DIRECTION_ACC_PREPS:
#                 continue
#             ps = [p for p in _parses(words[i], morph) if 'Geox' in str(p.tag)]
#             if not ps or any('Fixd' in str(p.tag) for p in ps):
#                 continue
#             if any(p.tag.case in ('loct', 'loc2') for p in ps):
#                 loc += 1
#             # elif any(p.tag.case == 'accs' for p in ps):   # до П9 (2) 20.12
#             # П9 (2): винительный считается, только если он не совпадает с именительным. «в краснодар», «в минск»
#             # пишут и вместо «в краснодаре» (где), а «в москву», «в турцию» — только куда. На повторе rp11 пакет
#             # «купить квартиру» в RU стал «куда» именно из-за мужских названий в именительном.
#             elif any(p.tag.case == 'accs' for p in ps) and not any(p.tag.case == 'nomn' for p in ps):
#                 acc += 1
#     return acc, loc
#
#
# def batch_fixd_dir(keywords, morph) -> bool:
#     """П9: пакет ключей сида — «куда». Любая ошибка — False (как без правила)."""
#     if not fixd_dir_on() or morph is None or not keywords:
#         return False


def batch_fixd_counts3(keywords, morph) -> tuple:
    """П9: (вин, вин=им, пред) — склоняемые места (Geox) после «в/во/на/через» по всему пакету:
    вин — винительный, отличный от именительного («в москву», «в турцию»: только «куда»);
    вин=им — форма совпадает с именительным («в минск», «в стамбул»: «куда», но так пишут и вместо «в минске»);
    пред — предложный («в москве»: «где»)."""
    ua = am = lc = 0
    for kw in keywords or ():
        if not isinstance(kw, str):
            kw = (kw or {}).get("query") or (kw or {}).get("keyword") or ""
        words = kw.lower().split()
        for i in range(1, len(words)):
            if words[i - 1] not in DIRECTION_ACC_PREPS:
                continue
            ps = [p for p in _parses(words[i], morph) if 'Geox' in str(p.tag)]
            if not ps or any('Fixd' in str(p.tag) for p in ps):
                continue
            if any(p.tag.case in ('loct', 'loc2') for p in ps):
                lc += 1
            elif any(p.tag.case == 'accs' for p in ps):
                if any(p.tag.case == 'nomn' for p in ps):
                    am += 1
                else:
                    ua += 1
    return ua, am, lc


def batch_fixd_counts(keywords, morph) -> tuple:
    """(винительный, предложный) — для отчётов; винительный включает формы, совпадающие с именительным."""
    ua, am, lc = batch_fixd_counts3(keywords, morph)
    return ua + am, lc


def batch_fixd_dir(keywords, morph) -> bool:
    """П9: пакет ключей сида — «куда». Любая ошибка — False (как без правила).
    «Куда», если мест в винительном от FIXD_DIR_MIN и они — от FIXD_DIR_SHARE всех склоняемых мест после «в/на»,
    и при этом есть хоть один винительный, отличный от именительного, или в пакете нет ни одного предложного.
    П9 (2), 20.12: на повторе rp11 пакеты «купить квартиру» (RU, LT, KG) стали «куда» из-за «в краснодар», «в минск»
    вместо «в краснодаре» — у них нет ни одного «в москву», зато есть «в москве». У маршрутных пакетов
    («автобус …») предложных нет совсем."""
    if not fixd_dir_on() or morph is None or not keywords:
        return False
    try:
        ua, am, lc = batch_fixd_counts3(keywords, morph)
        acc = ua + am
        return acc >= FIXD_DIR_MIN and acc >= FIXD_DIR_SHARE * (acc + lc) and (ua >= 1 or lc == 0)
    except Exception:  # noqa: BLE001
        return False
    try:
        acc, loc = batch_fixd_counts(keywords, morph)
        return acc >= FIXD_DIR_MIN and acc >= FIXD_DIR_SHARE * (acc + loc)
    except Exception:  # noqa: BLE001
        return False


# ═══════════════════════════════════════════════════════════════════
# П8 (20.12, решение Andrew): город сида в разговорном написании («в алмате» при «алматы»)
# ═══════════════════════════════════════════════════════════════════
def p8_on() -> bool:
    return _os.environ.get("P8_OFF", "").strip() != "1"


def edit_le1(a: str, b: str) -> bool:
    """Строки отличаются не больше чем на одну букву (замена, вставка или удаление)."""
    if a == b:
        return True
    la, lb = len(a), len(b)
    if abs(la - lb) > 1:
        return False
    if la == lb:
        return sum(1 for x, y in zip(a, b) if x != y) == 1
    if la > lb:
        a, b, la, lb = b, a, lb, la
    i = 0
    while i < la and a[i] == b[i]:
        i += 1
    return a[i:] == b[i + 1:]


def p8_dictionary_word(word: str, morph) -> bool:
    """П8: слово есть в словаре как обычное слово или место. Имя человека не считается: «алмате» словарь знает
    только как форму имени «Алмат», а в запросах это «в Алмате»."""
    if morph is None or not morph.word_is_known(word):
        return False
    for p in morph.parse(word):
        t = str(p.tag)
        if 'Name' in t or 'Surn' in t or 'Patr' in t:
            continue
        return True
    return False


def p8_variant_of(word: str, city_words, morph, places) -> str:
    """Слово ключа — город сида в другом написании: отличается от слова-города сида одной буквой, и его нет ни
    в словаре, ни среди мест (places — названия из гео-базы). Возвращает слово сида или ''."""
    if not p8_on() or not word or len(word) < 5 or not _CYR_RU.search(word) or word in places:
        return ''
    try:
        # if morph is not None and morph.word_is_known(word):   # до П8 (2): «алмате» словарь знает как имя
        if p8_dictionary_word(word, morph):
            return ''
    except Exception:  # noqa: BLE001
        return ''
    for cw in city_words or ():
        if cw and cw != word and len(cw) >= 5 and edit_le1(word, cw):
            return cw
    return ''


# ═══ 23 (20.12, Andrew «надо исправить все баги»): название места из двух одинаковых слов ═══
# «баден баден», «бора бора» — не повтор слова: правило «повтор подряд» (pre_filter) и «дублирование слов» (L0)
# резали такие ключи с неверной причиной. Название берётся из общей гео-базы: страна/регион (fclass A), город от
# 1000 жителей (P) или остров (ISL, ISLS, ATOL) с ключом «X-X» или «X X». Чужое место дальше режут гео-фильтры
# с верной причиной. Откат: REDUP_PLACE_OFF=1.
_redup_cache: dict = {}


def reduplicated_place(word: str) -> bool:
    w = (word or "").strip().lower()
    if not w or _os.environ.get("REDUP_PLACE_OFF", "").strip() == "1":
        return False
    r = _redup_cache.get(w)
    if r is not None:
        return r
    r = False
    try:
        from geo import geobase as _gb
        if _gb.enabled():
            rows = _gb.lookup([f"{w}-{w}", f"{w} {w}"])
            for lst in rows.values():
                for x in lst:
                    if (x["fclass"] == "A" or (x["fclass"] == "P" and x["pop"] >= 1000)
                            or x["fcode"] in ("ISL", "ISLS", "ATOL")):
                        r = True
                        break
                if r:
                    break
    except Exception:  # noqa: BLE001
        r = False
    _redup_cache[w] = r
    return r
